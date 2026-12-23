//! Self-contained node products; no shared writer, sidecar manifest, or post-copy.
pub const TRANSPORT_MISSING:u32=1<<30;
use anyhow::{ensure, Context, Result};
use hdf5::{H5Type, Hyperslab, SliceOrIndex};
use ndarray::{ArrayViewD, IxDyn};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};
use xengine_config::node::{decimal, Contract};

fn spur_items(c:&Contract)->Option<&Vec<Value>>{
    let cal=&c.science["metadata"]["calibration"];
    cal["fixed_spurs"].as_array().or_else(||cal["reference"]["fixed_spurs"].as_array())
}

/// Static bit 0 = confirmed fixed spur. Acquisition flags stay independent.
pub fn science_flags(c:&Contract)->Vec<u8>{
    let bins=c.bins();let pairs=c.pairs();
    let mut out=vec![0;bins.len()*pairs.len()];
    if let Some(items)=spur_items(c){
        for item in items{
            let Some(ch)=bins.iter().position(|&b|item["bin"]==b) else {continue};
            for (p,&[i,j]) in pairs.iter().enumerate(){
                if item["all"]==true || item["input"]==i || item["input"]==j || item["pair"]==json!([i,j]) {
                    out[ch*pairs.len()+p]=1;
                }
            }
        }
    }
    out
}
pub const SCHEMA: &str = "xengine.node-observation.v1";
#[derive(Clone, Debug)]
pub struct Row {
    pub start: u64,
    pub end: u64,
    pub dump_index: u64,
    pub sum: Vec<i64>,
    pub count: Vec<u64>,
    pub flags: Vec<u32>,
    /// Exact accepted times and per-board execution identities, never wall time.
    pub provenance: Value,
}
pub struct Writer {
    file: hdf5::File,
    partial: PathBuf,
    final_path: PathBuf,
    contract: Contract,
    rows: usize,
    end: u64,
    root: Sha256,
    quality: crate::quality::Quality,
    commit_rows: usize,
    pending_commits: Vec<u64>,
    profiling: bool,
    last_commit: std::time::Instant,
    pending_bytes: usize,
    timing_ns: [u128;4],
}
fn dataset<T: H5Type>(f: &hdf5::File, name: &str, tail: &[usize]) -> Result<()> {
    let mut shape = vec![hdf5::Extent::from(0..)];
    shape.extend(tail.iter().copied().map(hdf5::Extent::from));
    let mut chunk = vec![1];
    chunk.extend_from_slice(tail);
    if tail.is_empty() {
        chunk[0] = 4096;
    }
    f.new_dataset::<T>()
        .shape(shape)
        .chunk(chunk)
        .create(name)?;
    Ok(())
}
fn slice(start: usize, n: usize, rank: usize) -> Hyperslab {
    let mut v = vec![SliceOrIndex::from(start..start + n)];
    v.extend((1..rank).map(|_| SliceOrIndex::from(..)));
    v.into()
}
fn append<T: H5Type>(f: &hdf5::File, name: &str, values: &[T], n: usize) -> Result<usize> {
    let d = f.dataset(name)?;
    let mut shape = d.shape();
    let start = shape[0];
    shape[0] = n;
    ensure!(
        shape.iter().product::<usize>() == values.len(),
        "dataset shape mismatch {name}"
    );
    if n > 0 {
        let mut size = shape.clone();
        size[0] = start.checked_add(n).context("extent overflow")?;
        d.resize(size)?;
        d.write_slice(
            ArrayViewD::from_shape(IxDyn(&shape), values)?,
            slice(start, n, shape.len()),
        )?;
    }
    Ok(start)
}
fn fixed<T: H5Type>(f: &hdf5::File, name: &str, v: &[T]) -> Result<()> {
    f.new_dataset::<T>()
        .shape(v.len())
        .create(name)?
        .write_raw(v)?;
    Ok(())
}
fn read<T: H5Type>(f: &hdf5::File, name: &str, start: usize, n: usize) -> Result<Vec<T>> {
    let d = f.dataset(name)?;
    ensure!(d.dtype()?.is::<T>(), "wrong dataset type {name}");
    ensure!(
        start.checked_add(n).is_some_and(|x| x <= d.shape()[0]),
        "read beyond committed extent"
    );
    Ok(d.read_slice::<T, _, IxDyn>(slice(start, n, d.ndim()))?
        .into_raw_vec())
}
fn durable(file: &hdf5::File, path: &Path) -> Result<()> {
    file.flush()?;
    fs::File::open(path)?.sync_all()?;
    Ok(())
}
fn uvw_shape(c: &Contract) -> [usize; 3] {
    let n = c.inputs.iter().map(|i| &i.antenna)
        .collect::<std::collections::BTreeSet<_>>().len();
    [c.bins().len() / 256, n * (n + 1) / 2, 3]
}

fn uvw_digest(values: &[f64]) -> String {
    let mut hash = Sha256::new();
    for v in values { hash.update(v.to_le_bytes()); }
    hex::encode(hash.finalize())
}
fn hash_row(row: &Row) -> Result<[u8; 32]> {
    hash_row_indexed(row,row.dump_index)
}
fn hash_row_indexed(row:&Row,dump_index:u64)->Result<[u8;32]> {
    let mut h = Sha256::new();
    h.update(b"xengine.node-row.v1");
    for n in [row.start, row.end, dump_index] {
        h.update(n.to_le_bytes());
    }
    // These initialized primitive integer slices have no padding. On little
    // endian hosts their native bytes are exactly the canonical wire bytes;
    // avoid allocating/copying the entire scientific product before hashing.
    macro_rules! hash_le {
        ($values:expr)=>{{
            let values=$values;
            #[cfg(target_endian="little")]
            {
                // SAFETY: immutable initialized i64/u64/u32 slices only; the
                // byte borrow has the same lifetime and cannot mutate values.
                let bytes=unsafe {std::slice::from_raw_parts(values.as_ptr().cast::<u8>(),std::mem::size_of_val(values))};
                h.update(bytes);
            }
            #[cfg(target_endian="big")]
            for chunk in values.chunks(8192) {
                let bytes:Vec<_>=chunk.iter().flat_map(|v|v.to_le_bytes()).collect();h.update(bytes);
            }
        }};
    }
    hash_le!(&row.sum[..]);hash_le!(&row.count[..]);hash_le!(&row.flags[..]);
    let bytes = serde_json::to_vec(&row.provenance)?;
    h.update((bytes.len() as u64).to_le_bytes());
    h.update(bytes);
    Ok(h.finalize().into())
}

#[cfg(test)]
mod canonical_hash_tests {
    use super::*;
    #[test]
    fn bulk_integer_hash_matches_the_canonical_scalar_little_endian_stream() {
        let row=Row {start:7,end:99,dump_index:3,sum:vec![i64::MIN,-1,0,i64::MAX],
            count:vec![0,u64::MAX],flags:vec![1,u32::MAX],provenance:json!({"test":"canonical"})};
        let mut h=Sha256::new();h.update(b"xengine.node-row.v1");
        for v in [row.start,row.end,row.dump_index] {h.update(v.to_le_bytes());}
        for v in &row.sum {h.update(v.to_le_bytes());}
        for v in &row.count {h.update(v.to_le_bytes());}
        for v in &row.flags {h.update(v.to_le_bytes());}
        let p=serde_json::to_vec(&row.provenance).unwrap();h.update((p.len() as u64).to_le_bytes());h.update(p);
        let expected:[u8;32]=h.finalize().into();assert_eq!(hash_row(&row).unwrap(),expected);
    }
}
pub fn validate_row(c: &Contract, r: &Row, previous: u64) -> Result<()> {
    validate_row_indexed(c,r,previous,r.dump_index)
}
fn validate_row_indexed(c:&Contract,r:&Row,previous:u64,dump_index:u64)->Result<()> {
    let start = decimal(&c.start_sample0)?;
    let end = decimal(&c.end_sample0)?;
    let width = c.integration_ticks()?;
    ensure!(
        r.start == previous && r.end > r.start && r.end <= end,
        "noncontiguous/out-of-window product"
    );
    ensure!(
        c.integration_spectra.is_some() || (dump_index == (r.start - start) / width && (r.end - 1 - start) / width == dump_index),
        "product crosses integration boundary"
    );
    if c.integration_spectra.is_some() {
        let n=decimal(r.provenance["integration_spectra"].as_str().context("row integration_spectra")?)?;
        ensure!(n>0 && n<=u64::from(u32::MAX),"row numeric bound");
        ensure!((r.end-r.start)%c.spectrum_stride()==0 && r.end-r.start<=n*c.spectrum_stride(),"invalid frame window");
        if r.end-r.start<n*c.spectrum_stride() {ensure!(r.provenance["close_reason"]!="complete","unlabelled partial window");}
    }
    let cells = c.bins().len() * c.pairs().len();
    ensure!(
        r.sum.len() == cells * 2 && r.count.len() == cells && r.flags.len() == cells,
        "product dimensions"
    );
    ensure!(r.provenance.is_object(), "missing execution provenance");
    if r.provenance["schema"]=="xengine.transport-missing.v1" {
        ensure!(r.flags.iter().all(|&f|f==TRANSPORT_MISSING) && r.count.iter().all(|&n|n==0)
            && r.sum.iter().all(|&v|v==0) && r.provenance["valid_runs"]==json!([]),"invalid transport gap");
    }
    if r.provenance["schema"] == "xengine.valid-runs.v1" {
        crate::node_pipeline::validate_coverage(c, r)?;
    }
    for k in 0..cells {
        ensure!(
            r.count[k] != 0 || (r.sum[2 * k] == 0 && r.sum[2 * k + 1] == 0 && r.flags[k] != 0),
            "empty measurement lacks invalid flag"
        );
    }
    let stride = if c.sample_rate_hz == 320_000_000 {
        4096
    } else {
        8192
    };
    let maximum = (r.end - r.start).div_ceil(stride);
    for k in 0..cells {
        ensure!(
            r.count[k] <= maximum,
            "count exceeds possible spectrum times"
        );
        let bound = i128::from(r.count[k]) * 2 * 32768_i128 * 32768;
        ensure!(
            i128::from(r.sum[2 * k]).abs() <= bound && i128::from(r.sum[2 * k + 1]).abs() <= bound,
            "IQ16 exact bound exceeded"
        );
    }
    let pairs = c.pairs();
    let autos: Vec<_> = (0..c.inputs.len())
        .map(|a| {
            pairs
                .iter()
                .position(|p| p == &[a as u32, a as u32])
                .unwrap()
        })
        .collect();
    for bin in 0..c.bins().len() {
        for (pair, &[a, b]) in pairs.iter().enumerate() {
            let k = bin * pairs.len() + pair;
            let aa = bin * pairs.len() + autos[a as usize];
            let bb = bin * pairs.len() + autos[b as usize];
            let re = i128::from(r.sum[2 * k]);
            let im = i128::from(r.sum[2 * k + 1]);
            ensure!(
                a != b || (im == 0 && re >= 0),
                "auto power must be real/nonnegative"
            );
            ensure!(
                r.count[k] <= r.count[aa] && r.count[k] <= r.count[bb],
                "cross count exceeds auto coverage"
            );
            ensure!(
                re * re + im * im <= i128::from(r.sum[2 * aa]) * i128::from(r.sum[2 * bb]),
                "Cauchy inequality violated"
            );
        }
    }
    Ok(())
}
/// The stem is part of the hashed visibility manifest. Never accept a directory
/// or allow user text to replace the recording UUID or science node identity.
pub fn product_stem(c: &Contract) -> Result<&str> {
    let Some(value) = c.science["metadata"].get("file_name") else {
        return Ok(&c.node_id);
    };
    let stem = value.as_str().context("file_name must be a string")?;
    ensure!(
        !stem.is_empty() && stem.len() <= 160
            && stem == stem.trim()
            && !stem.starts_with('.') && !stem.ends_with('.')
            && stem.chars().all(|ch| ch.is_alphanumeric() || " ._-".contains(ch))
            && ![".h5", ".hdf5", ".ms", ".partial"].iter().any(|s| stem.to_ascii_lowercase().ends_with(s)),
        "file_name must be a safe UTF-8 stem without a path or product suffix (1–160 bytes)"
    );
    Ok(stem)
}

impl Writer {
    pub fn create(root: &Path, c: Contract) -> Result<Self> {
        Self::create_with_uvw(root, c, false)
    }

    pub fn create_with_uvw(root: &Path, c: Contract, uvw: bool) -> Result<Self> {
        c.validate()?;
        let quality = crate::quality::Quality::new(&c)?;
        let commit_ms=c.science.get("archive_commit_ms").map(|v|v.as_u64().context("archive_commit_ms must be integer")).transpose()?.unwrap_or(u64::from(c.dump_ms));
        ensure!(c.integration_spectra.is_some() || commit_ms>=u64::from(c.dump_ms) && commit_ms<=1000 && commit_ms%u64::from(c.dump_ms)==0,
            "archive commit interval must be a dump multiple up to 1000 ms");
        let commit_rows=if c.integration_spectra.is_some() {usize::MAX} else {(commit_ms/u64::from(c.dump_ms)) as usize};
        let stem = product_stem(&c)?;
        let dir = root.join(&c.observation_id);
        fs::create_dir_all(&dir)?;
        let final_path = dir.join(format!("{stem}.h5"));
        let partial = dir.join(format!("{stem}.h5.partial"));
        ensure!(
            !final_path.exists() && !partial.exists(),
            "refuse to overwrite observation"
        );
        let file = hdf5::File::with_options()
            .with_fapl(|p| p.libver_latest())
            .create_excl(&partial)?;
        for g in [
            "observation",
            "axes",
            "time",
            "visibility",
            "provenance",
            "events",
            "integrity",
        ] {
            file.create_group(g)?;
        }
        let bytes = serde_json::to_vec(&c)?;
        fixed(&file, "observation/contract", &bytes)?;
        fixed(&file, "observation/schema", if c.integration_spectra.is_some() {b"xengine.node-observation.v2"} else {SCHEMA.as_bytes()})?;
        fixed(&file, "axes/inputs", &serde_json::to_vec(&c.inputs)?)?;
        fixed(
            &file,
            "observation/expected_nodes",
            &serde_json::to_vec(&c.assignments)?,
        )?;
        let bins = c.bins();
        fixed(&file, "axes/raw_bin_index", &bins)?;
        let frequency: Vec<_> = bins
            .iter()
            .map(|&b| {
                c.center_hz
                    + f64::from(if b < 2048 { b as i32 } else { b as i32 - 4096 })
                        * f64::from(c.sample_rate_hz)
                        / 4096.
            })
            .collect();
        fixed(&file, "axes/frequency_hz", &frequency)?;
        let pairs = c.pairs();
        file.new_dataset::<u8>().shape((bins.len(),pairs.len())).create("axes/science_flags")?.write_raw(&science_flags(&c))?;
        let pair_values: Vec<_> = pairs.iter().flatten().copied().collect();
        file.new_dataset::<u32>()
            .shape((pairs.len(), 2))
            .create("axes/baseline_pairs")?
            .write_raw(&pair_values)?;
        dataset::<i64>(&file, "visibility/sum", &[bins.len(), pairs.len(), 2])?;
        dataset::<u64>(&file, "visibility/valid_count", &[bins.len(), pairs.len()])?;
        dataset::<u32>(&file, "visibility/flags", &[bins.len(), pairs.len()])?;
        for n in ["start_sample0", "end_sample0", "dump_index"] {
            dataset::<u64>(&file, &format!("time/{n}"), &[])?;
        }
        if c.integration_spectra.is_some() {
            for n in ["start_frame","end_frame","requested_frames","span_frames","integration_revision"] {dataset::<u64>(&file,&format!("time/{n}"),&[])?;}
            dataset::<u8>(&file,"time/close_reason",&[])?;
        }
        for n in ["provenance/bytes", "events/bytes", "observation/result"] {
            dataset::<u8>(&file, n, &[])?;
        }
        dataset::<u64>(&file, "provenance/index", &[2])?;
        dataset::<u64>(&file, "events/index", &[2])?;
        dataset::<u64>(&file, "integrity/commits", &[3])?;
        dataset::<u8>(&file, "integrity/block_sha256", &[32])?;
        dataset::<u8>(&file, "integrity/seal", &[])?;
        if uvw {
            dataset::<f64>(&file, "visibility/uvw_m", &uvw_shape(&c))?;
        }
        file.start_swmr()?;
        durable(&file, &partial)?;
        fs::File::open(&dir)?.sync_all()?;
        let mut root_hash = Sha256::new();
        root_hash.update(&bytes);
        let end = decimal(&c.start_sample0)?;
        Ok(Self {
            file,
            partial,
            final_path,
            quality,
            contract: c,
            rows: 0,
            end,
            root: root_hash,

            commit_rows,
            pending_commits: Vec::new(),
            last_commit: std::time::Instant::now(),
            pending_bytes: 0,
            profiling: std::env::var_os("XENGINE_WRITER_PROFILE").is_some(),
            timing_ns: [0;4],
        })
    }
    pub fn append_uvw(&mut self, row: &mut Row, values: &[f64]) -> Result<()> {
        ensure!(values.iter().all(|x| x.is_finite()), "nonfinite UVW");
        ensure!(append(&self.file, "visibility/uvw_m", values, 1)? == self.rows, "UVW index mismatch");
        row.provenance["uvw_sha256"] = json!(uvw_digest(values));
        Ok(())
    }

    pub fn append(&mut self, r: &Row) -> Result<()> {
        self.append_indexed(r,r.dump_index)
    }
    /// Borrow an immutable live row, changing only its file-local dump index.
    /// Scientific arrays and valid-time provenance are not copied or modified.
    pub fn append_reindexed(&mut self,r:&Row)->Result<()> {
        self.append_indexed(r,self.rows as u64)
    }
    fn append_indexed(&mut self,r:&Row,dump_index:u64)->Result<()> {
        let began=self.profiling.then(std::time::Instant::now);
        validate_row_indexed(&self.contract, r, self.end,dump_index)?;
        if let Some(t)=began {self.timing_ns[0]+=t.elapsed().as_nanos();}
        let began=self.profiling.then(std::time::Instant::now);
        self.quality.observe(&self.contract,r)?;
        let hash = hash_row_indexed(r,dump_index)?;
        if let Some(t)=began {self.timing_ns[1]+=t.elapsed().as_nanos();}
        let began=self.profiling.then(std::time::Instant::now);
        let bytes = serde_json::to_vec(&r.provenance)?;
        let offset = append(&self.file, "provenance/bytes", &bytes, bytes.len())?;
        append(
            &self.file,
            "provenance/index",
            &[offset as u64, bytes.len() as u64],
            1,
        )?;
        append(&self.file, "visibility/sum", &r.sum, 1)?;
        append(&self.file, "visibility/valid_count", &r.count, 1)?;
        append(&self.file, "visibility/flags", &r.flags, 1)?;
        for (name, value) in [
            ("start_sample0", r.start),
            ("end_sample0", r.end),
            ("dump_index", dump_index),
        ] {
            append(&self.file, &format!("time/{name}"), &[value], 1)?;
        }
        if self.contract.integration_spectra.is_some() {
            let origin=decimal(self.contract.science["spectrum_origin_sample0"].as_str().context("spectrum origin")?)?;
            let stride=self.contract.spectrum_stride();
            for (name,value) in [("start_frame",(r.start-origin)/stride),("end_frame",(r.end-origin)/stride),
                ("requested_frames",decimal(r.provenance["integration_spectra"].as_str().context("integration spectra")?)?),
                ("span_frames",(r.end-r.start)/stride),("integration_revision",decimal(r.provenance["integration_revision"].as_str().unwrap_or("0"))?)] {
                append(&self.file,&format!("time/{name}"),&[value],1)?;
            }
            let reason=match r.provenance["close_reason"].as_str().unwrap_or("complete") {"complete"=>0,"reconfigured"=>1,"stopped"=>2,_=>3};
            append(&self.file,"time/close_reason",&[reason as u8],1)?;
        }
        append(&self.file, "integrity/block_sha256", &hash, 1)?;
        if let Some(t)=began {self.timing_ns[2]+=t.elapsed().as_nanos();}
        self.pending_commits.extend_from_slice(&[self.rows as u64,r.start,r.end]);
        self.rows += 1;
        self.end = r.end;
        self.root.update(hash);
        self.pending_bytes+=r.sum.len()*8+r.count.len()*8+r.flags.len()*4+bytes.len();
        if self.last_commit.elapsed()>=std::time::Duration::from_secs(1) && self.contract.integration_spectra.is_some() || self.pending_bytes>=64*1024*1024 && self.contract.integration_spectra.is_some() || self.pending_commits.len()/3>=self.commit_rows || self.end==decimal(&self.contract.end_sample0)? {
            self.commit_pending()?;
        }
        Ok(())
    }
    /// Keep a verified prefix available when the transport ends without sealing.
    pub fn flush_prefix(&mut self) -> Result<()> {
        self.commit_pending()
    }
    fn commit_pending(&mut self)->Result<()> {
        if self.pending_commits.is_empty() {return Ok(());}
        let began=self.profiling.then(std::time::Instant::now);
        // Publish no commit until every preceding science row/hash is durable.
        // Readers still independently verify each visible commit/hash. Physical
        // power-loss atomicity of HDF5 metadata requires separate qualification.
        durable(&self.file,&self.partial)?;
        append(&self.file,"integrity/commits",&self.pending_commits,self.pending_commits.len()/3)?;
        durable(&self.file,&self.partial)?;
        self.pending_commits.clear();
        self.pending_bytes=0;self.last_commit=std::time::Instant::now();
        if let Some(t)=began {self.timing_ns[3]+=t.elapsed().as_nanos();}
        Ok(())
    }
    pub fn event(&mut self, event: &Value) -> Result<()> {
        ensure!(event.is_object(), "event must be an object");
        let mut positioned;
        let event = if event["type"] == "model_loaded" {
            positioned = event.clone();
            positioned["before_row"] = json!(self.rows.to_string());
            &positioned
        } else {event};
        self.quality.event(event);
        let bytes = serde_json::to_vec(event)?;
        let offset = append(&self.file, "events/bytes", &bytes, bytes.len())?;
        append(
            &self.file,
            "events/index",
            &[offset as u64, bytes.len() as u64],
            1,
        )?;
        durable(&self.file, &self.partial)
    }
    pub fn seal(mut self, reason: &str) -> Result<PathBuf> {
        self.commit_pending()?;
        if self.profiling {
            eprintln!("{}",json!({"writer_profile":{"inputs":self.contract.inputs.len(),"dump_ms":self.contract.dump_ms,
                "validate_ms":self.timing_ns[0] as f64/1e6,"hash_ms":self.timing_ns[1] as f64/1e6,
                "write_ms":self.timing_ns[2] as f64/1e6,"durable_ms":self.timing_ns[3] as f64/1e6}}));
        }
        let complete = self.rows > 0
            && self.end == decimal(&self.contract.end_sample0)?
            && reason == "completed";

        let result = json!({"scope":"node","complete":complete,"reason":reason,"rows":self.rows,"end_sample0":self.end.to_string(),"cluster_complete":null,"acquisition_result":self.quality.result(complete),"quality":self.quality.report(),"science_qualification":"not_assessed"});
        let bytes = serde_json::to_vec(&result)?;
        append(&self.file, "observation/result", &bytes, bytes.len())?;
        let mut h = self.root;
        for value in self.file.dataset("events/index")?.read_raw::<u64>()? {
            h.update(value.to_le_bytes());
        }
        // Avoid buffering a night's model events in RAM at seal time.
        let events = self.file.dataset("events/bytes")?;
        const CHUNK:usize=4*1024*1024;
        for start in (0..events.size()).step_by(CHUNK) {
            let chunk=events.read_slice_1d::<u8,_>(start..(start+CHUNK).min(events.size()))?;
            h.update(chunk.as_slice().context("event layout")?);
        }
        h.update(&bytes);
        let hash = h.finalize();
        append(&self.file, "integrity/seal", hash.as_slice(), 32)?;
        durable(&self.file, &self.partial)?;
        self.file.close()?;
        fs::rename(&self.partial, &self.final_path)?;
        fs::File::open(self.final_path.parent().unwrap())?.sync_all()?;
        Ok(self.final_path)
    }
}
/// Independent, bounded scientific-array reads; never loads the full observation.
pub fn review(path: &Path) -> Result<Value> {
    inspect(path, false, |_,_|Ok(()))
}
/// Read and verify only committed products from a live/interrupted file. This
/// never repairs, truncates, resumes, renames or claims the observation complete.
pub fn review_committed(path: &Path) -> Result<Value> {
    inspect(path, true, |_,_|Ok(()))
}
/// Stream one integration from a previously verified node archive.
pub fn integration(f: &hdf5::File, i: usize) -> Result<Row> {
    let idx = read::<u64>(f, "provenance/index", i, 1)?;
    read_integration(f, i, &idx)
}

fn read_integration(f: &hdf5::File, i: usize, idx: &[u64]) -> Result<Row> {
    ensure!(idx.len() == 2, "invalid provenance index");
    Ok(Row {
            start: read::<u64>(f, "time/start_sample0", i, 1)?[0],
            end: read::<u64>(f, "time/end_sample0", i, 1)?[0],
            dump_index: read::<u64>(f, "time/dump_index", i, 1)?[0],
            sum: read(f, "visibility/sum", i, 1)?,
            count: read(f, "visibility/valid_count", i, 1)?,
            flags: read(f, "visibility/flags", i, 1)?,
            provenance: serde_json::from_slice(&read::<u8>(
                f,
                "provenance/bytes",
                idx[0] as usize,
                idx[1] as usize,
            )?)?,
    })
}

/// Inspect rows during seal verification. Publish derived evidence only after
/// this returns success. The final event and file checks run after the rows.
pub fn review_rows(path:&Path, visit:impl FnMut(&Contract,&Row)->Result<()>) -> Result<Value>{
    inspect(path, false, visit)
}
fn inspect(path: &Path, allow_partial: bool, mut visit:impl FnMut(&Contract,&Row)->Result<()>) -> Result<Value> {
    let f = hdf5::File::open_as(
        path,
        if allow_partial {
            hdf5::file::OpenMode::ReadSWMR
        } else {
            hdf5::file::OpenMode::Read
        },
    )?;
    ensure!(
        [SCHEMA.as_bytes(),b"xengine.node-observation.v2".as_slice()].contains(&f.dataset("observation/schema")?.read_raw::<u8>()?.as_slice()),
        "schema mismatch"
    );
    let bytes = f.dataset("observation/contract")?.read_raw::<u8>()?;
    let c: Contract = serde_json::from_slice(&bytes)?;
    c.validate()?;
    ensure!(
        f.dataset("axes/inputs")?.read_raw::<u8>()? == serde_json::to_vec(&c.inputs)?,
        "input map mismatch"
    );
    ensure!(
        f.dataset("observation/expected_nodes")?.read_raw::<u8>()?
            == serde_json::to_vec(&c.assignments)?,
        "node assignment mismatch"
    );
    let expected_frequency: Vec<_> = c
        .bins()
        .iter()
        .map(|&b| {
            c.center_hz
                + f64::from(if b < 2048 { b as i32 } else { b as i32 - 4096 })
                    * f64::from(c.sample_rate_hz)
                    / 4096.
        })
        .collect();
    ensure!(
        f.dataset("axes/frequency_hz")?.read_raw::<f64>()? == expected_frequency,
        "RF frequency axis mismatch"
    );
    if f.link_exists("axes/science_flags") || spur_items(&c).is_some(){
        let mask=f.dataset("axes/science_flags")?;
        ensure!(mask.shape()==[c.bins().len(),c.pairs().len()] && mask.read_raw::<u8>()?==science_flags(&c),"science flag contract mismatch");
    }
    let pairs = c.pairs().len();
    let bins = c.bins().len();
    ensure!(
        f.dataset("visibility/sum")?.shape().get(1..) == Some([bins, pairs, 2].as_slice())
            && f.dataset("visibility/valid_count")?.shape().get(1..)
                == Some([bins, pairs].as_slice())
            && f.dataset("visibility/flags")?.shape().get(1..) == Some([bins, pairs].as_slice()),
        "scientific array axes mismatch"
    );
    for (name, tail) in [
        ("integrity/commits", 3),
        ("integrity/block_sha256", 32),
        ("provenance/index", 2),
        ("events/index", 2),
    ] {
        ensure!(
            f.dataset(name)?.shape().get(1..) == Some([tail].as_slice()),
            "index dimensions: {name}"
        );
    }
    ensure!(
        f.dataset("axes/raw_bin_index")?.read_raw::<u32>()? == c.bins(),
        "frequency map mismatch"
    );
    ensure!(
        f.dataset("axes/baseline_pairs")?.shape() == [pairs, 2]
            && f.dataset("axes/baseline_pairs")?.read_raw::<u32>()?
                == c.pairs().iter().flatten().copied().collect::<Vec<_>>(),
        "baseline map mismatch"
    );
    let mut h = Sha256::new();
    h.update(&bytes);
    let rows = f.dataset("integrity/commits")?.shape()[0];
    let mut end = decimal(&c.start_sample0)?;
    let has_uvw = f.link_exists("visibility/uvw_m");
    if has_uvw {
        let shape = f.dataset("visibility/uvw_m")?.shape();
        ensure!(shape.get(1..) == Some(uvw_shape(&c).as_slice()) && shape[0] >= rows,
                "UVW shape mismatch");
    }
    let mut quality = crate::quality::Quality::new(&c)?;
    let event_index = f.dataset("events/index")?.read_raw::<u64>()?;
    let events = f.dataset("events/bytes")?;
    let mut pending = event_index.chunks_exact(2);
    let mut next_event = None;
    let mut provenance_end = 0u64;
    for i in 0..rows {
        let idx = read::<u64>(&f, "provenance/index", i, 1)?;
        ensure!(idx[0] == provenance_end, "provenance index discontinuity");
        provenance_end = idx[0]
            .checked_add(idx[1])
            .context("provenance index overflow")?;
        let r = read_integration(&f, i, &idx)?;
        validate_row(&c, &r, end)?;
        ensure!(r.dump_index==i as u64,"row sequence mismatch");
        if c.integration_spectra.is_some() {
            let reason=match r.provenance["close_reason"].as_str().unwrap_or("complete"){ "complete"=>0u8,"reconfigured"=>1,"stopped"=>2,_=>3};
            ensure!(read::<u8>(&f,"time/close_reason",i,1)?==[reason],"closure reason mismatch");
            let origin=decimal(c.science["spectrum_origin_sample0"].as_str().context("origin")?)?;let stride=c.spectrum_stride();
            for (name,value) in [("start_frame",(r.start-origin)/stride),("end_frame",(r.end-origin)/stride),("span_frames",(r.end-r.start)/stride),
                ("requested_frames",decimal(r.provenance["integration_spectra"].as_str().context("spectra")?)?),("integration_revision",decimal(r.provenance["integration_revision"].as_str().context("revision")?)?)] {
                ensure!(read::<u64>(&f,&format!("time/{name}"),i,1)?==[value],"v2 metadata mismatch: {name}");
            }
        }
        ensure!(has_uvw == r.provenance.get("uvw_sha256").is_some(), "missing UVW data or digest");
        if has_uvw {
            let uvw = read::<f64>(&f, "visibility/uvw_m", i, 1)?;
            ensure!(r.provenance["uvw_sha256"] == uvw_digest(&uvw), "UVW checksum mismatch");
        }
        let hash = hash_row(&r)?;
        ensure!(
            read::<u8>(&f, "integrity/block_sha256", i, 1)? == hash,
            "scientific content checksum mismatch"
        );
        ensure!(
            read::<u64>(&f, "integrity/commits", i, 1)? == [i as u64, r.start, r.end],
            "commit identity mismatch"
        );
        // Apply only evidence delivered before this integration. Historical
        // events without a row position cannot authorize a guard exemption.
        loop {
            if next_event.is_none() {
                let Some(ix) = pending.next() else { break };
                let end = ix[0].checked_add(ix[1]).context("event index overflow")?;
                if allow_partial && end > events.size() as u64 {break}
                let bytes = events.read_slice_1d::<u8,_>(usize::try_from(ix[0])?..usize::try_from(end)?)?;
                let e: Value = serde_json::from_slice(bytes.as_slice().context("event layout")?)?;
                if e["type"] != "model_loaded" {continue}
                let Some(at) = e["before_row"].as_str().and_then(|v|v.parse::<usize>().ok()) else {continue};
                next_event = Some((at,e));
            }
            if next_event.as_ref().unwrap().0 > i {break}
            quality.event(&next_event.take().unwrap().1);
        }
        quality.observe(&c,&r)?;
        visit(&c,&r)?;
        end = r.end;
        h.update(hash);
    }
    let result = f.dataset("observation/result")?.read_raw::<u8>()?;
    if allow_partial && (result.is_empty() || f.dataset("integrity/seal")?.size() != 32) {
        return Ok(
            json!({"status":"UNSEALED","observation_id":c.observation_id,"node_id":c.node_id,"complete":false,"committed_rows":rows,
            "committed_end_sample0":end.to_string(),"uncommitted_tail_ignored":true,"science_qualification":"not_assessed"}),
        );
    }
    if has_uvw {
        ensure!(f.dataset("visibility/uvw_m")?.shape()[0] == rows, "uncommitted UVW tail");
    }
    ensure!(
        !result.is_empty(),
        "unsealed observation; committed data retained"
    );
    let value: Value = serde_json::from_slice(&result)?;
    ensure!(
        value["rows"] == rows && value["end_sample0"] == end.to_string(),
        "result coverage mismatch"
    );
    ensure!(
        value["complete"]
            == (rows > 0 && end == decimal(&c.end_sample0)? && value["reason"] == "completed"),
        "false completion claim"
    );
    ensure!(
        f.dataset("provenance/bytes")?.size() as u64 == provenance_end,
        "uncommitted provenance tail"
    );

    for value in &event_index {h.update(value.to_le_bytes());}
    let mut event_end = 0usize;
    for index in event_index.chunks_exact(2) {
        let start = usize::try_from(index[0])?;
        let length = usize::try_from(index[1])?;
        ensure!(start == event_end, "event index discontinuity");
        event_end = start.checked_add(length).context("event index overflow")?;
        ensure!(event_end<=events.size(), "event beyond end");
        let event=events.read_slice_1d::<u8,_>(start..event_end)?;
        let bytes=event.as_slice().context("event layout")?;
        ensure!(serde_json::from_slice::<Value>(bytes)?.is_object(),"invalid event record");
        h.update(bytes);
    }
    ensure!(event_end == events.size(), "uncommitted event tail");
    h.update(&result);
    ensure!(
        f.dataset("integrity/seal")?.read_raw::<u8>()? == h.finalize().as_slice(),
        "seal checksum mismatch"
    );
    for key in [
        "time/start_sample0",
        "time/end_sample0",
        "time/dump_index",
        "visibility/sum",
        "visibility/valid_count",
        "visibility/flags",
        "provenance/index",
        "integrity/block_sha256",
    ] {
        ensure!(
            f.dataset(key)?.shape()[0] == rows,
            "uncommitted extent in sealed file"
        );
    }
    ensure!(
        f.dataset("axes/raw_bin_index")?.read_raw::<u32>()? == c.bins(),
        "frequency map mismatch"
    );
    ensure!(
        f.dataset("axes/baseline_pairs")?.read_raw::<u32>()?
            == c.pairs().iter().flatten().copied().collect::<Vec<_>>(),
        "baseline map mismatch"
    );
    let report = quality.report();
    if value.get("quality").is_some() {
        ensure!(value["quality"] == serde_json::from_slice::<Value>(&serde_json::to_vec(&report)?)?
            && value["acquisition_result"] == quality.result(value["complete"] == true), "quality summary mismatch");
    }
    Ok(
        json!({"status":"PASS","observation_id":c.observation_id,"node_id":c.node_id,"complete":value["complete"],"rows":rows,"bins":c.bins().len(),"pairs":c.pairs().len(),"scope":"node","cluster_complete":null,"acquisition_result":value["acquisition_result"],"quality":report,"reassessed_acquisition_result":quality.result(value["complete"]==true)}),
    )
}

/// Offline federation, not a runtime coordinator. Missing nodes remain explicit.
pub fn review_set(paths: &[PathBuf]) -> Result<Value> {
    ensure!(!paths.is_empty(), "no node files supplied");
    let mut identity = None;
    let mut expected = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    let mut reports = Vec::new();
    for path in paths {
        let report = review(path)?;
        let file = hdf5::File::open(path)?;
        let bytes = file.dataset("observation/contract")?.read_raw::<u8>()?;
        let mut value: Value = serde_json::from_slice(&bytes)?;
        let node = value["node_id"]
            .as_str()
            .context("node identity")?
            .to_owned();
        ensure!(seen.insert(node), "duplicate node file");
        expected = serde_json::from_value::<Vec<xengine_config::node::Assignment>>(
            value["assignments"].clone(),
        )?
        .into_iter()
        .map(|a| a.node_id)
        .collect();
        value.as_object_mut().unwrap().remove("node_id");
        value.as_object_mut().unwrap().remove("instance_id");
        if let Some(science) = value["science"].as_object_mut() {
            science.remove("interface");
            science.remove("gpu_device");
            science.remove("compute");
            if let Some(binding) = science
                .get_mut("grid_binding")
                .and_then(Value::as_object_mut)
            {
                binding.remove("probe");
                binding.remove("probe_sha256");
            }
        }
        if let Some(ref previous) = identity {
            ensure!(
                previous == &value,
                "files belong to different observation contracts"
            );
        } else {
            identity = Some(value);
        }
        reports.push(report);
    }
    let missing: Vec<_> = expected.into_iter().filter(|n| !seen.contains(n)).collect();
    let complete = missing.is_empty() && reports.iter().all(|r| r["complete"] == true);
    Ok(
        json!({"status":if complete{"COMPLETE"}else{"INCOMPLETE"},"scope":"archive_coverage","science_qualification":"not_assessed","missing_nodes":missing,"acquisition_result":if reports.iter().any(|r|r["acquisition_result"]=="FAIL"){"FAIL"}else if complete&&reports.iter().all(|r|r["acquisition_result"]=="PASS"){"PASS"}else{"INCOMPLETE"},"nodes":reports}),
    )
}
