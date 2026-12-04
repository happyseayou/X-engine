//! One append-only HDF5 per observation. A small, fsynced journal commits slices,
//! never another copy of the scientific arrays. Only a sealed file is published.
use anyhow::{ensure, Context, Result};
use hdf5::{Group, H5Type, Hyperslab, SliceOrIndex};
use ndarray::{ArrayViewD, IxDyn};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
};

pub const FORMAT: &str = "xengine.observation.v1";
pub const HASH_SCHEME: &str = "xengine.block.sha256.v1";
pub const DATA_FILE: &str = "observation.h5";
const PARTIAL: &str = "observation.h5.partial";

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq)]
pub struct Span {
    pub start: usize,
    pub count: usize,
    pub ranges_start: usize,
    pub ranges_count: usize,
}

pub struct Store {
    file: hdf5::File,
    dir: PathBuf,
    native: usize,
    second: usize,
    blocks: usize,
    manifest: File,
}

fn selection(start: usize, count: usize, rank: usize) -> Hyperslab {
    let mut slices: Vec<SliceOrIndex> = vec![(start..start + count).into()];
    slices.extend((1..rank).map(|_| SliceOrIndex::from(..)));
    slices.into()
}

/// Append along the first axis; all other axes and the on-disk type are fixed.
fn append<T: H5Type>(group: &Group, name: &str, values: &[T], shape: &[usize]) -> Result<usize> {
    ensure!(
        !shape.is_empty() && shape.iter().product::<usize>() == values.len(),
        "append shape mismatch"
    );
    let ds = if group.link_exists(name) {
        group.dataset(name)?
    } else {
        let mut extents: Vec<hdf5::Extent> = shape.iter().copied().map(Into::into).collect();
        extents[0] = (0..).into();
        let mut chunk = shape.to_vec();
        chunk[0] = if shape.len() == 1 {
            1024
        } else if name == "valid_ranges_u64" {
            256
        } else {
            1
        };
        group
            .new_dataset::<T>()
            .shape(extents)
            .chunk(chunk)
            .create(name)?
    };
    let mut size = ds.shape();
    ensure!(
        ds.dtype()?.is::<T>() && size[1..] == shape[1..],
        "append schema mismatch: {name}"
    );
    let start = size[0];
    if shape[0] > 0 {
        size[0] = start.checked_add(shape[0]).context("append overflow")?;
        ds.resize(size)?;
        ds.write_slice(
            ArrayViewD::from_shape(IxDyn(shape), values)?,
            selection(start, shape[0], shape.len()),
        )?;
    }
    Ok(start)
}

fn append_rows(
    group: &Group,
    rows: &[std::sync::Arc<xengine_core::current::NativeProduct>],
) -> Result<Span> {
    let n = rows.len();
    let sums: Vec<_> = rows.iter().flat_map(|r| r.sum.iter().copied()).collect();
    let counts: Vec<_> = rows
        .iter()
        .flat_map(|r| r.n_valid.iter().copied())
        .collect();
    let start = append(group, "sum_i64", &sums, &[n, 4096, 36, 2])?;
    ensure!(
        append(group, "n_valid", &counts, &[n, 4096, 36])? == start,
        "count offset mismatch"
    );
    let ranges: Vec<_> = rows
        .iter()
        .enumerate()
        .flat_map(|(i, r)| {
            r.valid_ranges
                .iter()
                .flat_map(move |v| [(start + i) as u64, v[0], v[1]])
        })
        .collect();
    let ranges_count = ranges.len() / 3;
    let ranges_start = append(group, "valid_ranges_u64", &ranges, &[ranges_count, 3])?;
    for (name, values) in super::record::row_columns(rows) {
        ensure!(
            append(group, name, &values, &[n])? == start,
            "column offset mismatch: {name}"
        );
    }
    Ok(Span {
        start,
        count: n,
        ranges_start,
        ranges_count,
    })
}

impl Store {
    pub fn create(dir: &Path, settings: &Value) -> Result<Self> {
        ensure!(
            !dir.join(DATA_FILE).exists(),
            "observation output already exists"
        );
        let file = hdf5::File::create_excl(dir.join(PARTIAL))?;
        file.create_group("native")?;
        file.create_group("one_second")?;
        file.create_group("commits")?;
        file.new_attr::<u8>().create("sealed")?.write_scalar(&0)?;
        file.new_attr::<u8>().create("complete")?.write_scalar(&0)?;
        for (name, value) in [
            ("settings_json", settings.clone()),
            (
                "metadata_json",
                json!({
                    "schema": FORMAT, "visibility_definition":"sum(Xi*conj(Xj)); mean=sum/n_valid",
                    "sample0_rate_hz":320000000,"pairs":xengine_core::current::pair_list(),
                    "native_integration_ms":settings["dump_ms"].as_u64().unwrap_or(100),
                    "commit_interval_ms":1000,"hash_scheme":HASH_SCHEME,
                    "valid_range_row_index":"global within native or one_second dataset"
                }),
            ),
        ] {
            let bytes = serde_json::to_vec(&value)?;
            file.new_dataset::<u8>()
                .shape(bytes.len())
                .create(name)?
                .write_raw(&bytes)?;
        }
        let manifest = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(dir.join("manifest.jsonl"))?;
        file.flush()?;
        File::open(dir.join(PARTIAL))?.sync_all()?;
        File::open(dir)?.sync_all()?;
        Ok(Self {
            file,
            dir: dir.into(),
            native: 0,
            second: 0,
            blocks: 0,
            manifest,
        })
    }

    pub fn append(&mut self, block: &super::record::ProductBlock, input_rows: usize) -> Result<()> {
        let native = append_rows(&self.file.group("native")?, &block.native)?;
        let one_second = append_rows(&self.file.group("one_second")?, &block.one_second)?;
        ensure!(
            native.start == self.native && one_second.start == self.second,
            "noncontiguous append"
        );
        let bytes = serde_json::to_vec(&block.metadata)?;
        let commits = self.file.group("commits")?;
        let meta_start = append(&commits, "metadata_bytes", &bytes, &[bytes.len()])?;
        let index = [
            native.start,
            native.count,
            native.ranges_start,
            native.ranges_count,
            one_second.start,
            one_second.count,
            one_second.ranges_start,
            one_second.ranges_count,
            meta_start,
            bytes.len(),
            input_rows,
        ]
        .map(|v| v as u64);
        ensure!(
            append(&commits, "index_u64", &index, &[1, index.len()])? == self.blocks,
            "commit index mismatch"
        );
        let view = BlockView::new(
            self.file.group("/")?,
            Some(native),
            Some(one_second),
            block.metadata.clone(),
        );
        let sha = view.digest()?;
        let raw_hash = hex::decode(&sha)?;
        append(&commits, "sha256_u8", &raw_hash, &[1, 32])?;
        // Commit ordering: all HDF5 arrays durable, then journal durable. No
        // successful result may refer to data that has not reached both stores.
        self.file.flush()?;
        File::open(self.dir.join(PARTIAL))?.sync_all()?;
        writeln!(
            self.manifest,
            "{}",
            json!({"file":DATA_FILE,"storage_format":FORMAT,
            "hash_scheme":HASH_SCHEME,"block":self.blocks,"sha256":sha,
            "native":native,"one_second":one_second,"metadata_start":meta_start,"metadata_bytes":bytes.len(),
            "rows":native.count,"input_rows":input_rows,"dump_ms":block.metadata["native_integration_ms"],
            "sample0_start":block.native.first().unwrap().sample0_start.to_string(),
            "sample0_end":block.native.last().unwrap().sample0_end.to_string()})
        )?;
        self.manifest.sync_all()?;
        self.native += native.count;
        self.second += one_second.count;
        self.blocks += 1;
        Ok(())
    }

    pub fn seal(self, complete: bool) -> Result<()> {
        self.file
            .attr("complete")?
            .write_scalar(&u8::from(complete))?;
        self.file.attr("sealed")?.write_scalar(&1)?;
        self.file.flush()?;
        self.file.close()?;
        File::open(self.dir.join(PARTIAL))?.sync_all()?;
        ensure!(
            !self.dir.join(DATA_FILE).exists(),
            "refuse to overwrite observation"
        );
        fs::rename(self.dir.join(PARTIAL), self.dir.join(DATA_FILE))?;
        File::open(&self.dir)?.sync_all()?;
        Ok(())
    }
}

/// Bounded dataset view used by the independent reviewer for old shards and
/// new contiguous arrays alike. Never read an eight-hour dataset into memory.
pub struct DatasetView {
    ds: hdf5::Dataset,
    start: usize,
    count: usize,
}
impl DatasetView {
    pub fn shape(&self) -> Vec<usize> {
        let mut s = self.ds.shape();
        s[0] = self.count;
        s
    }
    pub fn read_raw<T: H5Type>(&self) -> Result<Vec<T>> {
        ensure!(
            self.ds.dtype()?.is::<T>(),
            "wrong scientific dataset type: {}",
            self.ds.name()
        );
        if self.count == 0 {
            return Ok(Vec::new());
        }
        Ok(self
            .ds
            .read_slice::<T, _, IxDyn>(selection(self.start, self.count, self.ds.ndim()))?
            .into_raw_vec())
    }
}

pub struct BlockView {
    group: Group,
    native: Option<Span>,
    second: Option<Span>,
    pub metadata: Value,
}
fn hash_words(sha: &mut Sha256, words: impl IntoIterator<Item = u64>) {
    let mut bytes = Vec::with_capacity(65536);
    for word in words {
        bytes.extend_from_slice(&word.to_le_bytes());
        if bytes.len() == 65536 {
            sha.update(&bytes);
            bytes.clear();
        }
    }
    sha.update(bytes);
}
impl BlockView {
    fn new(group: Group, native: Option<Span>, second: Option<Span>, metadata: Value) -> Self {
        Self {
            group,
            native,
            second,
            metadata,
        }
    }
    pub fn dataset(&self, key: &str) -> Result<DatasetView> {
        let ds = self.group.dataset(key)?;
        let shape = ds.shape();
        ensure!(!shape.is_empty(), "unexpected scalar dataset");
        let span = if key.starts_with("native/") {
            self.native
        } else {
            self.second
        };
        let (start, count) = match span {
            Some(s) if key.ends_with("/valid_ranges_u64") => (s.ranges_start, s.ranges_count),
            Some(s) => (s.start, s.count),
            None => (0, shape[0]),
        };
        ensure!(
            start.checked_add(count).is_some_and(|end| end <= shape[0]),
            "slice outside dataset"
        );
        Ok(DatasetView { ds, start, count })
    }
    pub fn link_exists(&self, key: &str) -> bool {
        if key == "one_second" && self.second.is_some_and(|s| s.count == 0) {
            return false;
        }
        self.group.link_exists(key)
    }
    pub fn row_base(&self) -> usize {
        self.native.map_or(0, |s| s.start)
    }
    fn digest(&self) -> Result<String> {
        let mut sha = Sha256::new();
        sha.update(HASH_SCHEME.as_bytes());
        let metadata = serde_json::to_vec(&self.metadata)?;
        sha.update((metadata.len() as u64).to_le_bytes());
        sha.update(metadata);
        for prefix in ["native", "one_second"] {
            if !self.link_exists(prefix) {
                continue;
            }
            let mut names = self.group.group(prefix)?.member_names()?;
            names.sort();
            for name in names {
                let key = format!("{prefix}/{name}");
                let ds = self.dataset(&key)?;
                sha.update((key.len() as u64).to_le_bytes());
                sha.update(key.as_bytes());
                sha.update((ds.shape().len() as u64).to_le_bytes());
                for n in ds.shape() {
                    sha.update((n as u64).to_le_bytes());
                }
                if name == "sum_i64" {
                    sha.update(b"i64");
                    hash_words(
                        &mut sha,
                        ds.read_raw::<i64>()?.into_iter().map(|v| v as u64),
                    );
                } else {
                    sha.update(b"u64");
                    hash_words(&mut sha, ds.read_raw::<u64>()?);
                }
            }
        }
        Ok(hex::encode(sha.finalize()))
    }
}

pub fn open_block(root: &Path, entry: &Value, file: Option<&hdf5::File>) -> Result<BlockView> {
    if entry["storage_format"] == FORMAT {
        ensure!(
            entry["file"] == DATA_FILE && entry["hash_scheme"] == HASH_SCHEME,
            "unknown storage/hash format"
        );
        let file = file.context("missing observation file")?;
        let native: Span = serde_json::from_value(entry["native"].clone())?;
        let second: Span = serde_json::from_value(entry["one_second"].clone())?;
        let n = |key: &str| -> Result<usize> {
            usize::try_from(entry[key].as_u64().context("missing journal index")?)
                .map_err(Into::into)
        };
        let index = n("block")?;
        let expected = [
            native.start,
            native.count,
            native.ranges_start,
            native.ranges_count,
            second.start,
            second.count,
            second.ranges_start,
            second.ranges_count,
            n("metadata_start")?,
            n("metadata_bytes")?,
            n("input_rows")?,
        ]
        .map(|v| v as u64);
        let ds = file.dataset("commits/index_u64")?;
        ensure!(
            ds.shape().get(1) == Some(&11) && index < ds.shape()[0],
            "invalid commit index"
        );
        ensure!(
            ds.read_slice_2d::<u64, _>((index..index + 1, ..))?
                .into_raw_vec()
                == expected,
            "journal/HDF5 index mismatch"
        );
        let bytes = file
            .dataset("commits/metadata_bytes")?
            .read_slice_1d::<u8, _>(
                n("metadata_start")?..n("metadata_start")? + n("metadata_bytes")?,
            )?
            .into_raw_vec();
        let view = BlockView::new(
            file.group("/")?,
            Some(native),
            Some(second),
            serde_json::from_slice(&bytes)?,
        );
        let sha = view.digest()?;
        ensure!(
            Some(sha.as_str()) == entry["sha256"].as_str(),
            "block SHA mismatch"
        );
        let stored = file
            .dataset("commits/sha256_u8")?
            .read_slice_2d::<u8, _>((index..index + 1, ..))?
            .into_raw_vec();
        ensure!(stored == hex::decode(&sha)?, "HDF5/journal SHA mismatch");
        Ok(view)
    } else {
        ensure!(
            entry.get("storage_format").is_none(),
            "unsupported storage format"
        );
        let name = entry["file"].as_str().context("manifest filename")?;
        ensure!(
            !name.contains('/') && name.starts_with("products-") && name.ends_with(".h5"),
            "invalid manifest path"
        );
        let mut input = File::open(root.join(name))?;
        let mut sha = Sha256::new();
        std::io::copy(&mut input, &mut sha)?;
        ensure!(
            hex::encode(sha.finalize()) == entry["sha256"],
            "SHA mismatch: {name}"
        );
        let file = hdf5::File::open(root.join(name))?;
        let metadata = serde_json::from_slice(&file.dataset("metadata_json")?.read_raw::<u8>()?)?;
        Ok(BlockView::new(file.group("/")?, None, None, metadata))
    }
}
