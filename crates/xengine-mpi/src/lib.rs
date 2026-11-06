use anyhow::{bail, Context, Result};
use parking_lot::{Mutex, MutexGuard};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    ffi::{c_char, c_int, c_uint, c_void, CString},
    fs,
    path::{Path, PathBuf},
    ptr,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
};
use xengine_core::VisibilityChunk;

unsafe extern "C" {
    fn xmpi_init(rank: *mut c_int, size: *mut c_int, provided: *mut c_int) -> c_int;
    fn xmpi_finalize() -> c_int;
    fn xmpi_barrier_control() -> c_int;
    fn xmpi_barrier_io() -> c_int;
    fn xmpi_bcast(data: *mut c_void, length: c_int, root: c_int) -> c_int;
    fn xmpi_bcast_u64(value: *mut u64, root: c_int) -> c_int;
    fn xmpi_all_true(local: c_int, all: *mut c_int) -> c_int;
    fn xmpi_gather_hash(local: *const u8, all: *mut u8, root: c_int) -> c_int;
    fn xmpi_abort(code: c_int) -> c_int;
    fn xmpi_writer_open(
        path: *const c_char,
        ntime: u64,
        nblocks: u64,
        nchan: u64,
        ncorr: u64,
        pairs: *const u16,
        json: *const u8,
        json_len: u64,
    ) -> *mut c_void;
    fn xmpi_writer_write(
        handle: *mut c_void,
        time: u64,
        block_start: u64,
        block_count: u64,
        vis: *const f64,
        count: *const u64,
        flags: *const u8,
        id: u64,
        start: u64,
        end: u64,
    ) -> c_int;
    fn xmpi_writer_mode(handle: *mut c_void, cause: *mut c_uint) -> c_int;
    fn xmpi_writer_close(handle: *mut c_void) -> c_int;
}

pub const MPI_THREAD_MULTIPLE: i32 = 3;
#[derive(Debug)]
pub struct MpiContext {
    rank: i32,
    size: i32,
    provided: i32,
    finalized: AtomicBool,
    control_gate: Mutex<()>,
    coord_gate: Mutex<()>,
    io_gate: Mutex<()>,
}
unsafe impl Send for MpiContext {}
unsafe impl Sync for MpiContext {}
impl MpiContext {
    pub fn initialize() -> Result<Self> {
        let (mut rank, mut size, mut provided) = (0, 0, 0);
        if unsafe { xmpi_init(&mut rank, &mut size, &mut provided) } != 0 {
            bail!("MPI_Init_thread failed")
        }
        if provided < MPI_THREAD_MULTIPLE {
            unsafe { xmpi_abort(71) };
            bail!("MPI thread support {provided} is below MULTIPLE")
        }
        Ok(Self {
            rank,
            size,
            provided,
            finalized: AtomicBool::new(false),
            control_gate: Mutex::new(()),
            coord_gate: Mutex::new(()),
            io_gate: Mutex::new(()),
        })
    }
    pub fn rank(&self) -> i32 {
        self.rank
    }
    pub fn size(&self) -> i32 {
        self.size
    }
    pub fn thread_level(&self) -> i32 {
        self.provided
    }
    pub fn require_world(&self, n: i32) -> Result<()> {
        if self.size != n {
            bail!("MPI world_size={}, expected {n}", self.size)
        }
        Ok(())
    }
    pub fn barrier_control(&self) -> Result<()> {
        let _guard = self.control_gate.lock();
        rc(unsafe { xmpi_barrier_control() }, "control barrier")
    }
    pub fn barrier_io(&self) -> Result<()> {
        let _guard = self.io_gate.lock();
        rc(unsafe { xmpi_barrier_io() }, "I/O barrier")
    }
    pub fn all_ready(&self, local: bool) -> Result<bool> {
        let _guard = self.coord_gate.lock();
        let mut all = 0;
        rc(
            unsafe { xmpi_all_true(local as i32, &mut all) },
            "ready allreduce",
        )?;
        Ok(all != 0)
    }
    pub fn broadcast_bytes(&self, root: i32, value: Option<&[u8]>) -> Result<Vec<u8>> {
        let _guard = self.control_gate.lock();
        let mut len = value.map_or(0, |x| x.len() as u64);
        rc(
            unsafe { xmpi_bcast_u64(&mut len, root) },
            "broadcast length",
        )?;
        if len > 64 * 1024 * 1024 {
            bail!("refuse MPI control message of {len} bytes")
        }
        let mut out = value.map_or_else(|| vec![0; len as usize], ToOwned::to_owned);
        rc(
            unsafe { xmpi_bcast(out.as_mut_ptr().cast(), out.len() as i32, root) },
            "broadcast payload",
        )?;
        Ok(out)
    }
    pub fn abort(&self, code: i32) -> ! {
        unsafe { xmpi_abort(code) };
        std::process::abort()
    }
    pub fn finalize(&self) -> Result<()> {
        if !self.finalized.swap(true, Ordering::SeqCst) {
            let _control_guard = self.control_gate.lock();
            let _coord_guard = self.coord_gate.lock();
            let _io_guard = self.io_gate.lock();
            rc(unsafe { xmpi_finalize() }, "MPI_Finalize")
        } else {
            Ok(())
        }
    }
    fn call_guard(&self) -> MutexGuard<'_, ()> {
        self.io_gate.lock()
    }
}
impl Drop for MpiContext {
    fn drop(&mut self) { /* shutdown order is controlled explicitly by the MPI worker */
    }
}
fn rc(value: i32, what: &str) -> Result<()> {
    if value == 0 {
        Ok(())
    } else {
        bail!("{what} failed")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WindowManifest {
    pub schema_version: u16,
    pub observation_id: String,
    pub window_id: u64,
    pub hdf5_path: String,
    pub hdf5_bytes: u64,
    pub integration_slots: u64,
    pub rank_hyperslab_sha256: Vec<String>,
    pub actual_collective_mode: i32,
    pub no_collective_cause: u32,
    pub partial: bool,
}

pub struct ParallelWindowWriter {
    mpi: Arc<MpiContext>,
    handle: *mut c_void,
    tmp: PathBuf,
    final_path: PathBuf,
    manifest_path: PathBuf,
    observation_id: String,
    window_id: u64,
    ntime: u64,
    rank_hash: Sha256,
    written: u64,
    mode: i32,
    cause: u32,
}
pub struct ParallelWindowSpec<'a> {
    pub root: &'a Path,
    pub observation_id: &'a str,
    pub window_id: u64,
    pub ntime: u64,
    pub total_blocks: usize,
    pub nchan: usize,
    pub baseline_pairs: &'a [(u16, u16)],
    pub metadata: &'a serde_json::Value,
}
impl ParallelWindowWriter {
    pub fn create(mpi: Arc<MpiContext>, spec: ParallelWindowSpec<'_>) -> Result<Self> {
        let dir = spec.root.join(spec.observation_id);
        if mpi.rank() == 0 {
            fs::create_dir_all(&dir)?;
        }
        mpi.barrier_io()?;
        let stem = format!(
            "observation-{}-window-{:06}",
            spec.observation_id, spec.window_id
        );
        let tmp = dir.join(format!("{stem}.h5.tmp"));
        let final_path = dir.join(format!("{stem}.h5"));
        let manifest_path = dir.join(format!("{stem}.manifest.json"));
        if mpi.rank() == 0 && tmp.exists() {
            fs::remove_file(&tmp)?;
        }
        mpi.barrier_io()?;
        let cpath = CString::new(tmp.to_string_lossy().as_bytes())?;
        let mut flat = Vec::with_capacity(spec.baseline_pairs.len() * 2);
        for &(a, b) in spec.baseline_pairs {
            flat.extend_from_slice(&[a, b]);
        }
        let json = serde_json::to_vec(spec.metadata)?;
        let handle = {
            let _guard = mpi.call_guard();
            unsafe {
                xmpi_writer_open(
                    cpath.as_ptr(),
                    spec.ntime,
                    spec.total_blocks as u64,
                    spec.nchan as u64,
                    spec.baseline_pairs.len() as u64,
                    flat.as_ptr(),
                    json.as_ptr(),
                    json.len() as u64,
                )
            }
        };
        if handle.is_null() {
            bail!("collective HDF5 create {} failed", tmp.display())
        }
        Ok(Self {
            mpi,
            handle,
            tmp,
            final_path,
            manifest_path,
            observation_id: spec.observation_id.into(),
            window_id: spec.window_id,
            ntime: spec.ntime,
            rank_hash: Sha256::new(),
            written: 0,
            mode: 0,
            cause: 0,
        })
    }
    pub fn write(&mut self, time_index: u64, chunk: &VisibilityChunk) -> Result<()> {
        chunk.validate_shapes().map_err(anyhow::Error::msg)?;
        if time_index >= self.ntime {
            bail!("time index outside 60-second window")
        }
        let first = *chunk.blocks.first().context("empty block ownership")? as u64;
        if chunk
            .blocks
            .iter()
            .enumerate()
            .any(|(i, &b)| u64::from(b) != first + i as u64)
        {
            bail!("rank blocks must be a contiguous hyperslab")
        }
        let rc = {
            let _guard = self.mpi.call_guard();
            unsafe {
                xmpi_writer_write(
                    self.handle,
                    time_index,
                    first,
                    chunk.blocks.len() as u64,
                    chunk.visibility_sum.as_ptr(),
                    chunk.valid_count.as_ptr(),
                    chunk.flags.as_ptr(),
                    chunk.integration_id,
                    chunk.sample0_start,
                    chunk.sample0_end,
                )
            }
        };
        if rc != 0 {
            bail!("collective HDF5 hyperslab write failed")
        }
        self.rank_hash.update(bytemuck_f64(&chunk.visibility_sum));
        self.rank_hash.update(bytemuck_u64(&chunk.valid_count));
        self.rank_hash.update(&chunk.flags);
        self.written += 1;
        self.mode = {
            let _guard = self.mpi.call_guard();
            unsafe { xmpi_writer_mode(self.handle, &mut self.cause) }
        };
        Ok(())
    }
    pub fn io_mode(&self) -> (i32, u32) {
        (self.mode, self.cause)
    }
    pub fn close(mut self) -> Result<Option<WindowManifest>> {
        let close_result = {
            let _guard = self.mpi.call_guard();
            unsafe { xmpi_writer_close(self.handle) }
        };
        if close_result != 0 {
            self.handle = ptr::null_mut();
            bail!("collective HDF5 close failed")
        }
        self.handle = ptr::null_mut();
        self.mpi.barrier_io()?;
        let local: [u8; 32] = self.rank_hash.clone().finalize().into();
        let mut gathered = if self.mpi.rank() == 0 {
            vec![0u8; 32 * self.mpi.size() as usize]
        } else {
            Vec::new()
        };
        let gather_result = {
            let _guard = self.mpi.call_guard();
            unsafe {
                xmpi_gather_hash(
                    local.as_ptr(),
                    if gathered.is_empty() {
                        ptr::null_mut()
                    } else {
                        gathered.as_mut_ptr()
                    },
                    0,
                )
            }
        };
        rc(gather_result, "hash gather")?;
        if self.mpi.rank() != 0 {
            return Ok(None);
        }
        fs::rename(&self.tmp, &self.final_path).context("commit collective HDF5")?;
        let bytes = fs::metadata(&self.final_path)?.len();
        let hashes = gathered.chunks_exact(32).map(hex::encode).collect();
        let manifest = WindowManifest {
            schema_version: 2,
            observation_id: self.observation_id.clone(),
            window_id: self.window_id,
            hdf5_path: self.final_path.to_string_lossy().into(),
            hdf5_bytes: bytes,
            integration_slots: self.ntime,
            rank_hyperslab_sha256: hashes,
            actual_collective_mode: self.mode,
            no_collective_cause: self.cause,
            partial: self.written < self.ntime,
        };
        let mt = self.manifest_path.with_extension("json.tmp");
        fs::write(&mt, serde_json::to_vec_pretty(&manifest)?)?;
        fs::rename(mt, &self.manifest_path)?;
        Ok(Some(manifest))
    }
}
impl Drop for ParallelWindowWriter {
    fn drop(&mut self) {
        if !self.handle.is_null() { /* collective close cannot safely run from Drop */ }
    }
}
fn bytemuck_f64(x: &[f64]) -> &[u8] {
    unsafe { std::slice::from_raw_parts(x.as_ptr().cast(), std::mem::size_of_val(x)) }
}
fn bytemuck_u64(x: &[u64]) -> &[u8] {
    unsafe { std::slice::from_raw_parts(x.as_ptr().cast(), std::mem::size_of_val(x)) }
}
