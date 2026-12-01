use thiserror::Error;

#[derive(Debug, Error)]
pub enum GpuError {
    #[error("CUDA backend error {code}: {message}")]
    Cuda { code: i32, message: String },
    #[error("input shape is invalid: {0}")]
    Shape(String),
    #[error("CUDA support was disabled at build time")]
    Disabled,
}

pub fn correlation_count(inputs: usize) -> usize {
    inputs * (inputs + 1) / 2
}

#[cfg(feature = "cuda")]
mod ffi {
    use std::ffi::{c_char, c_void};
    extern "C" {
        pub fn xengine_cuda_correlate_i64(context: *mut c_void, iq: *const i16,
            valid: *const u8, spectra: u32, sum: *mut i64, count: *mut u64,
            error: *mut c_char, capacity: usize) -> i32;
        pub fn xengine_cuda_correlate(
            iq: *const i16,
            input_valid: *const u8,
            phasors: *const f32,
            spectra: u32,
            channels: u32,
            inputs: u32,
            visibility_sum: *mut f64,
            valid_count: *mut u64,
            error: *mut c_char,
            error_capacity: usize,
        ) -> i32;
        pub fn xengine_cuda_create(
            max_spectra: u32,
            channels: u32,
            inputs: u32,
            error: *mut c_char,
            error_capacity: usize,
        ) -> *mut c_void;
        pub fn xengine_cuda_correlate_persistent(
            context: *mut c_void,
            iq: *const i16,
            input_valid: *const u8,
            phasors: *const f32,
            spectra: u32,
            packed_board_major: u32,
            visibility_sum: *mut f64,
            valid_count: *mut u64,
            error: *mut c_char,
            error_capacity: usize,
        ) -> i32;
        pub fn xengine_cuda_correlate_rings(
            context: *mut c_void,
            rings: *const super::SpecRingView,
            spectra: u32,
            sum: *mut f64,
            count: *mut u64,
            error: *mut c_char,
            capacity: usize,
        ) -> i32;
        pub fn xengine_cuda_host_map(
            pointer: *mut c_void,
            bytes: usize,
            device: *mut *mut c_void,
            error: *mut c_char,
            capacity: usize,
        ) -> i32;
        pub fn xengine_cuda_destroy(context: *mut c_void);
        pub fn xengine_cuda_host_register(
            pointer: *mut c_void,
            bytes: usize,
            error: *mut c_char,
            error_capacity: usize,
        ) -> i32;
        pub fn xengine_cuda_host_unregister(pointer: *mut c_void);
        pub fn xengine_cuda_memory_info(
            device: i32,
            free_bytes: *mut usize,
            total_bytes: *mut usize,
            error: *mut c_char,
            error_capacity: usize,
        ) -> i32;
    }
}

pub struct PinnedHostBuffer<T> {
    storage: Vec<T>,
}

impl<T: Copy + Default> PinnedHostBuffer<T> {
    pub fn zeroed(length: usize) -> Result<Self, GpuError> {
        let mut storage = vec![T::default(); length];
        #[cfg(feature = "cuda")]
        {
            let mut error = [0u8; 512];
            let code = unsafe {
                ffi::xengine_cuda_host_register(
                    storage.as_mut_ptr().cast(),
                    storage.len() * std::mem::size_of::<T>(),
                    error.as_mut_ptr().cast(),
                    error.len(),
                )
            };
            if code != 0 {
                return Err(GpuError::Cuda {
                    code,
                    message: error_message(&error),
                });
            }
            Ok(Self { storage })
        }
        #[cfg(not(feature = "cuda"))]
        {
            let _ = storage;
            Err(GpuError::Disabled)
        }
    }

    pub fn as_mut_slice(&mut self) -> &mut [T] {
        &mut self.storage
    }
}

#[cfg(feature = "cuda")]
impl<T> Drop for PinnedHostBuffer<T> {
    fn drop(&mut self) {
        unsafe { ffi::xengine_cuda_host_unregister(self.storage.as_mut_ptr().cast()) };
    }
}

/// Mapped pinned region; caller must keep its allocation alive and not move it.
pub struct MappedHostRegion {
    pub device: *mut u8,
    host: *mut std::ffi::c_void,
}
impl MappedHostRegion {
    /// # Safety
    /// Allocation must remain alive until drop; no GPU use may outlive it.
    pub unsafe fn new(host: *mut u8, bytes: usize) -> Result<Self, GpuError> {
        #[cfg(feature = "cuda")]
        {
            let mut device = std::ptr::null_mut();
            let mut error = [0u8; 512];
            let code = ffi::xengine_cuda_host_map(
                host.cast(),
                bytes,
                &mut device,
                error.as_mut_ptr().cast(),
                error.len(),
            );
            if code != 0 {
                return Err(GpuError::Cuda {
                    code,
                    message: error_message(&error),
                });
            }
            Ok(Self {
                device: device.cast(),
                host: host.cast(),
            })
        }
        #[cfg(not(feature = "cuda"))]
        {
            let _ = (host, bytes);
            Err(GpuError::Disabled)
        }
    }
}
impl Drop for MappedHostRegion {
    fn drop(&mut self) {
        #[cfg(feature = "cuda")]
        unsafe {
            ffi::xengine_cuda_host_unregister(self.host)
        }
    }
}
#[repr(C)]
#[derive(Clone, Copy, Debug)]
pub struct SpecRingView {
    pub base: *const u8,
    pub first: u64,
    pub slots: u64,
    pub slot_bytes: u64,
    pub payload_offset: u64,
}
pub struct GpuCorrelator {
    max_spectra: usize,
    channels: usize,
    inputs: usize,
    #[cfg(feature = "cuda")]
    context: std::ptr::NonNull<std::ffi::c_void>,
}

// CUDA streams and allocations are owned by the context and may be handed to
// one dedicated worker thread. They are never accessed concurrently.
unsafe impl Send for GpuCorrelator {}

impl GpuCorrelator {
    /// Exact node products for any input map, with per-block validity. The
    /// output is integer throughout CUDA, transfer, accumulation and storage.
    pub fn correlate_i64(&mut self, iq: &[i16], valid: &[u8], spectra: usize)
        -> Result<(Vec<i64>, Vec<u64>), GpuError> {
        validate_shapes(iq, valid, None, spectra, self.channels, self.inputs)?;
        if spectra > self.max_spectra || spectra > u32::MAX as usize {
            return Err(GpuError::Shape("integer batch exceeds capacity".into()));
        }
        #[cfg(feature = "cuda")]
        {
            let cells=self.channels*correlation_count(self.inputs);
            let mut sum=vec![0i64;cells*2];let mut count=vec![0u64;cells];let mut error=[0u8;512];
            let code=unsafe {ffi::xengine_cuda_correlate_i64(self.context.as_ptr(),iq.as_ptr(),valid.as_ptr(),spectra as u32,sum.as_mut_ptr(),count.as_mut_ptr(),error.as_mut_ptr().cast(),error.len())};
            if code!=0 {return Err(GpuError::Cuda{code,message:error_message(&error)});}
            Ok((sum,count))
        }
        #[cfg(not(feature = "cuda"))]
        {Err(GpuError::Disabled)}
    }
    pub fn new(max_spectra: usize, channels: usize, inputs: usize) -> Result<Self, GpuError> {
        if max_spectra == 0 || channels == 0 || !(2..=256).contains(&inputs) {
            return Err(GpuError::Shape(
                "persistent dimensions require spectra/channels > 0 and 2..=256 inputs".into(),
            ));
        }
        #[cfg(feature = "cuda")]
        {
            let mut error = [0u8; 512];
            let context = unsafe {
                ffi::xengine_cuda_create(
                    max_spectra as u32,
                    channels as u32,
                    inputs as u32,
                    error.as_mut_ptr().cast(),
                    error.len(),
                )
            };
            let context = std::ptr::NonNull::new(context).ok_or_else(|| GpuError::Cuda {
                code: -1,
                message: error_message(&error),
            })?;
            Ok(Self {
                max_spectra,
                channels,
                inputs,
                context,
            })
        }
        #[cfg(not(feature = "cuda"))]
        {
            let _ = (max_spectra, channels, inputs);
            Err(GpuError::Disabled)
        }
    }

    pub fn correlate(
        &mut self,
        iq: &[i16],
        input_valid: &[u8],
        phasors: Option<&[f32]>,
        spectra: usize,
    ) -> Result<(Vec<f64>, Vec<u64>), GpuError> {
        validate_shapes(
            iq,
            input_valid,
            phasors,
            spectra,
            self.channels,
            self.inputs,
        )?;
        if spectra > self.max_spectra {
            return Err(GpuError::Shape(format!(
                "batch has {spectra} spectra, persistent capacity is {}",
                self.max_spectra
            )));
        }
        let cells = self.channels * correlation_count(self.inputs);
        let mut vis = vec![0.0; cells * 2];
        let mut counts = vec![0; cells];
        #[cfg(feature = "cuda")]
        {
            let mut error = [0u8; 512];
            let code = unsafe {
                ffi::xengine_cuda_correlate_persistent(
                    self.context.as_ptr(),
                    iq.as_ptr(),
                    input_valid.as_ptr(),
                    phasors.map_or(std::ptr::null(), |x| x.as_ptr()),
                    spectra as u32,
                    0,
                    vis.as_mut_ptr(),
                    counts.as_mut_ptr(),
                    error.as_mut_ptr().cast(),
                    error.len(),
                )
            };
            if code != 0 {
                return Err(GpuError::Cuda {
                    code,
                    message: error_message(&error),
                });
            }
            Ok((vis, counts))
        }
        #[cfg(not(feature = "cuda"))]
        {
            let _ = (iq, input_valid, phasors, spectra, vis, counts);
            Err(GpuError::Disabled)
        }
    }

    /// # Safety
    /// All mapped views must cover `spectra` slots; producer must not overwrite
    /// them until this synchronous call returns. Complete valid frames only.
    pub unsafe fn correlate_spec_rings(
        &mut self,
        rings: &[SpecRingView; 16],
        spectra: usize,
    ) -> Result<(Vec<f64>, Vec<u64>), GpuError> {
        if self.inputs != 8 || self.channels != 4096 || spectra == 0 || spectra > self.max_spectra {
            return Err(GpuError::Shape("mapped ring dimensions".into()));
        }
        #[cfg(feature = "cuda")]
        {
            let mut sum = vec![0.; 4096 * 36 * 2];
            let mut count = vec![0; 4096 * 36];
            let mut error = [0u8; 512];
            let code = ffi::xengine_cuda_correlate_rings(
                self.context.as_ptr(),
                rings.as_ptr(),
                spectra as u32,
                sum.as_mut_ptr(),
                count.as_mut_ptr(),
                error.as_mut_ptr().cast(),
                error.len(),
            );
            if code != 0 {
                return Err(GpuError::Cuda {
                    code,
                    message: error_message(&error),
                });
            }
            Ok((sum, count))
        }
        #[cfg(not(feature = "cuda"))]
        {
            let _ = rings;
            Err(GpuError::Disabled)
        }
    }
    pub fn correlate_packed_board_major(
        &mut self,
        iq: &[u8],
        input_valid: &[u8],
        spectra: usize,
    ) -> Result<(Vec<f64>, Vec<u64>), GpuError> {
        let expected = spectra * self.channels * self.inputs * 2 * std::mem::size_of::<i16>();
        if iq.len() != expected || input_valid.len() != spectra * self.inputs {
            return Err(GpuError::Shape("packed board-major input shape".into()));
        }
        if !self.inputs.is_multiple_of(8) || spectra > self.max_spectra {
            return Err(GpuError::Shape("packed board-major dimensions".into()));
        }
        let cells = self.channels * correlation_count(self.inputs);
        let mut vis = vec![0.0; cells * 2];
        let mut counts = vec![0; cells];
        #[cfg(feature = "cuda")]
        {
            let mut error = [0u8; 512];
            let code = unsafe {
                ffi::xengine_cuda_correlate_persistent(
                    self.context.as_ptr(),
                    iq.as_ptr().cast(),
                    input_valid.as_ptr(),
                    std::ptr::null(),
                    spectra as u32,
                    1,
                    vis.as_mut_ptr(),
                    counts.as_mut_ptr(),
                    error.as_mut_ptr().cast(),
                    error.len(),
                )
            };
            if code != 0 {
                return Err(GpuError::Cuda {
                    code,
                    message: error_message(&error),
                });
            }
            Ok((vis, counts))
        }
        #[cfg(not(feature = "cuda"))]
        {
            let _ = (iq, input_valid, spectra, vis, counts);
            Err(GpuError::Disabled)
        }
    }
}

/// Exact persistent device allocation performed by one CUDA context.
pub fn estimated_device_bytes(max_spectra: usize, channels: usize, inputs: usize) -> Option<usize> {
    let correlations = inputs.checked_mul(inputs.checked_add(1)?)?.checked_div(2)?;
    let cells = channels.checked_mul(correlations)?;
    max_spectra
        .checked_mul(channels)?
        .checked_mul(inputs)?
        .checked_mul(2)?
        .checked_mul(std::mem::size_of::<i16>())?
        .checked_add(max_spectra.checked_mul(inputs)?)?
        .checked_add(
            channels
                .checked_mul(inputs)?
                .checked_mul(2)?
                .checked_mul(4)?,
        )?
        .checked_add(cells.checked_mul(2)?.checked_mul(8)?)?
        .checked_add(cells.checked_mul(8)?)
}

pub fn memory_info(device: i32) -> Result<(usize, usize), GpuError> {
    #[cfg(feature = "cuda")]
    {
        let mut free = 0usize;
        let mut total = 0usize;
        let mut error = [0u8; 512];
        let code = unsafe {
            ffi::xengine_cuda_memory_info(
                device,
                &mut free,
                &mut total,
                error.as_mut_ptr().cast(),
                error.len(),
            )
        };
        if code != 0 {
            return Err(GpuError::Cuda {
                code,
                message: error_message(&error),
            });
        }
        Ok((free, total))
    }
    #[cfg(not(feature = "cuda"))]
    {
        let _ = device;
        Err(GpuError::Disabled)
    }
}

#[cfg(feature = "cuda")]
impl Drop for GpuCorrelator {
    fn drop(&mut self) {
        unsafe { ffi::xengine_cuda_destroy(self.context.as_ptr()) };
    }
}

fn error_message(error: &[u8]) -> String {
    let end = error.iter().position(|&x| x == 0).unwrap_or(error.len());
    String::from_utf8_lossy(&error[..end]).into_owned()
}

fn validate_shapes(
    iq: &[i16],
    input_valid: &[u8],
    phasors: Option<&[f32]>,
    spectra: usize,
    channels: usize,
    inputs: usize,
) -> Result<(), GpuError> {
    let expected_iq = spectra * channels * inputs * 2;
    if iq.len() != expected_iq {
        return Err(GpuError::Shape(format!(
            "iq has {}, expected {expected_iq}",
            iq.len()
        )));
    }
    if input_valid.len() != spectra * inputs {
        return Err(GpuError::Shape("valid mask shape".into()));
    }
    if phasors.is_some_and(|p| p.len() != channels * inputs * 2) {
        return Err(GpuError::Shape("phasor shape".into()));
    }
    Ok(())
}

/// Initial CUDA implementation. `iq` is [T][channel][input][I,Q], valid is
/// [T][input], optional phasors are [channel][input][real,imag].
pub fn correlate(
    iq: &[i16],
    input_valid: &[u8],
    phasors: Option<&[f32]>,
    spectra: usize,
    channels: usize,
    inputs: usize,
) -> Result<(Vec<f64>, Vec<u64>), GpuError> {
    validate_shapes(iq, input_valid, phasors, spectra, channels, inputs)?;
    let cells = channels * correlation_count(inputs);
    let mut vis = vec![0.0; cells * 2];
    let mut counts = vec![0; cells];
    #[cfg(feature = "cuda")]
    {
        let mut error = [0u8; 512];
        let code = unsafe {
            ffi::xengine_cuda_correlate(
                iq.as_ptr(),
                input_valid.as_ptr(),
                phasors.map_or(std::ptr::null(), |x| x.as_ptr()),
                spectra as u32,
                channels as u32,
                inputs as u32,
                vis.as_mut_ptr(),
                counts.as_mut_ptr(),
                error.as_mut_ptr().cast::<std::ffi::c_char>(),
                error.len(),
            )
        };
        if code != 0 {
            return Err(GpuError::Cuda {
                code,
                message: error_message(&error),
            });
        }
        Ok((vis, counts))
    }
    #[cfg(not(feature = "cuda"))]
    {
        let _ = (
            iq,
            input_valid,
            phasors,
            spectra,
            channels,
            inputs,
            vis,
            counts,
        );
        Err(GpuError::Disabled)
    }
}

#[cfg(all(test, feature = "cuda"))]
mod tests {
    use super::*;

    #[test]
    fn node_i64_matches_independent_oracle_for_32_inputs_and_full_scale() {
        let (times,channels,inputs)=(17,256,32);
        let mut iq=vec![0i16;times*channels*inputs*2];
        for (i,value) in iq.iter_mut().enumerate() {*value=match i%7 {0=>i16::MIN,1=>i16::MAX,_=>(i as u16).wrapping_mul(53) as i16};}
        let valid:Vec<_>=(0..times*inputs).map(|i|u8::from(i%11!=0)).collect();
        let reference=xengine_core::node::correlate_exact(&iq,&valid,times,channels,inputs).unwrap();
        let mut gpu=GpuCorrelator::new(times,channels,inputs).unwrap();
        assert_eq!(gpu.correlate_i64(&iq,&valid,times).unwrap(),reference);
        // The reused allocation must not carry any sum/count into the next batch.
        let empty=vec![0u8;times*inputs];
        let (sum,count)=gpu.correlate_i64(&iq,&empty,times).unwrap();
        assert!(sum.iter().all(|&n|n==0));assert!(count.iter().all(|&n|n==0));
    }

    #[test]
    fn cuda_small_known_visibility() {
        // One channel, two inputs: x0=1+2i, x1=3+4i.
        let iq = [1i16, 2, 3, 4];
        let (vis, counts) = correlate(&iq, &[1, 1], None, 1, 1, 2).unwrap();
        assert_eq!(counts, [1, 1, 1]);
        assert_eq!(vis, [5.0, 0.0, 11.0, 2.0, 25.0, 0.0]);
    }

    #[test]
    fn persistent_context_resets_batches_and_honors_missing_inputs() {
        let mut gpu = GpuCorrelator::new(4, 1, 2).unwrap();
        // t0: (1+2i, 3+4i), t1: (2+0i, invalid)
        let iq = [1i16, 2, 3, 4, 2, 0, 99, 99];
        let (vis, counts) = gpu.correlate(&iq, &[1, 1, 1, 0], None, 2).unwrap();
        assert_eq!(counts, [2, 1, 1]);
        assert_eq!(vis, [9.0, 0.0, 11.0, 2.0, 25.0, 0.0]);

        let (vis, counts) = gpu.correlate(&[1, 0, 1, 0], &[1, 1], None, 1).unwrap();
        assert_eq!(counts, [1, 1, 1]);
        assert_eq!(vis, [1.0, 0.0, 1.0, 0.0, 1.0, 0.0]);
    }

    #[test]
    fn pinned_host_staging_is_writable() {
        let mut buffer = PinnedHostBuffer::<i16>::zeroed(4096).unwrap();
        buffer.as_mut_slice()[17] = -123;
        assert_eq!(buffer.as_mut_slice()[17], -123);
    }

    #[test]
    fn packed_board_major_matches_input_major() {
        let standard = [1i16, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
        let packed = standard
            .iter()
            .flat_map(|value| value.to_ne_bytes())
            .collect::<Vec<_>>();
        let valid = [1u8; 8];
        let mut gpu = GpuCorrelator::new(1, 1, 8).unwrap();
        let expected = gpu.correlate(&standard, &valid, None, 1).unwrap();
        let actual = gpu
            .correlate_packed_board_major(&packed, &valid, 1)
            .unwrap();
        assert_eq!(actual, expected);
    }

    #[test]
    fn packed_32_input_tiled_matches_input_major_with_missing_inputs() {
        let spectra = 17usize;
        let channels = 2usize;
        let inputs = 32usize;
        let mut standard = vec![0i16; spectra * channels * inputs * 2];
        let mut valid = vec![1u8; spectra * inputs];
        for time in 0..spectra {
            for channel in 0..channels {
                for input in 0..inputs {
                    let offset = ((time * channels + channel) * inputs + input) * 2;
                    standard[offset] = (time as i16 * 3 + channel as i16 - input as i16) % 23;
                    standard[offset + 1] = (input as i16 * 2 - time as i16) % 19;
                }
            }
            valid[time * inputs + (time % inputs)] = 0;
        }
        let mut packed = vec![0u8; standard.len() * std::mem::size_of::<i16>()];
        for time in 0..spectra {
            for channel in 0..channels {
                for input in 0..inputs {
                    let source = ((time * channels + channel) * inputs + input) * 2;
                    let destination =
                        (((time * (inputs / 8) + input / 8) * channels + channel) * 8 + input % 8)
                            * 2;
                    packed[destination * 2..destination * 2 + 2]
                        .copy_from_slice(&standard[source].to_ne_bytes());
                    packed[destination * 2 + 2..destination * 2 + 4]
                        .copy_from_slice(&standard[source + 1].to_ne_bytes());
                }
            }
        }
        let mut gpu = GpuCorrelator::new(spectra, channels, inputs).unwrap();
        let expected = gpu.correlate(&standard, &valid, None, spectra).unwrap();
        let actual = gpu
            .correlate_packed_board_major(&packed, &valid, spectra)
            .unwrap();
        assert_eq!(actual, expected);
    }
}
