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
    use std::ffi::c_char;
    extern "C" {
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
    }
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
            let end = error.iter().position(|&x| x == 0).unwrap_or(error.len());
            let message = String::from_utf8_lossy(&error[..end]).into_owned();
            return Err(GpuError::Cuda { code, message });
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
    fn cuda_small_known_visibility() {
        // One channel, two inputs: x0=1+2i, x1=3+4i.
        let iq = [1i16, 2, 3, 4];
        let (vis, counts) = correlate(&iq, &[1, 1], None, 1, 1, 2).unwrap();
        assert_eq!(counts, [1, 1, 1]);
        assert_eq!(vis, [5.0, 0.0, 11.0, 2.0, 25.0, 0.0]);
    }
}
