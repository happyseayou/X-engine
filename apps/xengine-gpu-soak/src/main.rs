use anyhow::{bail, Result};
use clap::Parser;
use std::time::{Duration, Instant};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value_t = 60)]
    seconds: u64,
    #[arg(long, default_value_t = 36_000.0)]
    required_spectra_per_second: f64,
    #[arg(long, default_value_t = 256)]
    batch_spectra: usize,
    #[arg(long, default_value_t = 32)]
    inputs: usize,
    #[arg(long, default_value_t = 256)]
    channels: usize,
    #[arg(long)]
    packed_board_major: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let channels = args.channels;
    let inputs = args.inputs;
    if !(2..=256).contains(&inputs) {
        bail!("--inputs must be in the Stage 32 X-engine range 2..=256");
    }
    let estimated = xengine_gpu::estimated_device_bytes(args.batch_spectra, channels, inputs)
        .ok_or_else(|| anyhow::anyhow!("CUDA capacity estimate overflow"))?;
    let (free, total) = xengine_gpu::memory_info(0)?;
    if estimated > free {
        bail!(
            "CUDA capacity preflight requires {:.3} GiB, only {:.3} GiB is free",
            estimated as f64 / 2f64.powi(30),
            free as f64 / 2f64.powi(30)
        );
    }
    println!(
        "gpu_capacity inputs={} estimated_gib={:.3} free_gib={:.3} total_gib={:.3}",
        inputs,
        estimated as f64 / 2f64.powi(30),
        free as f64 / 2f64.powi(30),
        total as f64 / 2f64.powi(30)
    );
    let mut iq =
        xengine_gpu::PinnedHostBuffer::<i16>::zeroed(args.batch_spectra * channels * inputs * 2)?;
    for (index, value) in iq.as_mut_slice().iter_mut().enumerate() {
        // Keep every deterministic accumulation inside float's exact integer
        // range so this is a strict algorithm/layout comparison, not a
        // floating-point cancellation tolerance test.
        *value = ((index * 17) % 127) as i16 - 63;
    }
    let packed = if args.packed_board_major {
        if !inputs.is_multiple_of(8) {
            bail!("packed board-major validation requires a multiple of eight inputs");
        }
        Some(pack_board_major(
            iq.as_mut_slice(),
            args.batch_spectra,
            channels,
            inputs,
        ))
    } else {
        None
    };
    let mut valid = xengine_gpu::PinnedHostBuffer::<u8>::zeroed(args.batch_spectra * inputs)?;
    valid.as_mut_slice().fill(1);
    let mut gpu = xengine_gpu::GpuCorrelator::new(args.batch_spectra, channels, inputs)?;
    let deadline = Duration::from_secs(args.seconds);
    let start = Instant::now();
    let mut spectra = 0u64;
    let mut checksum = 0.0;
    let mut verified = false;
    while start.elapsed() < deadline {
        let (vis, count) = if let Some(packed) = packed.as_deref() {
            gpu.correlate_packed_board_major(packed, valid.as_mut_slice(), args.batch_spectra)?
        } else {
            gpu.correlate(
                iq.as_mut_slice(),
                valid.as_mut_slice(),
                None,
                args.batch_spectra,
            )?
        };
        if vis.iter().any(|value| !value.is_finite()) {
            bail!("GPU output contains NaN or infinity");
        }
        if !verified {
            let (reference_vis, reference_count) = reference_correlate(
                iq.as_mut_slice(),
                valid.as_mut_slice(),
                args.batch_spectra,
                channels,
                inputs,
            );
            if count != reference_count {
                bail!("first Stage 32 batch CPU/GPU valid counts differ");
            }
            for (cell, (&gpu_value, &cpu_value)) in vis.iter().zip(&reference_vis).enumerate() {
                let tolerance = 1e-5 * cpu_value.abs().max(1.0);
                if (gpu_value - cpu_value).abs() > tolerance {
                    bail!(
                        "first Stage 32 batch CPU/GPU visibility differs at scalar {cell}: \
                         gpu={gpu_value}, cpu={cpu_value}"
                    );
                }
            }
            verified = true;
            println!(
                "gpu_verify inputs={} baselines={} channels={} spectra={} valid_count=match",
                inputs,
                xengine_gpu::correlation_count(inputs),
                channels,
                args.batch_spectra
            );
        }
        checksum += vis[0] + count[0] as f64;
        spectra += args.batch_spectra as u64;
    }
    let rate = spectra as f64 / start.elapsed().as_secs_f64();
    println!("gpu_soak spectra_per_second={rate:.1} checksum={checksum:.3}");
    if rate < args.required_spectra_per_second {
        bail!(
            "GPU throughput {rate:.1} spectra/s is below required {:.1}",
            args.required_spectra_per_second
        );
    }
    Ok(())
}

fn pack_board_major(iq: &[i16], spectra: usize, channels: usize, inputs: usize) -> Vec<u8> {
    let mut packed = vec![0u8; std::mem::size_of_val(iq)];
    for time in 0..spectra {
        for channel in 0..channels {
            for input in 0..inputs {
                let source = ((time * channels + channel) * inputs + input) * 2;
                let destination =
                    (((time * (inputs / 8) + input / 8) * channels + channel) * 8 + input % 8) * 2;
                packed[destination * 2..destination * 2 + 2]
                    .copy_from_slice(&iq[source].to_ne_bytes());
                packed[destination * 2 + 2..destination * 2 + 4]
                    .copy_from_slice(&iq[source + 1].to_ne_bytes());
            }
        }
    }
    packed
}

fn reference_correlate(
    iq: &[i16],
    input_valid: &[u8],
    spectra: usize,
    channels: usize,
    inputs: usize,
) -> (Vec<f64>, Vec<u64>) {
    let baselines = xengine_gpu::correlation_count(inputs);
    let mut visibility = vec![0.0; channels * baselines * 2];
    let mut valid_count = vec![0; channels * baselines];
    for channel in 0..channels {
        let mut baseline = 0;
        for first in 0..inputs {
            for second in first..inputs {
                let cell = channel * baselines + baseline;
                for spectrum in 0..spectra {
                    if input_valid[spectrum * inputs + first] == 0
                        || input_valid[spectrum * inputs + second] == 0
                    {
                        continue;
                    }
                    let first_offset = ((spectrum * channels + channel) * inputs + first) * 2;
                    let second_offset = ((spectrum * channels + channel) * inputs + second) * 2;
                    let first_i = f64::from(iq[first_offset]);
                    let first_q = f64::from(iq[first_offset + 1]);
                    let second_i = f64::from(iq[second_offset]);
                    let second_q = f64::from(iq[second_offset + 1]);
                    visibility[cell * 2] += first_i * second_i + first_q * second_q;
                    visibility[cell * 2 + 1] += first_q * second_i - first_i * second_q;
                    valid_count[cell] += 1;
                }
                baseline += 1;
            }
        }
    }
    (visibility, valid_count)
}
