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
    #[arg(long)]
    packed_board_major: bool,
}

fn main() -> Result<()> {
    let args = Args::parse();
    let channels = 256usize;
    let inputs = 32usize;
    let mut iq = vec![0i16; args.batch_spectra * channels * inputs * 2];
    for (index, value) in iq.iter_mut().enumerate() {
        *value = (index as i16).wrapping_mul(17);
    }
    let valid = vec![1u8; args.batch_spectra * inputs];
    let packed = iq
        .iter()
        .flat_map(|value| value.to_ne_bytes())
        .collect::<Vec<_>>();
    let mut gpu = xengine_gpu::GpuCorrelator::new(args.batch_spectra, channels, inputs)?;
    let deadline = Duration::from_secs(args.seconds);
    let start = Instant::now();
    let mut spectra = 0u64;
    let mut checksum = 0.0;
    while start.elapsed() < deadline {
        let (vis, count) = if args.packed_board_major {
            gpu.correlate_packed_board_major(&packed, &valid, args.batch_spectra)?
        } else {
            gpu.correlate(&iq, &valid, None, args.batch_spectra)?
        };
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
