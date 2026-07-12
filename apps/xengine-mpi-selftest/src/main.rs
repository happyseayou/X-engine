use anyhow::{bail, Result};
use clap::Parser;
use std::{path::PathBuf, sync::Arc};
use xengine_core::{correlator::baseline_pairs, VisibilityChunk};
use xengine_mpi::{MpiContext, ParallelWindowSpec, ParallelWindowWriter};

#[derive(Parser)]
struct Args {
    #[arg(long, default_value = "/home/xieyangfan/xengine-data/selftest")]
    output: PathBuf,
    #[arg(long, default_value_t = 4)]
    channels: usize,
    #[arg(long)]
    partial: bool,
}
fn main() -> Result<()> {
    let args = Args::parse();
    let mpi = Arc::new(MpiContext::initialize()?);
    mpi.require_world(2)?;
    let rank = mpi.rank() as u16;
    let pairs = baseline_pairs(2);
    let observation_id = if args.partial {
        "mpi-selftest-partial"
    } else {
        "mpi-selftest"
    };
    let ntime = if args.partial { 3 } else { 2 };
    let metadata = serde_json::json!({"test":"two rank hyperslab","rank_map":[[0,0,7],[1,8,15]]});
    let mut w = ParallelWindowWriter::create(
        mpi.clone(),
        ParallelWindowSpec {
            root: &args.output,
            observation_id,
            window_id: 0,
            ntime,
            nchan: args.channels,
            baseline_pairs: &pairs,
            metadata: &metadata,
        },
    )?;
    for time in 0..2 {
        let blocks: Vec<u16> = if rank == 0 {
            (0..8).collect()
        } else {
            (8..16).collect()
        };
        let cells = 8 * args.channels * pairs.len();
        let mut vis = vec![0.; cells * 2];
        for x in vis.chunks_exact_mut(2) {
            x[0] = 1000.0 * rank as f64 + time as f64;
        }
        let chunk = VisibilityChunk {
            observation_id: observation_id.into(),
            config_version: "stage2".into(),
            instance_id: format!("rank-{rank}"),
            integration_id: time,
            blocks,
            sample0_start: time * 8192,
            sample0_end: (time + 1) * 8192,
            sample0_stride_raw: 8192,
            integration_frames: 1,
            frequency_average: 1,
            input_count: 2,
            input_map_json: "[]".into(),
            channel_count_per_block: args.channels,
            baseline_pairs: pairs.clone(),
            visibility_sum: vis,
            valid_count: vec![1; cells],
            flags: vec![0; cells],
            quality: Default::default(),
            pfb_coefficient_id: "test".into(),
            delay_model_version: "test".into(),
            phase_model_version: "test".into(),
        };
        w.write(time, &chunk)?;
    }
    let manifest = w.close()?;
    if mpi.rank() == 0 {
        let m = manifest.ok_or_else(|| anyhow::anyhow!("rank 0 manifest missing"))?;
        if m.rank_hyperslab_sha256.len() != 2 {
            bail!("hash gather incomplete")
        };
        if m.partial != args.partial {
            bail!("partial manifest flag mismatch")
        }
        println!("MPI/Parallel-HDF5 self-test wrote {}", m.hdf5_path);
    }
    mpi.finalize()?;
    Ok(())
}
