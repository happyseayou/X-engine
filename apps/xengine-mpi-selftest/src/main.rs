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
    #[arg(long, default_value_t = 16)]
    total_blocks: usize,
}
fn main() -> Result<()> {
    let args = Args::parse();
    eprintln!("mpi-selftest: initializing MPI");
    let mpi = Arc::new(MpiContext::initialize()?);
    eprintln!(
        "mpi-selftest: MPI initialized rank={}/{}",
        mpi.rank(),
        mpi.size()
    );
    let rank = mpi.rank() as usize;
    let world = mpi.size() as usize;
    if args.total_blocks < world {
        bail!("total_blocks must be at least the MPI world size")
    }
    let pairs = baseline_pairs(2);
    let observation_id = if args.partial {
        "mpi-selftest-partial"
    } else {
        "mpi-selftest"
    };
    let ntime = if args.partial { 3 } else { 2 };
    let rank_map: Vec<_> = (0..world)
        .map(|r| {
            let begin = args.total_blocks * r / world;
            let end = args.total_blocks * (r + 1) / world;
            (r, (begin..end).collect::<Vec<_>>())
        })
        .collect();
    let metadata = serde_json::json!({"test":"dynamic rank hyperslab","rank_map":rank_map.clone()});
    let mut w = ParallelWindowWriter::create(
        mpi.clone(),
        ParallelWindowSpec {
            root: &args.output,
            observation_id,
            window_id: 0,
            ntime,
            total_blocks: args.total_blocks,
            nchan: args.channels,
            baseline_pairs: &pairs,
            metadata: &metadata,
        },
    )?;
    eprintln!("mpi-selftest: writer opened rank={rank}");
    for time in 0..2 {
        let begin = args.total_blocks * rank / world;
        let end = args.total_blocks * (rank + 1) / world;
        let blocks: Vec<u16> = (begin..end)
            .map(u16::try_from)
            .collect::<std::result::Result<_, _>>()?;
        let cells = blocks.len() * args.channels * pairs.len();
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
            total_blocks: args.total_blocks,
            sample0_start: time * 8192,
            sample0_end: (time + 1) * 8192,
            sample0_stride_raw: 8192,
            integration_frames: 1,
            frequency_average: 1,
            input_count: 2,
            input_map_json: "[]".into(),
            rank_block_map_json: serde_json::to_string(&rank_map)?,
            stream_contract_json: "{}".into(),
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
        eprintln!("mpi-selftest: wrote slot {time} rank={rank}");
    }
    eprintln!("mpi-selftest: closing writer rank={rank}");
    let manifest = w.close()?;
    eprintln!("mpi-selftest: writer closed rank={rank}");
    if mpi.rank() == 0 {
        let m = manifest.ok_or_else(|| anyhow::anyhow!("rank 0 manifest missing"))?;
        if m.rank_hyperslab_sha256.len() != world {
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
