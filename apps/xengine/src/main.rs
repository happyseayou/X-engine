use anyhow::{bail, Context, Result};
use clap::Parser;
use std::{fs, path::PathBuf, sync::Arc};
use xengine_config::{load_yaml, ClusterConfig, NodeConfig};
use xengine_control::{telemetry::TelemetryHub, ControlService, LifecycleHooks, Metrics};
use xengine_mpi::MpiContext;
mod node_replay;
mod runtime;

#[derive(Parser)]
struct Args {
    /// Processor-local v3 observation contract (candidate, no hardware control).
    #[arg(long, requires_all=["node_packets","node_output"])]
    node_contract: Option<PathBuf>,
    /// Framed SPEC capture: little-endian u32 length, u16 source/dest ports, UDP data.
    #[arg(long, requires = "node_contract")]
    node_packets: Option<PathBuf>,
    #[arg(long, requires = "node_contract")]
    node_output: Option<PathBuf>,
    /// Use the independent CPU oracle for digital verification, never silently fall back.
    #[arg(long, requires = "node_contract")]
    node_cpu_reference: bool,
    /// Validate an actual Hub v3 prepare body offline; no sockets or CUDA are opened.
    #[arg(long)]
    validate_node_preparation: Option<PathBuf>,
    #[arg(long)]
    current_config: Option<PathBuf>,
    #[arg(long)]
    current_gpu_check: bool,
    /// Reconcile a timed-out Hub stop by its operation ID with the receiver offline.
    #[arg(long, requires="current_config", conflicts_with_all=["validate_config","dry_run","current_gpu_check"])]
    reconcile_offline_stop: Option<String>,
    #[arg(long)]
    current_review: Option<PathBuf>,
    /// Independently review a self-contained node candidate file.
    #[arg(long)]
    review_node: Option<PathBuf>,
    /// Inspect committed data from an unsealed/live node file without modifying it.
    #[arg(long)]
    review_node_committed: Option<PathBuf>,
    /// Check file coverage without a shared writer or runtime coordinator.
    #[arg(long, num_args=1..)]
    review_node_set: Vec<PathBuf>,
    #[arg(long)]
    config: Option<PathBuf>,
    #[arg(long)]
    cluster_config: Option<PathBuf>,
    #[arg(long)]
    validate_config: bool,
    #[arg(long)]
    dry_run: bool,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")))
        .init();
    let args = Args::parse();
    if let Some(path) = args.validate_node_preparation {
        return xengine_live::validate_node_preparation(&path);
    }
    if let Some(path) = args.node_contract {
        return node_replay::run(
            &path,
            args.node_packets.as_deref().unwrap(),
            args.node_output.as_deref().unwrap(),
            args.node_cpu_reference,
        );
    }
    if let Some(path) = args.review_node {
        println!(
            "{}",
            serde_json::to_string_pretty(&xengine_output::observation::review(&path)?)?
        );
        return Ok(());
    }
    if let Some(path) = args.review_node_committed {
        println!(
            "{}",
            serde_json::to_string_pretty(&xengine_output::observation::review_committed(&path)?)?
        );
        return Ok(());
    }
    if !args.review_node_set.is_empty() {
        println!(
            "{}",
            serde_json::to_string_pretty(&xengine_output::observation::review_set(
                &args.review_node_set
            )?)?
        );
        return Ok(());
    }
    if let Some(path) = args.current_review {
        return xengine_live::review(&path);
    }
    if args.current_gpu_check {
        return xengine_live::gpu_check();
    }
    if let Some(path) = args.current_config {
        if let Some(id) = args.reconcile_offline_stop {
            return xengine_live::reconcile_offline_stop(&path, &id);
        }
        return xengine_live::run(&path, args.validate_config || args.dry_run);
    }
    if args.validate_config || args.dry_run {
        if let Some(path) = args.cluster_config.as_ref() {
            let cluster: ClusterConfig = load_yaml(path)?;
            cluster.validate()?;
            for rank in &cluster.ranks {
                let node: NodeConfig = load_yaml(&rank.node_config)?;
                node.validate()?;
                if node.owned_blocks != rank.blocks {
                    bail!(
                        "rank {} block map differs from {}",
                        rank.rank,
                        rank.node_config.display()
                    )
                }
                if node
                    .owned_blocks
                    .iter()
                    .any(|&block| block >= cluster.stream.block_count)
                {
                    bail!(
                        "rank {} owns a block outside the stream contract",
                        rank.rank
                    )
                }
            }
            println!(
                "valid Stage 32 cluster: {} rank(s), {} frequency blocks, \
                 spec_sample_rate_hz={}, spectrum_rate_hz={:.1}, MPI interface {}, output {}",
                cluster.world_size,
                cluster.stream.block_count,
                cluster.stream.spec_sample_rate_hz,
                cluster.spectrum_rate_hz,
                cluster.mpi_interface,
                cluster.output_directory.display()
            );
            println!("Stage 32 HDF5 output disabled on every configured rank");
        } else if let Some(path) = args.config.as_ref() {
            let node: NodeConfig = load_yaml(path)?;
            node.validate()?;
            println!(
                "valid node configuration: {} owns {:?}",
                node.instance_id, node.owned_blocks
            );
        } else {
            bail!("--config or --cluster-config is required")
        }
        if args.dry_run {
            println!(
                "dry-run: no XDP attach, MPI initialization, HDF5 creation, or telemetry listener"
            );
        }
        return Ok(());
    }
    let cluster_path = args
        .cluster_config
        .context("distributed run requires --cluster-config")?;
    run_cluster(cluster_path)
}

#[tokio::main]
async fn run_cluster(cluster_path: PathBuf) -> Result<()> {
    let cluster: ClusterConfig = load_yaml(cluster_path)?;
    cluster.validate()?;
    let mpi = Arc::new(MpiContext::initialize()?);
    mpi.require_world(cluster.world_size as i32)?;
    let rank_cfg = cluster.rank(mpi.rank() as u32)?.clone();
    let node: NodeConfig = load_yaml(&rank_cfg.node_config)?;
    node.validate()?;
    let hostname = fs::read_to_string("/etc/hostname")?.trim().to_string();
    let hostname_matches = hostname == rank_cfg.hostname
        || hostname
            .strip_prefix(&rank_cfg.hostname)
            .is_some_and(|suffix| suffix.starts_with('.'));
    let local_valid = hostname_matches
        && node.instance_id == rank_cfg.hostname
        && node.owned_blocks == rank_cfg.blocks
        && node.output.directory == cluster.output_directory;
    if !mpi.all_ready(local_valid)? {
        mpi.abort(72)
    }
    if mpi.rank() == 0 {
        fs::create_dir_all(&cluster.output_directory)?;
    }
    mpi.barrier_io()?;
    let probe = cluster
        .output_directory
        .join(format!(".xengine-rank-{}-probe", mpi.rank()));
    let probe_ok = fs::write(&probe, b"parallel-output-probe").is_ok();
    if !mpi.all_ready(probe_ok)? {
        mpi.abort(73)
    }
    fs::remove_file(probe).ok();
    mpi.barrier_io()?;

    let metrics = Metrics::new()?;
    let telemetry = TelemetryHub::new(
        mpi.rank() as u32,
        hostname.clone(),
        node.owned_blocks.iter().map(|&x| x as u32).collect(),
        (node.owned_blocks.len() * usize::from(cluster.stream.channels_per_block)) as u32,
        0,
    );
    let local = Arc::new(runtime::EngineHooks::new(
        node.clone(),
        metrics.clone(),
        mpi.clone(),
        cluster.output_directory.clone(),
        telemetry.clone(),
        mpi.rank() as u32,
        hostname.clone(),
        cluster.stream.clone(),
        cluster.window_spectra,
        cluster.spectrum_rate_hz,
        cluster
            .ranks
            .iter()
            .map(|rank| (rank.rank, rank.blocks.clone()))
            .collect(),
    ));
    let metrics_addr = node
        .control
        .metrics_listen
        .parse()
        .context("metrics address")?;
    let telemetry_addr = node
        .control
        .telemetry_listen
        .parse()
        .context("telemetry address")?;
    let metrics_task = tokio::spawn(xengine_control::serve_metrics(metrics_addr, metrics));
    let telemetry_task = tokio::spawn(xengine_control::telemetry::serve(telemetry_addr, telemetry));
    if mpi.rank() == 0 {
        let grpc = node.control.grpc_listen.parse().context("gRPC address")?;
        let distributed = Arc::new(runtime::DistributedHooks::new(local.clone(), mpi.clone()));
        let control = ControlService::new(distributed);
        let grpc_task = tokio::spawn(xengine_control::serve_grpc(grpc, control));
        tokio::select! {_ = tokio::signal::ctrl_c()=>{},r=metrics_task=>return server_failed("metrics",r,mpi.as_ref()),r=telemetry_task=>return server_failed("telemetry",r,mpi.as_ref()),r=grpc_task=>return server_failed("control",r,mpi.as_ref())}
        mpi.broadcast_bytes(0, Some(&[3]))?;
        local.stop("", true).await?;
        mpi.barrier_control()?;
    } else {
        let remote_local = local.clone();
        let remote_mpi = mpi.clone();
        let handle = tokio::runtime::Handle::current();
        let mut remote = tokio::task::spawn_blocking(move || {
            runtime::remote_control_loop(remote_local, remote_mpi, handle)
        });
        tokio::select! {result=&mut remote=>result??,_=tokio::signal::ctrl_c()=>mpi.abort(130),r=metrics_task=>return server_failed("metrics",r,mpi.as_ref()),r=telemetry_task=>return server_failed("telemetry",r,mpi.as_ref())}
        mpi.barrier_control()?;
    }
    mpi.finalize()?;
    Ok(())
}

fn server_failed(
    name: &str,
    result: std::result::Result<Result<()>, tokio::task::JoinError>,
    mpi: &MpiContext,
) -> Result<()> {
    let error = match result {
        Ok(Ok(())) => format!("{name} server stopped unexpectedly"),
        Ok(Err(e)) => format!("{name} server failed: {e}"),
        Err(e) => format!("{name} task failed: {e}"),
    };
    tracing::error!(%error);
    mpi.abort(74)
}
