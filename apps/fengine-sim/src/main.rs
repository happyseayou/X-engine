use anyhow::Result;
use clap::Parser;
use fengine_sim::{run, validate_generated_packet, Generator};
use std::path::PathBuf;
use xengine_config::{load_yaml, SimulatorConfig};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    config: PathBuf,
    #[arg(long)]
    validate_config: bool,
    #[arg(long)]
    dry_run: bool,
}

fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    let args = Args::parse();
    let config: SimulatorConfig = load_yaml(&args.config)?;
    config.validate()?;
    if args.validate_config {
        println!(
            "valid simulator configuration: {} blocks, {} boards",
            config.blocks.len(),
            config.board_ids.len()
        );
        return Ok(());
    }
    if args.dry_run {
        let mut generator = Generator::new(config.clone())?;
        validate_generated_packet(config)?;
        println!(
            "dry-run valid: {:.3} Gbps wire, {:.3} Gbps T510 UDP payload, {} packets/s",
            generator.target_bits_per_second() / 1e9,
            generator.udp_payload_bits_per_second() / 1e9,
            generator.packets_per_second()
        );
        let _ = generator.next_wire_packet()?;
        return Ok(());
    }
    run(config)
}
