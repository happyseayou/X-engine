use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use tonic::{transport::Channel, Request};
use xengine_control::proto::{
    xengine_control_client::XengineControlClient, GetStatusRequest, InputMapping,
    StartObservationRequest, StopObservationRequest,
};

#[derive(Parser)]
#[command(about = "Stage 2 X-engine gRPC control client")]
struct Args {
    #[arg(long, default_value = "http://192.168.99.120:50051")]
    endpoint: String,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Start {
        #[arg(long)]
        observation_id: String,
        #[arg(long, default_value = "stage2-manual-v1")]
        config_version: String,
        #[arg(long, default_value_t = 0)]
        epoch_sample0: u64,
        #[arg(long, default_value_t = 8192)]
        sample0_stride_raw: u32,
        #[arg(long, default_value_t = 30000)]
        integration_frames: u32,
        #[arg(long, default_value_t = 1)]
        frequency_average: u32,
    },
    Stop {
        #[arg(long)]
        observation_id: String,
        #[arg(long, default_value_t = true)]
        drain: bool,
    },
    Status,
}

#[tokio::main]
async fn main() -> Result<()> {
    let args = Args::parse();
    let channel = Channel::from_shared(args.endpoint.clone())
        .context("invalid endpoint")?
        .connect()
        .await
        .with_context(|| format!("connect to {}", args.endpoint))?;
    let mut client = XengineControlClient::new(channel);
    match args.command {
        Command::Start {
            observation_id,
            config_version,
            epoch_sample0,
            sample0_stride_raw,
            integration_frames,
            frequency_average,
        } => {
            let input_map = (0..32)
                .map(|global_input| InputMapping {
                    global_input,
                    board_id: global_input / 8,
                    board_input: global_input % 8,
                    antenna: format!("ant-{global_input}"),
                    polarization: if global_input % 2 == 0 { "X" } else { "Y" }.into(),
                })
                .collect();
            let reply = client
                .start_observation(Request::new(StartObservationRequest {
                    observation_id,
                    config_version,
                    epoch_sample0,
                    sample0_stride_raw,
                    integration_frames,
                    frequency_average,
                    active_board_ids: (0..4).collect(),
                    input_map,
                    pfb_coefficient_id: "stage1-temporary".into(),
                    delay_model_version: "identity".into(),
                    phase_model_version: "identity".into(),
                    phase_table_path: String::new(),
                }))
                .await?
                .into_inner();
            println!(
                "accepted={} state={:?} error={}",
                reply.accepted,
                reply.state(),
                reply.error
            );
        }
        Command::Stop {
            observation_id,
            drain,
        } => {
            let reply = client
                .stop_observation(Request::new(StopObservationRequest {
                    observation_id,
                    drain,
                }))
                .await?
                .into_inner();
            println!(
                "accepted={} state={:?} error={}",
                reply.accepted,
                reply.state(),
                reply.error
            );
        }
        Command::Status => {
            let reply = client
                .get_status(Request::new(GetStatusRequest {}))
                .await?
                .into_inner();
            println!("state={:?} observation_id={} config_version={} accepted_packets={} completed_integrations={} last_error={}", reply.state(), reply.observation_id, reply.config_version, reply.accepted_packets, reply.completed_integrations, reply.last_error);
        }
    }
    Ok(())
}
