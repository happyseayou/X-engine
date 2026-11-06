use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use std::path::PathBuf;
use tonic::{transport::Channel, Request};
use xengine_control::proto::{
    xengine_control_client::XengineControlClient, GetStatusRequest, InputMapping,
    StartObservationRequest, StopObservationRequest,
};

#[derive(Parser)]
#[command(about = "Stage 32 X-engine gRPC control client")]
struct Args {
    #[arg(long, default_value = "http://127.0.0.1:50051")]
    endpoint: String,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Start {
        #[arg(long)]
        observation_id: String,
        #[arg(long, default_value = "stage32-manual-v1")]
        config_version: String,
        #[arg(long)]
        epoch_sample0: Option<u64>,
        #[arg(long, default_value_t = 8192)]
        sample0_stride_raw: u32,
        #[arg(long, default_value_t = 78125)]
        integration_frames: u32,
        #[arg(long, default_value_t = 1)]
        frequency_average: u32,
        /// Physical input in BOARD:LANE form. Repeat in desired logical order.
        #[arg(long = "input", required = true)]
        inputs: Vec<String>,
    },
    /// Start from a validated observation YAML file.
    StartConfig {
        #[arg(long)]
        config: PathBuf,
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
            inputs,
        } => {
            if !(2..=256).contains(&inputs.len()) {
                bail!("--input must be repeated 2..=256 times");
            }
            let mut active_board_ids = Vec::new();
            let mut input_map = Vec::with_capacity(inputs.len());
            for (global_input, value) in inputs.iter().enumerate() {
                let (board, lane) = value
                    .split_once(':')
                    .with_context(|| format!("invalid --input {value:?}; expected BOARD:LANE"))?;
                let board_id: u32 = board
                    .parse()
                    .with_context(|| format!("invalid board in --input {value:?}"))?;
                let board_input: u32 = lane
                    .parse()
                    .with_context(|| format!("invalid lane in --input {value:?}"))?;
                if !active_board_ids.contains(&board_id) {
                    active_board_ids.push(board_id);
                }
                input_map.push(InputMapping {
                    global_input: global_input as u32,
                    board_id,
                    board_input,
                    antenna: format!("board-{board_id}-lane-{board_input}"),
                    polarization: String::new(),
                });
            }
            active_board_ids.sort_unstable();
            let reply = client
                .start_observation(Request::new(StartObservationRequest {
                    observation_id,
                    config_version,
                    epoch_sample0,
                    sample0_stride_raw,
                    integration_frames,
                    frequency_average,
                    active_board_ids,
                    input_map,
                    pfb_coefficient_id: "stage32-runtime".into(),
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
        Command::StartConfig { config } => {
            let observation: xengine_config::ObservationConfig =
                xengine_config::load_yaml(&config)?;
            let reply = client
                .start_observation(Request::new(StartObservationRequest {
                    observation_id: observation.observation_id,
                    config_version: observation.config_version,
                    epoch_sample0: observation.epoch_sample0,
                    sample0_stride_raw: observation.sample0_stride_raw,
                    integration_frames: observation.integration_frames,
                    frequency_average: u32::from(observation.frequency_average),
                    active_board_ids: observation
                        .active_board_ids
                        .into_iter()
                        .map(u32::from)
                        .collect(),
                    input_map: observation
                        .input_map
                        .into_iter()
                        .map(|item| InputMapping {
                            global_input: item.global_input,
                            board_id: u32::from(item.board_id),
                            board_input: u32::from(item.board_input),
                            antenna: item.antenna,
                            polarization: item.polarization,
                        })
                        .collect(),
                    pfb_coefficient_id: observation.pfb_coefficient_id,
                    delay_model_version: observation.delay_model_version,
                    phase_model_version: observation.phase_model_version,
                    phase_table_path: observation
                        .phase_table_path
                        .map_or_else(String::new, |path| path.to_string_lossy().into_owned()),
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
            println!(
                "state={:?} observation_id={} config_version={} accepted_packets={} \
                 completed_integrations={} logical_input_count={} owned_blocks={:?} \
                 channels_per_block={} stream_contract_json={} locked_epoch_sample0={:?} \
                 sync_generation={} last_error={}",
                reply.state(),
                reply.observation_id,
                reply.config_version,
                reply.accepted_packets,
                reply.completed_integrations,
                reply.logical_input_count,
                reply.owned_blocks,
                reply.channels_per_block,
                reply.stream_contract_json,
                reply.locked_epoch_sample0,
                reply.sync_generation,
                reply.last_error
            );
        }
    }
    Ok(())
}
