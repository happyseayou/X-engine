use anyhow::Result;
use async_trait::async_trait;
use axum::{extract::State, http::StatusCode, response::IntoResponse, routing::get, Router};
use prometheus::{Encoder, IntCounter, IntGauge, Registry, TextEncoder};
use std::{net::SocketAddr, sync::Arc};
use tokio::sync::RwLock;
use tonic::{Request, Response, Status};

pub mod proto {
    tonic::include_proto!("xengine.control.v1");
}
pub mod telemetry_proto {
    tonic::include_proto!("xengine.telemetry.v1");
}
pub mod telemetry;
use proto::xengine_control_server::{XengineControl, XengineControlServer};
use proto::{
    EngineState, GetStatusRequest, OperationReply, StartObservationRequest, StatusReply,
    StopObservationRequest,
};

#[derive(Debug, Clone)]
pub struct Snapshot {
    pub state: EngineState,
    pub observation_id: String,
    pub config_version: String,
    pub accepted_packets: u64,
    pub completed_integrations: u64,
    pub last_error: String,
}
impl Default for Snapshot {
    fn default() -> Self {
        Self {
            state: EngineState::Idle,
            observation_id: String::new(),
            config_version: String::new(),
            accepted_packets: 0,
            completed_integrations: 0,
            last_error: String::new(),
        }
    }
}

#[async_trait]
pub trait LifecycleHooks: Send + Sync + 'static {
    async fn start(&self, request: &StartObservationRequest) -> Result<()>;
    async fn stop(&self, observation_id: &str, drain: bool) -> Result<()>;
}

pub struct NoopHooks;
#[async_trait]
impl LifecycleHooks for NoopHooks {
    async fn start(&self, _: &StartObservationRequest) -> Result<()> {
        Ok(())
    }
    async fn stop(&self, _: &str, _: bool) -> Result<()> {
        Ok(())
    }
}

#[derive(Clone)]
pub struct ControlService {
    state: Arc<RwLock<Snapshot>>,
    hooks: Arc<dyn LifecycleHooks>,
}
impl ControlService {
    pub fn new(hooks: Arc<dyn LifecycleHooks>) -> Self {
        Self {
            state: Arc::new(RwLock::new(Snapshot::default())),
            hooks,
        }
    }
    pub fn state(&self) -> Arc<RwLock<Snapshot>> {
        self.state.clone()
    }
}

#[tonic::async_trait]
impl XengineControl for ControlService {
    async fn start_observation(
        &self,
        request: Request<StartObservationRequest>,
    ) -> Result<Response<OperationReply>, Status> {
        let request = request.into_inner();
        validate_start(&request).map_err(Status::invalid_argument)?;
        {
            let mut state = self.state.write().await;
            if state.state != EngineState::Idle {
                return Ok(Response::new(reply(
                    false,
                    state.state,
                    "engine is not idle",
                )));
            }
            state.state = EngineState::Starting;
        }
        if let Err(error) = self.hooks.start(&request).await {
            let mut state = self.state.write().await;
            state.state = EngineState::Faulted;
            state.last_error = error.to_string();
            return Ok(Response::new(reply(
                false,
                EngineState::Faulted,
                &error.to_string(),
            )));
        }
        let mut state = self.state.write().await;
        state.state = EngineState::Running;
        state.observation_id = request.observation_id;
        state.config_version = request.config_version;
        state.last_error.clear();
        Ok(Response::new(reply(true, state.state, "")))
    }
    async fn stop_observation(
        &self,
        request: Request<StopObservationRequest>,
    ) -> Result<Response<OperationReply>, Status> {
        let request = request.into_inner();
        {
            let mut state = self.state.write().await;
            if state.state != EngineState::Running || state.observation_id != request.observation_id
            {
                return Ok(Response::new(reply(
                    false,
                    state.state,
                    "observation is not running",
                )));
            }
            state.state = EngineState::Draining;
        }
        if let Err(error) = self
            .hooks
            .stop(&request.observation_id, request.drain)
            .await
        {
            let mut state = self.state.write().await;
            state.state = EngineState::Faulted;
            state.last_error = error.to_string();
            return Ok(Response::new(reply(false, state.state, &error.to_string())));
        }
        let mut state = self.state.write().await;
        *state = Snapshot::default();
        Ok(Response::new(reply(true, EngineState::Idle, "")))
    }
    async fn get_status(
        &self,
        _: Request<GetStatusRequest>,
    ) -> Result<Response<StatusReply>, Status> {
        let state = self.state.read().await;
        Ok(Response::new(StatusReply {
            state: state.state as i32,
            observation_id: state.observation_id.clone(),
            config_version: state.config_version.clone(),
            accepted_packets: state.accepted_packets,
            completed_integrations: state.completed_integrations,
            last_error: state.last_error.clone(),
        }))
    }
}

fn validate_start(x: &StartObservationRequest) -> std::result::Result<(), String> {
    if x.observation_id.trim().is_empty() || x.config_version.trim().is_empty() {
        return Err("observation_id and config_version are required".into());
    }
    if x.sample0_stride_raw == 0
        || x.integration_frames == 0
        || x.frequency_average == 0
        || 256 % x.frequency_average != 0
    {
        return Err("invalid stride/integration/frequency average".into());
    }
    if x.active_board_ids.is_empty() || x.input_map.len() != x.active_board_ids.len() * 8 {
        return Err("active board/input map mismatch".into());
    }
    Ok(())
}
fn reply(accepted: bool, state: EngineState, error: &str) -> OperationReply {
    OperationReply {
        accepted,
        state: state as i32,
        error: error.into(),
    }
}

pub async fn serve_grpc(address: SocketAddr, service: ControlService) -> Result<()> {
    tonic::transport::Server::builder()
        .add_service(XengineControlServer::new(service))
        .serve(address)
        .await?;
    Ok(())
}

#[derive(Clone)]
pub struct Metrics {
    pub registry: Registry,
    pub accepted_packets: IntCounter,
    pub invalid_packets: IntCounter,
    pub duplicate_packets: IntCounter,
    pub late_packets: IntCounter,
    pub assembly_queue_depth: IntGauge,
    pub assembly_queue_high_water: IntGauge,
    pub packet_mmap_drops: IntGauge,
    pub packet_mmap_freeze_queue: IntGauge,
    pub sequence_gaps: IntCounter,
    pub processing_lag_spectra: IntGauge,
    pub gpu_batches: IntCounter,
    pub gpu_errors: IntCounter,
    pub gpu_batch_latency_us: IntGauge,
    pub completed_integrations: IntCounter,
    pub writer_bytes: IntCounter,
    pub writer_errors: IntCounter,
    pub engine_state: IntGauge,
    pub telemetry_overwritten: IntCounter,
    pub mpi_collective_latency_us: IntGauge,
    pub mpi_collective_mode: IntGauge,
    pub hdf5_window_slot: IntGauge,
    pub hdf5_throughput_mib_s_x1000: IntGauge,
}
impl Metrics {
    pub fn new() -> Result<Self> {
        let registry = Registry::new();
        macro_rules! metric {
            ($kind:ident,$name:literal,$help:literal) => {{
                let x = $kind::new($name, $help)?;
                registry.register(Box::new(x.clone()))?;
                x
            }};
        }
        Ok(Self {
            accepted_packets: metric!(
                IntCounter,
                "xengine_packets_accepted_total",
                "Accepted strict T510 Stage 27j SPEC packets"
            ),
            invalid_packets: metric!(
                IntCounter,
                "xengine_packets_invalid_total",
                "Invalid packets"
            ),
            duplicate_packets: metric!(
                IntCounter,
                "xengine_packets_duplicate_total",
                "Duplicate packets"
            ),
            late_packets: metric!(IntCounter, "xengine_packets_late_total", "Late packets"),
            assembly_queue_depth: metric!(
                IntGauge,
                "xengine_assembly_queue_depth",
                "Assembler queue depth"
            ),
            assembly_queue_high_water: metric!(
                IntGauge,
                "xengine_assembly_queue_high_water",
                "Assembler-to-GPU queue high-water mark"
            ),
            packet_mmap_drops: metric!(
                IntGauge,
                "xengine_packet_mmap_drops",
                "Latest PACKET_MMAP kernel drop delta"
            ),
            packet_mmap_freeze_queue: metric!(
                IntGauge,
                "xengine_packet_mmap_freeze_queue",
                "Latest PACKET_MMAP freeze queue delta"
            ),
            sequence_gaps: metric!(
                IntCounter,
                "xengine_sequence_gaps_total",
                "T510 per-board/block sequence or sample0 gaps"
            ),
            processing_lag_spectra: metric!(
                IntGauge,
                "xengine_processing_lag_spectra",
                "Received minus GPU-completed spectrum index"
            ),
            gpu_batches: metric!(IntCounter, "xengine_gpu_batches_total", "GPU batches"),
            gpu_errors: metric!(IntCounter, "xengine_gpu_errors_total", "GPU errors"),
            gpu_batch_latency_us: metric!(
                IntGauge,
                "xengine_gpu_batch_latency_us",
                "Latest host staging plus CUDA batch latency"
            ),
            completed_integrations: metric!(
                IntCounter,
                "xengine_integrations_completed_total",
                "Completed integrations"
            ),
            writer_bytes: metric!(
                IntCounter,
                "xengine_writer_bytes_total",
                "HDF5 bytes committed"
            ),
            writer_errors: metric!(IntCounter, "xengine_writer_errors_total", "Writer errors"),
            engine_state: metric!(IntGauge, "xengine_state", "Engine state enum"),
            telemetry_overwritten: metric!(
                IntCounter,
                "xengine_telemetry_overwritten_total",
                "Latest-only telemetry frames overwritten"
            ),
            mpi_collective_latency_us: metric!(
                IntGauge,
                "xengine_mpi_collective_latency_us",
                "Latest MPI/HDF5 collective latency"
            ),
            mpi_collective_mode: metric!(
                IntGauge,
                "xengine_mpi_collective_mode",
                "HDF5 actual collective mode"
            ),
            hdf5_window_slot: metric!(
                IntGauge,
                "xengine_hdf5_window_slot",
                "Current slot in the 60 second window"
            ),
            hdf5_throughput_mib_s_x1000: metric!(
                IntGauge,
                "xengine_hdf5_throughput_mib_s_x1000",
                "Latest HDF5 payload throughput in MiB/s multiplied by 1000"
            ),
            registry,
        })
    }
}

pub async fn serve_metrics(address: SocketAddr, metrics: Metrics) -> Result<()> {
    async fn render(State(metrics): State<Metrics>) -> impl IntoResponse {
        let encoder = TextEncoder::new();
        let mut body = Vec::new();
        match encoder.encode(&metrics.registry.gather(), &mut body) {
            Ok(()) => (StatusCode::OK, String::from_utf8_lossy(&body).into_owned()),
            Err(e) => (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        }
    }
    let app = Router::new()
        .route("/metrics", get(render))
        .with_state(metrics);
    let listener = tokio::net::TcpListener::bind(address).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn state_machine_rejects_duplicate_start() {
        let service = ControlService::new(Arc::new(NoopHooks));
        let request = StartObservationRequest {
            observation_id: "obs".into(),
            config_version: "v1".into(),
            epoch_sample0: 0,
            sample0_stride_raw: 8192,
            integration_frames: 30000,
            frequency_average: 1,
            active_board_ids: vec![0],
            input_map: (0..8)
                .map(|i| proto::InputMapping {
                    global_input: i,
                    board_id: 0,
                    board_input: i,
                    antenna: "a".into(),
                    polarization: "x".into(),
                })
                .collect(),
            pfb_coefficient_id: "p".into(),
            delay_model_version: "d".into(),
            phase_model_version: "p".into(),
            phase_table_path: String::new(),
        };
        assert!(
            service
                .start_observation(Request::new(request.clone()))
                .await
                .unwrap()
                .into_inner()
                .accepted
        );
        assert!(
            !service
                .start_observation(Request::new(request))
                .await
                .unwrap()
                .into_inner()
                .accepted
        );
    }
}
