use crate::telemetry_proto::{
    telemetry_service_server::{TelemetryService, TelemetryServiceServer},
    Baseline, SelectionReply, SelectionRequest, SubscribeRequest, TelemetryConfigReply,
    TelemetryConfigRequest, TelemetryFrame,
};
use anyhow::Result;
use parking_lot::RwLock;
use std::{
    net::SocketAddr,
    pin::Pin,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    },
};
use tokio::sync::watch;
use tokio_stream::{wrappers::WatchStream, Stream, StreamExt};
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub struct TelemetryHub {
    sender: watch::Sender<TelemetryFrame>,
    selection: Arc<RwLock<Vec<(u16, u16)>>>,
    config: Arc<RwLock<TelemetryConfigReply>>,
    overwritten: Arc<AtomicU64>,
}
impl TelemetryHub {
    pub fn new(rank: u32, hostname: String, blocks: Vec<u32>, channels: u32, inputs: u32) -> Self {
        let (sender, _) = watch::channel(TelemetryFrame::default());
        Self {
            sender,
            selection: Arc::new(RwLock::new(Vec::new())),
            config: Arc::new(RwLock::new(TelemetryConfigReply {
                rank,
                hostname,
                blocks,
                channel_count: channels,
                input_count: inputs,
                refresh_hz: 10,
                window_spectra: 3000,
                selection_supported: true,
                ..Default::default()
            })),
            overwritten: Arc::new(AtomicU64::new(0)),
        }
    }
    /// Current receiver emits every pair on 100 ms data-time windows. Frame
    /// counts alternate, so no fixed spectrum count or ignored selection.
    pub fn configure_data_time(&self, window_ticks: u64, rate_hz: u32) {
        let mut c = self.config.write();
        c.window_spectra = 0;
        c.window_ticks = window_ticks;
        c.sample0_rate_hz = rate_hz;
        c.selection_supported = false;
    }
    pub fn publish(&self, mut frame: TelemetryFrame) {
        if self.sender.receiver_count() == 0 {
            self.overwritten.fetch_add(1, Ordering::Relaxed);
        }
        frame.overwritten_frames = self.overwritten.load(Ordering::Relaxed);
        self.sender.send_replace(frame);
    }
    pub fn selected_baselines(&self) -> Vec<(u16, u16)> {
        self.selection.read().clone()
    }
    pub fn overwritten(&self) -> u64 {
        self.overwritten.load(Ordering::Relaxed)
    }
    pub fn configure(&self, channels: u32, inputs: u32) {
        let mut config = self.config.write();
        config.channel_count = channels;
        config.input_count = inputs;
        self.selection.write().clear();
    }
}

#[tonic::async_trait]
impl TelemetryService for TelemetryHub {
    type SubscribeTelemetryStream =
        Pin<Box<dyn Stream<Item = std::result::Result<TelemetryFrame, Status>> + Send + 'static>>;
    async fn subscribe_telemetry(
        &self,
        _: Request<SubscribeRequest>,
    ) -> std::result::Result<Response<Self::SubscribeTelemetryStream>, Status> {
        let stream = WatchStream::new(self.sender.subscribe())
            .skip_while(|x| x.window_id == 0 && x.auto_power.is_empty())
            .map(Ok);
        Ok(Response::new(Box::pin(stream)))
    }
    async fn update_selection(
        &self,
        request: Request<SelectionRequest>,
    ) -> std::result::Result<Response<SelectionReply>, Status> {
        let value = request.into_inner();
        if !self.config.read().selection_supported || !value.input_ids.is_empty() {
            return Ok(Response::new(SelectionReply {
                accepted: false,
                error: "current telemetry emits every input/pair; selection is unsupported".into(),
            }));
        }
        if value.baselines.len() > 8 {
            return Ok(Response::new(SelectionReply {
                accepted: false,
                error: "at most 8 baselines".into(),
            }));
        }
        let mut out = Vec::with_capacity(value.baselines.len());
        for Baseline { input_i, input_j } in value.baselines {
            let input_count = self.config.read().input_count;
            if input_i >= input_count || input_j >= input_count {
                return Ok(Response::new(SelectionReply {
                    accepted: false,
                    error: "input outside configured range".into(),
                }));
            }
            out.push((input_i.min(input_j) as u16, input_i.max(input_j) as u16));
        }
        *self.selection.write() = out;
        Ok(Response::new(SelectionReply {
            accepted: true,
            error: String::new(),
        }))
    }
    async fn get_telemetry_config(
        &self,
        _: Request<TelemetryConfigRequest>,
    ) -> std::result::Result<Response<TelemetryConfigReply>, Status> {
        Ok(Response::new(self.config.read().clone()))
    }
}
pub async fn serve(address: SocketAddr, hub: TelemetryHub) -> Result<()> {
    tonic::transport::Server::builder()
        .add_service(TelemetryServiceServer::new(hub))
        .serve(address)
        .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn watch_stream_is_latest_only_and_selection_is_bounded() {
        let hub = TelemetryHub::new(0, "spark-1".into(), (0..8).collect(), 2048, 32);
        assert_eq!(hub.config.read().window_spectra, 3000);
        let mut stream = hub
            .subscribe_telemetry(Request::new(SubscribeRequest {
                client_id: "test".into(),
            }))
            .await
            .unwrap()
            .into_inner();
        hub.publish(TelemetryFrame {
            window_id: 1,
            auto_power: vec![1.],
            ..Default::default()
        });
        hub.publish(TelemetryFrame {
            window_id: 2,
            auto_power: vec![2.],
            ..Default::default()
        });
        assert_eq!(stream.next().await.unwrap().unwrap().window_id, 2);
        let too_many = SelectionRequest {
            input_ids: Vec::new(),
            baselines: (0..9)
                .map(|i| Baseline {
                    input_i: i,
                    input_j: i,
                })
                .collect(),
        };
        let reply = hub
            .update_selection(Request::new(too_many))
            .await
            .unwrap()
            .into_inner();
        assert!(!reply.accepted);
    }
}
