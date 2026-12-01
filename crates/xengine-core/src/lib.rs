pub mod assembler;
pub mod correlator;
pub mod current;
pub mod node;
pub mod pipeline;

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct QualityCounters {
    pub accepted_packets: u64,
    pub invalid_packets: u64,
    pub duplicate_packets: u64,
    pub late_packets: u64,
    pub timed_out_spectra: u64,
    pub complete_spectra: u64,
    pub ring_overruns: u64,
}

#[derive(Debug, Clone)]
pub struct VisibilityChunk {
    pub observation_id: String,
    pub config_version: String,
    pub instance_id: String,
    pub integration_id: u64,
    pub blocks: Vec<u16>,
    pub total_blocks: usize,
    pub sample0_start: u64,
    pub sample0_end: u64,
    pub sample0_stride_raw: u32,
    pub integration_frames: u32,
    pub frequency_average: u16,
    pub input_count: usize,
    pub input_map_json: String,
    pub rank_block_map_json: String,
    pub stream_contract_json: String,
    pub channel_count_per_block: usize,
    pub baseline_pairs: Vec<(u16, u16)>,
    /// Shape: [block][channel][baseline][real,imag].
    pub visibility_sum: Vec<f64>,
    /// Shape: [block][channel][baseline].
    pub valid_count: Vec<u64>,
    /// Shape: [block][channel][baseline], 1 means no valid samples.
    pub flags: Vec<u8>,
    pub quality: QualityCounters,
    pub pfb_coefficient_id: String,
    pub delay_model_version: String,
    pub phase_model_version: String,
}

impl VisibilityChunk {
    pub fn validate_shapes(&self) -> Result<(), String> {
        let cells = self.blocks.len() * self.channel_count_per_block * self.baseline_pairs.len();
        if self.visibility_sum.len() != cells * 2 {
            return Err(format!(
                "visibility has {}, expected {} values",
                self.visibility_sum.len(),
                cells * 2
            ));
        }
        if self.valid_count.len() != cells || self.flags.len() != cells {
            return Err("quality array shape mismatch".into());
        }
        Ok(())
    }
}

pub mod approvals;
