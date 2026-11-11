//! Stop evidence is separate from scientific-window qualification. No tail is
//! padded or correlated without all sixteen blocks.
use crate::{net::Ring, Header};
use anyhow::Result;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, io::Write, path::Path, sync::Arc};
use xengine_core::current::{Grid, NativeProduct};

/// Preserve a complete final bucket. A stop can occur after its last frame but
/// before the first frame of the next bucket, including nonzero grid residues.
pub(crate) fn finish_row(row: &mut NativeProduct, grid: Grid, next_sample0: u64) {
    if next_sample0 < row.sample0_end {
        row.sample0_end = next_sample0;
        row.flags |= 1;
    }
    row.expected_frames = (row.sample0_end - grid.epoch).div_ceil(grid.stride)
        - (row.sample0_start - grid.epoch).div_ceil(grid.stride);
}

fn header_identity(h: Header) -> Value {
    let mut contract = serde_json::to_value(h.contract()).expect("serializable stream contract");
    for key in [
        "epoch_tai_seconds",
        "sync_generation",
        "sync_observation_tag",
        "sync_metadata",
    ] {
        contract[key] = json!(contract[key].as_u64().unwrap().to_string());
    }
    json!({"board_id":h.board_id,"block_index":h.block_index,"stream_contract":contract,
        "model":crate::web::identity(h.correction_identity()),"correction_flags":h.correction_flags})
}
fn ranges(headers: &[Header], stride: u64) -> Vec<Value> {
    let mut result = Vec::new();
    let mut begin = 0;
    while begin < headers.len() {
        let first = headers[begin];
        let mut end = begin + 1;
        while end < headers.len() {
            let prior = headers[end - 1];
            let h = headers[end];
            if h.sample0 != prior.sample0.saturating_add(stride)
                || h.frame_id != prior.frame_id.wrapping_add(16)
                || h.seq_no != prior.seq_no.wrapping_add(16)
                || h.contract() != first.contract()
                || h.correction_identity() != first.correction_identity()
                || h.correction_flags != first.correction_flags
                || h.board_id != first.board_id
                || h.block_index != first.block_index
            {
                break;
            }
            end += 1;
        }
        let last = headers[end - 1];
        result.push(json!({"packets":end-begin,"first_sample0":first.sample0.to_string(),
            "last_sample0":last.sample0.to_string(),"first_frame_id":first.frame_id.to_string(),
            "last_frame_id":last.frame_id.to_string(),"first_seq_no":first.seq_no,"last_seq_no":last.seq_no,
            "sample0_stride":stride,"identity":header_identity(first)}));
        begin = end;
    }
    result
}

/// Called only after RX and GPU threads have joined: ring snapshots are stable.
pub(crate) fn tail(rings: &[Arc<Ring>], reorder: &[Vec<Header>], stride: u64) -> Value {
    let mut present = BTreeMap::<u64, u16>::new();
    let mut blocks = Vec::new();
    let mut total = 0;
    for b in 0..16 {
        let ring: Vec<_> = rings
            .get(b)
            .map(|r| (0..r.len() as usize).filter_map(|n| r.header(n)).collect())
            .unwrap_or_default();
        let pending = reorder.get(b).map(Vec::as_slice).unwrap_or(&[]);
        for h in ring.iter().chain(pending) {
            *present.entry(h.sample0).or_default() |= 1 << b;
        }
        total += ring.len() + pending.len();
        blocks.push(
            json!({"block":b,"ring_packets":ring.len(),"reorder_packets":pending.len(),
            "ring_ranges":ranges(&ring,stride),"reorder_ranges":ranges(pending,stride)}),
        );
    }
    let mut masks = Vec::<Value>::new();
    let mut incomplete = 0;
    let mut complete = 0;
    let mut missing = 0;
    for (sample, mask) in present {
        if mask == u16::MAX {
            complete += 1;
        } else {
            incomplete += 1;
        }
        missing += 16 - mask.count_ones();
        if let Some(last) = masks.last_mut().filter(|last| {
            last["present_mask"] == mask
                && last["last_sample0"]
                    .as_str()
                    .and_then(|v| v.parse::<u64>().ok())
                    .and_then(|n| n.checked_add(stride))
                    == Some(sample)
        }) {
            last["last_sample0"] = json!(sample.to_string());
            last["spectra"] = json!(last["spectra"].as_u64().unwrap() + 1);
        } else {
            masks.push(json!({"first_sample0":sample.to_string(),"last_sample0":sample.to_string(),"spectra":1,"present_mask":mask,"missing_mask":!mask}));
        }
    }
    json!({"classification":if total==0{"empty"}else if complete==0{"tail_incomplete"}else{"unprocessed_complete_spectra"},
        "packets":total,"incomplete_spectra":incomplete,"missing_blocks_in_observed_tail":missing,
        "complete_unprocessed_spectra":complete,"blocks":blocks,"spectrum_ranges":masks,
        "zero_filled":false,"included_in_correlation":false,
        "scope":"received tail only; entirely unreceived spectra cannot be inferred from F flush"})
}

/// Keep immutable receipts even when the experiment has already sealed its
/// manifest. Never append a post-stop event to a sealed experiment.
pub(crate) fn save(root: &Path, receipt: &Value) -> Result<Value> {
    let dir = root.join("drains");
    fs::create_dir_all(&dir)?;
    let ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_nanos();
    let path = dir.join(format!("drain-{ns}.json"));
    let next = path.with_extension("json.next");
    let bytes = serde_json::to_vec_pretty(receipt)?;
    let mut f = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&next)?;
    f.write_all(&bytes)?;
    f.sync_all()?;
    fs::rename(next, &path)?;
    fs::File::open(dir)?.sync_all()?;
    Ok(
        json!({"receipt":path,"sha256":hex::encode(Sha256::digest(&bytes)),
        "tail":receipt["tail"]["classification"],"tail_packets":receipt["tail"]["packets"],
        "incomplete_spectra":receipt["tail"]["incomplete_spectra"],"resources_released":receipt["resources_released"],
        "last_complete_sample0":receipt["last_complete_sample0"],"common_end_sample0_exclusive":receipt["common_end_sample0_exclusive"],
        "errors":receipt["errors"],"recording":receipt["recording_after"]}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use xengine_protocol::{CorrectionIdentity, PAYLOAD_BYTES};
    #[test]
    fn final_bucket_is_complete_on_either_grid_and_partial_is_not_padded() {
        for rate in [160_000_000, 320_000_000] {
            let g = Grid::new(3416, rate).unwrap();
            for bucket in 0..10 {
                let mut row = NativeProduct::new(g, bucket, rate, 1, CorrectionIdentity::default());
                let boundary = row.sample0_end;
                let next = g.epoch + (boundary - g.epoch).div_ceil(g.stride) * g.stride;
                finish_row(&mut row, g, next);
                assert_eq!(row.sample0_end, boundary);
                assert_eq!(row.flags, 0);
                assert_eq!(row.expected_frames, g.expected(bucket));
                finish_row(&mut row, g, next - g.stride);
                assert_eq!(row.sample0_end, next - g.stride);
                assert_eq!(row.flags, 1);
                assert_eq!(row.expected_frames, g.expected(bucket) - 1);
                assert!(row.sum.iter().all(|&v| v == 0));
            }
        }
    }
    #[test]
    fn tail_preserves_block_masks_sequences_and_model_boundaries() {
        let rings: Vec<_> = (0..16).map(|_| Arc::new(Ring::new(8).unwrap())).collect();
        let mut pending = vec![Vec::new(); 16];
        for b in 0..15 {
            for n in 7..9 {
                let mut h = Header::new_with_sample_rate(1, b, n, 160_000_000).unwrap();
                h.sample0 += 3416;
                h.source_epoch = 9007199254740999;
                h.source_model_id = n;
                h.correction_id = n;
                rings[b as usize].push(h, &[0; PAYLOAD_BYTES]).unwrap();
            }
        }
        // A reorder-held block completes only the later spectrum: this must
        // remain an error, not be hidden as a harmless flushed suffix.
        let mut h = Header::new_with_sample_rate(1, 15, 8, 160_000_000).unwrap();
        h.sample0 += 3416;
        pending[15].push(h);
        let result = tail(&rings, &pending, 8192);
        assert_eq!(result["packets"], 31);
        assert_eq!(result["incomplete_spectra"], 1);
        assert_eq!(result["complete_unprocessed_spectra"], 1);
        assert_eq!(result["spectrum_ranges"][0]["missing_mask"], 32768);
        assert_eq!(
            result["blocks"][0]["ring_ranges"].as_array().unwrap().len(),
            2
        );
        assert_eq!(
            result["blocks"][0]["ring_ranges"][0]["identity"]["model"]["source_epoch"],
            "9007199254740999"
        );
        assert_eq!(result["included_in_correlation"], false);
        pending[15].clear();
        assert_eq!(
            tail(&rings, &pending, 8192)["classification"],
            "tail_incomplete"
        );
    }
}
