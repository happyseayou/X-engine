pub mod quality;
pub mod node_pipeline;
pub mod observation;
pub mod visibility;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    fs,
    path::{Path, PathBuf},
};
use xengine_core::{QualityCounters, VisibilityChunk};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChunkManifest {
    pub schema_version: u16,
    pub observation_id: String,
    pub config_version: String,
    pub instance_id: String,
    pub integration_id: u64,
    pub blocks: Vec<u16>,
    pub sample0_start: u64,
    pub sample0_end: u64,
    pub hdf5_path: String,
    pub hdf5_bytes: u64,
    pub sha256: String,
    pub quality: QualityCounters,
}

pub struct Hdf5Writer {
    root: PathBuf,
}

impl Hdf5Writer {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn write(&self, chunk: &VisibilityChunk) -> Result<ChunkManifest> {
        chunk.validate_shapes().map_err(anyhow::Error::msg)?;
        let directory = self.root.join(&chunk.observation_id);
        fs::create_dir_all(&directory)
            .with_context(|| format!("create {}", directory.display()))?;
        let stem = format!(
            "integration-{:012}-{}",
            chunk.integration_id, chunk.instance_id
        );
        let temporary = directory.join(format!("{stem}.h5.tmp"));
        let final_path = directory.join(format!("{stem}.h5"));
        let manifest_path = directory.join(format!("{stem}.manifest.json"));
        if temporary.exists() {
            fs::remove_file(&temporary).context("remove stale temporary HDF5")?;
        }
        self.write_hdf5(&temporary, chunk)?;
        fs::rename(&temporary, &final_path).context("atomically commit HDF5 chunk")?;
        let (bytes, sha256) = digest_file(&final_path)?;
        let manifest = ChunkManifest {
            schema_version: 1,
            observation_id: chunk.observation_id.clone(),
            config_version: chunk.config_version.clone(),
            instance_id: chunk.instance_id.clone(),
            integration_id: chunk.integration_id,
            blocks: chunk.blocks.clone(),
            sample0_start: chunk.sample0_start,
            sample0_end: chunk.sample0_end,
            hdf5_path: final_path.to_string_lossy().into_owned(),
            hdf5_bytes: bytes,
            sha256,
            quality: chunk.quality.clone(),
        };
        let manifest_tmp = manifest_path.with_extension("json.tmp");
        fs::write(&manifest_tmp, serde_json::to_vec_pretty(&manifest)?)
            .context("write manifest temporary")?;
        fs::rename(manifest_tmp, manifest_path).context("atomically commit manifest")?;
        Ok(manifest)
    }

    fn write_hdf5(&self, path: &Path, chunk: &VisibilityChunk) -> Result<()> {
        let file =
            hdf5::File::create(path).with_context(|| format!("create {}", path.display()))?;
        let vis = file.create_group("visibility")?;
        let quality = file.create_group("quality")?;
        let metadata = file.create_group("metadata")?;
        let shape = (
            chunk.blocks.len(),
            chunk.channel_count_per_block,
            chunk.baseline_pairs.len(),
        );
        vis.new_dataset::<f64>()
            .shape((shape.0, shape.1, shape.2, 2))
            .create("sum")?
            .write_raw(&chunk.visibility_sum)?;
        quality
            .new_dataset::<u64>()
            .shape(shape)
            .create("valid_count")?
            .write_raw(&chunk.valid_count)?;
        quality
            .new_dataset::<u8>()
            .shape(shape)
            .create("flags")?
            .write_raw(&chunk.flags)?;
        metadata
            .new_dataset::<u16>()
            .shape(chunk.blocks.len())
            .create("blocks")?
            .write(&chunk.blocks)?;
        let mut baseline_flat = Vec::with_capacity(chunk.baseline_pairs.len() * 2);
        for &(a, b) in &chunk.baseline_pairs {
            baseline_flat.extend_from_slice(&[a, b]);
        }
        metadata
            .new_dataset::<u16>()
            .shape((chunk.baseline_pairs.len(), 2))
            .create("baseline_pairs")?
            .write_raw(&baseline_flat)?;
        metadata
            .new_attr::<u16>()
            .create("schema_version")?
            .write_scalar(&1)?;
        metadata
            .new_attr::<u64>()
            .create("integration_id")?
            .write_scalar(&chunk.integration_id)?;
        metadata
            .new_attr::<u64>()
            .create("sample0_start")?
            .write_scalar(&chunk.sample0_start)?;
        metadata
            .new_attr::<u64>()
            .create("sample0_end")?
            .write_scalar(&chunk.sample0_end)?;
        let json = serde_json::to_vec(&serde_json::json!({
            "observation_id": chunk.observation_id, "config_version": chunk.config_version,
            "instance_id": chunk.instance_id, "pfb_coefficient_id": chunk.pfb_coefficient_id,
            "delay_model_version": chunk.delay_model_version, "phase_model_version": chunk.phase_model_version,
            "sample0_stride_raw": chunk.sample0_stride_raw, "integration_frames": chunk.integration_frames,
            "frequency_average": chunk.frequency_average, "input_map": serde_json::from_str::<serde_json::Value>(&chunk.input_map_json)?,
            "rank_block_map": serde_json::from_str::<serde_json::Value>(&chunk.rank_block_map_json)?,
            "stream_contract": serde_json::from_str::<serde_json::Value>(&chunk.stream_contract_json)?,
            "total_blocks": chunk.total_blocks,
            "quality": chunk.quality,
        }))?;
        metadata
            .new_dataset::<u8>()
            .shape(json.len())
            .create("json")?
            .write(&json)?;
        file.flush()?;
        Ok(())
    }
}

fn digest_file(path: &Path) -> Result<(u64, String)> {
    let bytes = fs::read(path).with_context(|| format!("hash {}", path.display()))?;
    Ok((bytes.len() as u64, hex::encode(Sha256::digest(&bytes))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use xengine_core::correlator::baseline_pairs;
    #[test]
    fn writes_schema_manifest_and_checksum() {
        let root = std::env::temp_dir().join(format!("xengine-output-test-{}", std::process::id()));
        let pairs = baseline_pairs(2);
        let cells = 256 * pairs.len();
        let chunk = VisibilityChunk {
            observation_id: "obs".into(),
            config_version: "v1".into(),
            instance_id: "test".into(),
            integration_id: 0,
            blocks: vec![0],
            total_blocks: 1,
            sample0_start: 0,
            sample0_end: 8192,
            sample0_stride_raw: 8192,
            integration_frames: 1,
            frequency_average: 1,
            input_count: 2,
            input_map_json: "[]".into(),
            rank_block_map_json: "[[0,[0]]]".into(),
            stream_contract_json: "{}".into(),
            channel_count_per_block: 256,
            baseline_pairs: pairs,
            visibility_sum: vec![0.; cells * 2],
            valid_count: vec![1; cells],
            flags: vec![0; cells],
            quality: Default::default(),
            pfb_coefficient_id: "temporary".into(),
            delay_model_version: "identity".into(),
            phase_model_version: "identity".into(),
        };
        let manifest = Hdf5Writer::new(&root).write(&chunk).unwrap();
        assert_eq!(manifest.sha256.len(), 64);
        let file = hdf5::File::open(&manifest.hdf5_path).unwrap();
        assert_eq!(
            file.dataset("visibility/sum").unwrap().shape(),
            &[1, 256, 3, 2]
        );
        fs::remove_dir_all(root).ok();
    }
}
