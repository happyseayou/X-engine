//! Same node assembly/integration on recorded wire packets. Never starts F,
//! installs a receiver, controls another node or changes the current service.
use anyhow::{ensure, Context, Result};
use std::{
    fs::File,
    io::{BufReader, Read},
    path::Path,
};
use xengine_config::node::{decimal, Contract};
use xengine_core::node::{correlate_exact, ApprovedContext, Assembler};
use xengine_output::node_pipeline::Recorder;

pub fn run(contract_path: &Path, packets: &Path, output: &Path, cpu: bool) -> Result<()> {
    let c: Contract = serde_json::from_reader(File::open(contract_path)?)?;
    c.validate()?;
    let approvals: Vec<ApprovedContext> =
        serde_json::from_value(c.science["approved_contexts"].clone())
            .context("approved per-board execution contexts required")?;
    let mut assembler = Assembler::new(c.clone(), approvals, 64)?;
    // Verify compute availability before creating an observation file.
    let mut gpu = if cpu {
        None
    } else {
        Some(xengine_gpu::GpuCorrelator::new(64, 256, c.inputs.len())?)
    };
    let mut compute = |iq: &[i16], valid: &[u8], spectra: usize| -> Result<(Vec<i64>, Vec<u64>)> {
        if let Some(gpu) = &mut gpu {
            Ok(gpu.correlate_i64(iq, valid, spectra)?)
        } else {
            correlate_exact(iq, valid, spectra, 256, c.inputs.len())
        }
    };
    let mut recorder = Recorder::new(output, c.clone(), 64)?;
    recorder.event(&serde_json::json!({"event":"packet_replay","compute":if cpu{"independent_cpu_integer"}else{"cuda_integer"},"hardware_qualification":false}))?;
    let mut input = BufReader::new(File::open(packets)?);
    let mut prefix = [0u8; 8];
    loop {
        match input.read(&mut prefix[..1])? {
            0 => break,
            _ => input
                .read_exact(&mut prefix[1..])
                .context("truncated capture prefix")?,
        }
        let length = u32::from_le_bytes(prefix[..4].try_into().unwrap()) as usize;
        ensure!(
            matches!(length, 2304 | 4352 | 8320 | 8352 | 8384 | 8448 | 8576 | 8832),
            "capture datagram length outside SPEC bounds"
        );
        let mut packet = vec![0u8; length];
        input
            .read_exact(&mut packet)
            .context("truncated SPEC datagram")?;
        assembler.push(
            &packet,
            u16::from_le_bytes(prefix[4..6].try_into().unwrap()),
            u16::from_le_bytes(prefix[6..8].try_into().unwrap()),
        )?;
        recorder.ingest(assembler.ready()?, &mut compute)?;
    }
    let end = decimal(&c.end_sample0)?;
    recorder.ingest(assembler.drain_before(end)?, &mut compute)?;
    recorder
        .event(&serde_json::json!({"event":"receiver_counters","counters":assembler.counters}))?;
    let path = recorder.finish(end, "completed", &mut compute)?;
    println!(
        "{}",
        serde_json::to_string_pretty(&xengine_output::observation::review(&path)?)?
    );
    Ok(())
}
