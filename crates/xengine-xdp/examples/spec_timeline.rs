//! One bounded diagnostic process; raw evidence only, never science admission.
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs::{self, File, OpenOptions},
    io::{BufWriter, Write},
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        mpsc, Arc,
    },
    thread,
    time::{Duration, Instant},
};
use xengine_protocol::{stage32_sample0_stride_raw, T510SpecHeader as Header};
use xengine_xdp::packet_mmap::{PacketMmapOptions, PacketMmapRx};
fn ns() -> u64 {
    let mut t = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    unsafe { libc::clock_gettime(libc::CLOCK_MONOTONIC, &mut t) };
    t.tv_sec as u64 * 1_000_000_000 + t.tv_nsec as u64
}
fn atomic(path: &Path, v: &Value) -> Result<()> {
    let tmp = path.with_extension("next");
    fs::write(&tmp, serde_json::to_vec_pretty(v)?)?;
    fs::rename(tmp, path)?;
    Ok(())
}

fn timeline_discontinuity(previous: (u64, u32), current: (u64, u32), stride: u32) -> Option<(u32, i128)> {
    let delta = current.1.wrapping_sub(previous.1);
    if delta == 0 || delta >= (1u32 << 31) {
        return None; // Duplicates and reordered old packets are analyzed offline.
    }
    let error = i128::from(current.0) - i128::from(previous.0) - i128::from(delta / 16) * i128::from(stride);
    (delta % 16 != 0 || error != 0).then_some((delta, error))
}
fn capture(
    out: PathBuf,
    iface: String,
    bid: u16,
    seconds: u64,
    rate: u32,
    timeline_block: u16,
    stop: Arc<AtomicBool>,
    t0: Arc<AtomicU64>,
    bytes: Arc<AtomicU64>,
    ready: mpsc::Sender<Result<()>>,
) -> Result<Value> {
    let lock = OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(format!(
            "/run/xengine/interface-{:x}.lock",
            Sha256::digest(iface.as_bytes())
        ))?;
    ensure!(
        unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } == 0,
        "interface {iface} owned"
    );
    let mut rx = PacketMmapRx::open_selected(
        &iface,
        PacketMmapOptions {
            ring_bytes: 512 * 1024 * 1024,
            block_bytes: 1024 * 1024,
            frame_bytes: 16384,
            batch_size: 4096,
            poll_timeout_ms: 1,
        },
        &(4308..4324).collect::<Vec<_>>(),
        &(0..16).collect::<Vec<_>>(),
        (std::process::id() % 60000 + 1000 + u32::from(bid)) as u16,
        1,
    )?;
    rx.timing_snapshot_filter(&(4308..4324).collect::<Vec<_>>(), 4308+timeline_block)?;
    let mut raw = BufWriter::with_capacity(
        1024 * 1024,
        File::create(out.join(format!("board-{bid}.frames")))?,
    );
    let mut count = 0u64;
    let mut full = 0u64;
    let mut timeline = 0u64;
    let mut baseline = None;
    let mut previous: Option<(u64, u32)> = None;
    let mut fault = Value::Null;
    let mut last = Value::Null;
    let mut drops = 0u64;
    let mut freezes = 0u64;
    let mut last_report = Instant::now();
    ready.send(Ok(())).ok();
    while !stop.load(Ordering::Acquire) {
        if t0.load(Ordering::Relaxed) > 0
            && ns().saturating_sub(t0.load(Ordering::Relaxed)) >= seconds * 1_000_000_000
        {
            break;
        }
        rx.receive_batch(|wire|{
   let now=ns();t0.compare_exchange(0,now,Ordering::Relaxed,Ordering::Relaxed).ok();
   ensure!(wire.len()>=298 && wire[12..14]==[8,0] && wire[14]==0x45,"unsupported captured frame view");
   let original=u16::from_be_bytes([wire[16],wire[17]]) as usize+14;
   let port=u16::from_be_bytes([wire[36],wire[37]]);let udp=&wire[42..];
   // Persist before parsing so a decoder/identity failure retains the actual wire bytes.
   raw.write_all(&now.to_le_bytes())?;raw.write_all(&(original as u32).to_le_bytes())?;raw.write_all(&(wire.len() as u32).to_le_bytes())?;raw.write_all(wire)?;
   let total=bytes.fetch_add(wire.len() as u64+16,Ordering::Relaxed);
   ensure!(total<(seconds*96+1024)*1024*1024,"diagnostic disk cap exceeded");
   let h=Header::decode(&udp[..256])?;ensure!(h.version==6 && h.board_id==bid && port==4308+h.block_index,"wire/port identity changed");
   ensure!(h.spec_sample_rate_hz==rate,"wire sample rate differs from requested workpoint");
   let stride=stage32_sample0_stride_raw(h.spec_sample_rate_hz).context("unsupported spectrum rate")?;
   count+=1;if wire.len()==original{full+=1;}
   if h.block_index==timeline_block {
    timeline+=1;let residue=h.sample0%u64::from(stride);
    if let Some((old_sample,old_seq))=previous {
     let delta=h.seq_no.wrapping_sub(old_seq);
     if delta>0 && delta<(1u32<<31) {
      if let Some((delta,error))=timeline_discontinuity((old_sample,old_seq),(h.sample0,h.seq_no),stride).filter(|_|fault.is_null()) {
       fault=json!({"kind":"time_sequence_discontinuity","monotonic_ns":now.to_string(),"sample0":h.sample0.to_string(),"previous_sample0":old_sample.to_string(),"sequence_delta":delta,"time_error_ticks":error.to_string(),"correction_id":h.correction_id.to_string()});
      }
      previous=Some((h.sample0,h.seq_no));
     }
    } else {previous=Some((h.sample0,h.seq_no));}
    let old=*baseline.get_or_insert(residue);
    if old!=residue && fault.is_null(){fault=json!({"kind":"spectrum_grid_changed","monotonic_ns":now.to_string(),"sample0":h.sample0.to_string(),"sequence":h.seq_no,"initial_residue":old,"observed_residue":residue,"correction_id":h.correction_id.to_string()});}
    last=json!({"sample0":h.sample0.to_string(),"sequence":h.seq_no,"residue":residue,"model_id":h.correction_id.to_string(),"flags":h.correction_flags,"valid":h.correction_valid()});
   }
   Ok(())
  })?;
        if last_report.elapsed() > Duration::from_millis(250) {
            let stats = rx.statistics()?;
            drops += stats.drops;
            freezes += stats.freeze_queue;
            atomic(
                &out.join(format!("board-{bid}-progress.json")),
                &json!({"state":"RUNNING","board_id":bid,"packets":count,"timeline_packets":timeline,"full_packets":full,"kernel_drops":drops,"kernel_freezes":freezes,"first_fault":fault,"last":last}),
            )?;
            ensure!(
                drops == 0 && freezes == 0,
                "capture receive loss on {iface}: drops={drops} freezes={freezes}"
            );
            last_report = Instant::now();
        }
    }
    raw.flush()?;
    let s = rx.statistics()?;
    drops += s.drops;
    freezes += s.freeze_queue;
    let result = json!({"state":"COMPLETE","board_id":bid,"interface":iface,"packets":count,"timeline_packets":timeline,"full_packets":full,"kernel_drops":drops,"kernel_freezes":freezes,"first_fault":fault,"last":last});
    atomic(&out.join(format!("board-{bid}-result.json")), &result)?;
    ensure!(timeline > 0, "no timeline packets on {iface}");
    ensure!(drops == 0 && freezes == 0, "capture lost packets");
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::timeline_discontinuity;

    #[test]
    fn detects_whole_frame_jumps_and_preserves_loss_and_wrap() {
        assert_eq!(timeline_discontinuity((0, 0), (3 * 4096, 48),4096), None);
        assert_eq!(
            timeline_discontinuity((0, 0), (11 * 4096, 16),4096),
            Some((16, 40960))
        );
        assert_eq!(timeline_discontinuity((0, u32::MAX - 15), (4096, 0),4096), None);
        assert_eq!(timeline_discontinuity((8192, 32), (4096, 16),4096), None);
        assert_eq!(timeline_discontinuity((0, 0), (4092, 16),4096), Some((16, -4)));
        assert_eq!(timeline_discontinuity((32788,0),(32788+3*8192,48),8192),None);
        assert_eq!(timeline_discontinuity((32788,0),(32788+4096,16),8192),Some((16,-4096)));
    }
}
fn main() -> Result<()> {
    let a: Vec<_> = std::env::args().collect();
    ensure!(matches!(a.len(),3|5|7), "spec_timeline OUT SECONDS [RATE_HZ TIMELINE_BLOCK [BOARD_A_NIC BOARD_B_NIC]]");
    let out = PathBuf::from(&a[1]);
    let seconds: u64 = a[2].parse()?;
    ensure!((1..=300).contains(&seconds), "bounded duration required");
    let rate:u32=if a.len()>=5 {a[3].parse()?} else {320_000_000};
    let timeline_block:u16=if a.len()>=5 {a[4].parse()?} else {15};
    let interfaces=if a.len()==7 {[a[5].clone(),a[6].clone()]} else {["enp1s0f0np0".into(),"enp1s0f1np1".into()]};
    ensure!(interfaces[0]!=interfaces[1],"distinct interfaces required");
    let ready_interfaces=interfaces.clone();
    let stride=stage32_sample0_stride_raw(rate).context("160/320 MS/s required")?;
    ensure!(timeline_block<16,"timeline block outside SPEC geometry");
    fs::create_dir(&out)?;
    fs::create_dir_all("/run/xengine")?;
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Arc::new(AtomicU64::new(0));
    let bytes = Arc::new(AtomicU64::new(0));
    let (tx, rx) = mpsc::channel();
    let mut handles = Vec::new();
    for (iface, bid) in interfaces.into_iter().zip([1u16,130u16]) {
        let (o, s, t, b, ready) = (
            out.clone(),
            stop.clone(),
            t0.clone(),
            bytes.clone(),
            tx.clone(),
        );
        handles.push(thread::spawn(move || {
            let result = capture(
                o,
                iface.into(),
                bid,
                seconds,
                rate,
                timeline_block,
                s.clone(),
                t,
                b,
                ready.clone(),
            );
            if let Err(e) = &result {
                ready.send(Err(anyhow::anyhow!("{e:#}"))).ok();
                s.store(true, Ordering::Release);
            }
            result
        }));
    }
    drop(tx);
    let result = (|| -> Result<Vec<Value>> {
        for _ in 0..2 {
            rx.recv_timeout(Duration::from_secs(15))
                .context("capture startup timeout")??;
        }
        atomic(
            &out.join("ready.json"),
            &json!({"schema":"spec.timeline-capture.v1","origin":"hardware","interfaces":ready_interfaces,"header_port":4308+timeline_block,"timeline_block":timeline_block,"sample_rate_hz":rate,"spectrum_stride_raw_ticks":stride,"clock":"SPARK CLOCK_MONOTONIC","seconds":seconds,"full_spectra_burst":8,"burst_period_s":65536.*4096./f64::from(rate),"science_qualified":false}),
        )?;
        let deadline = Instant::now() + Duration::from_secs(180 + seconds);
        while !stop.load(Ordering::Acquire) {
            if out.join("stop.request").exists()
                || t0.load(Ordering::Relaxed) > 0
                    && ns().saturating_sub(t0.load(Ordering::Relaxed)) >= seconds * 1_000_000_000
            {
                break;
            }
            ensure!(Instant::now() < deadline, "no data or capture timeout");
            thread::sleep(Duration::from_millis(50));
        }
        stop.store(true, Ordering::Release);
        let mut results = Vec::new();
        for h in handles.drain(..) {
            results.push(
                h.join()
                    .map_err(|_| anyhow::anyhow!("capture thread panic"))??,
            );
        }
        Ok(results)
    })();
    stop.store(true, Ordering::Release);
    for h in handles {
        let _ = h.join();
    }
    let v = match &result {
        Ok(rows) => {
            json!({"state":"COMPLETE","boards":rows,"bytes":bytes.load(Ordering::Relaxed).to_string(),"science_qualified":false})
        }
        Err(e) => json!({"state":"FAIL","error":format!("{e:#}"),"science_qualified":false}),
    };
    atomic(&out.join("result.json"), &v)?;
    result?;
    Ok(())
}
