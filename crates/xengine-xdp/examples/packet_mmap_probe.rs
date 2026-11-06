use anyhow::{bail, Context, Result};
use std::time::{Duration, Instant};
use xengine_protocol::{stage32_sample0_stride_raw, Stage1Header};
use xengine_xdp::{
    packet::udp_payload,
    packet_mmap::{PacketMmapOptions, PacketMmapRx},
};

fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let interface = args.next().unwrap_or_else(|| "enp1s0f0np0".into());
    let port: u16 = args
        .next()
        .unwrap_or_else(|| "4320".into())
        .parse()
        .context("destination port")?;
    let seconds: u64 = args
        .next()
        .unwrap_or_else(|| "10".into())
        .parse()
        .context("duration")?;
    let block = port
        .checked_sub(xengine_protocol::BASE_PORT)
        .context("port precedes SPEC base")?;
    let mut socket = PacketMmapRx::open(
        &interface,
        PacketMmapOptions {
            ring_bytes: 512 * 1024 * 1024,
            block_bytes: 4 * 1024 * 1024,
            frame_bytes: 16 * 1024,
            batch_size: 1024,
            poll_timeout_ms: 5,
        },
        port,
        1,
        0x426,
        1,
    )?;
    let warmup = Instant::now() + Duration::from_secs(3);
    while Instant::now() < warmup {
        socket.receive_batch(|_| Ok(()))?;
    }
    while socket.drain_available(|_| Ok(()))? != 0 {}
    let _ = socket.statistics()?;

    let deadline = Instant::now() + Duration::from_secs(seconds);
    let mut previous: Option<(u64, u32, u64)> = None;
    let mut packets = 0u64;
    let mut discontinuities = 0u64;
    let mut drops = 0u64;
    let mut freezes = 0u64;
    while Instant::now() < deadline {
        socket.receive_batch(|wire| {
            let (source, destination, datagram) = udp_payload(wire)?;
            let (header, _) = Stage1Header::validate_datagram(datagram, source, destination)?;
            if header.block_index != block {
                bail!("unexpected block {}", header.block_index);
            }
            if let Some((sample0, seq_no, frame_id)) = previous {
                let stride = stage32_sample0_stride_raw(header.spec_sample_rate_hz)
                    .context("unsupported Stage 32 sample rate")?;
                let observed = (
                    header.sample0.wrapping_sub(sample0),
                    header.seq_no.wrapping_sub(seq_no),
                    header.frame_id.wrapping_sub(frame_id),
                );
                if observed != (u64::from(stride), 16, 16) {
                    discontinuities += 1;
                    eprintln!(
                        "raw discontinuity block={block} previous=({sample0},{seq_no},{frame_id}) observed=({},{},{}) delta={observed:?}",
                        header.sample0, header.seq_no, header.frame_id
                    );
                }
            }
            previous = Some((header.sample0, header.seq_no, header.frame_id));
            packets += 1;
            Ok(())
        })?;
        let stats = socket.statistics()?;
        drops += stats.drops;
        freezes += stats.freeze_queue;
    }
    println!(
        "packets={packets} rate={:.1} discontinuities={discontinuities} drops={drops} freezes={freezes}",
        packets as f64 / seconds as f64
    );
    if discontinuities != 0 || drops != 0 || freezes != 0 {
        bail!("raw PACKET_MMAP probe failed")
    }
    Ok(())
}
