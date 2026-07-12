use anyhow::{bail, Context, Result};
use clap::Parser;
use std::{fs, net::Ipv4Addr, time::Instant};
use xengine_protocol::{T510SpecHeader, PAYLOAD_BYTES};
use xengine_xdp::{
    packet::{build_wire_packet, udp_payload, WireSpec},
    packet_mmap::{PacketMmapOptions, PacketMmapRx, PacketMmapTx},
};

#[derive(Parser)]
struct Args {
    #[arg(long)]
    tx_interface: String,
    #[arg(long)]
    rx_interface: String,
}

fn mac(interface: &str) -> Result<[u8; 6]> {
    let text = fs::read_to_string(format!("/sys/class/net/{interface}/address"))?;
    xengine_config::parse_mac(text.trim())
}

fn main() -> Result<()> {
    let args = Args::parse();
    let options = PacketMmapOptions {
        ring_bytes: 8 * 1024 * 1024,
        block_bytes: 4 * 1024 * 1024,
        frame_bytes: 16 * 1024,
        batch_size: 64,
        poll_timeout_ms: 10,
    };
    let mut rx = PacketMmapRx::open(&args.rx_interface, options, 4308, 1, 0x3a1, 1)?;
    let mut tx = PacketMmapTx::open(&args.tx_interface, options, 1)?;
    let header = T510SpecHeader::new(0, 0, 0);
    let payload = [7u8; PAYLOAD_BYTES];
    let frame = build_wire_packet(&WireSpec {
        source_mac: mac(&args.tx_interface)?,
        destination_mac: mac(&args.rx_interface)?,
        source_ip: Ipv4Addr::new(10, 77, 0, 1),
        destination_ip: Ipv4Addr::new(10, 77, 0, 2),
        source_port: header.source_port(),
        destination_port: header.destination_port(),
        header,
        payload: &payload,
    })?;
    while !tx.send(&frame)? {}
    tx.flush()?;

    let start = Instant::now();
    let mut received = false;
    while start.elapsed().as_secs() < 2 && !received {
        rx.receive_batch(|wire| {
            let (source, destination, datagram) = udp_payload(wire)?;
            let (decoded, samples) =
                T510SpecHeader::validate_datagram(datagram, source, destination)?;
            if decoded == header && samples == payload {
                received = true;
            }
            Ok(())
        })?;
    }
    if !received {
        bail!("PACKET_MMAP veth probe did not receive its T510 frame");
    }
    let stats = rx.statistics().context("read PACKET_MMAP statistics")?;
    if stats.drops != 0 || stats.freeze_queue != 0 {
        bail!("PACKET_MMAP self-test drops: {stats:?}");
    }
    println!("PACKET_MMAP T510 jumbo veth self-test passed");
    Ok(())
}
