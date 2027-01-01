use std::net::Ipv4Addr;
use thiserror::Error;
use xengine_protocol::{Stage1Header, UDP_PAYLOAD_BYTES};

pub const ETHERNET_HEADER: usize = 14;
pub const IPV4_HEADER: usize = 20;
pub const UDP_HEADER: usize = 8;
pub const WIRE_PACKET_BYTES: usize = ETHERNET_HEADER + IPV4_HEADER + UDP_HEADER + UDP_PAYLOAD_BYTES;
/// Ethernet frame plus FCS, preamble/SFD and minimum inter-packet gap.
pub const WIRE_ON_MEDIUM_BYTES: usize = WIRE_PACKET_BYTES + 4 + 8 + 12;
pub const L3_PACKET_BYTES: usize = IPV4_HEADER + UDP_HEADER + UDP_PAYLOAD_BYTES;

#[derive(Debug, Clone)]
pub struct WireSpec<'a> {
    pub source_mac: [u8; 6],
    pub destination_mac: [u8; 6],
    pub source_ip: Ipv4Addr,
    pub destination_ip: Ipv4Addr,
    pub source_port: u16,
    pub destination_port: u16,
    pub header: Stage1Header,
    pub payload: &'a [u8],
}

pub fn build_wire_packet(spec: &WireSpec<'_>) -> Result<Vec<u8>, PacketError> {
    let mut out = vec![
        0u8;
        ETHERNET_HEADER
            + IPV4_HEADER
            + UDP_HEADER
            + spec.header.header_bytes()
            + spec.payload.len()
    ];
    write_wire_packet(&mut out, spec)?;
    Ok(out)
}

pub fn write_wire_packet(out: &mut [u8], spec: &WireSpec<'_>) -> Result<(), PacketError> {
    if spec.header.time_count != 1 {
        return Err(PacketError::MissingDescriptors);
    }
    write_with_header(out, spec, &spec.header.encode())
}

/// Local wire replay with the additional SPEC7 descriptors in time order.
pub fn write_wire_group(out: &mut [u8], spec: &WireSpec<'_>, additional: &[Stage1Header]) -> Result<(), PacketError> {
    if !matches!(spec.header.version, 7 | 8) || additional.len() + 1 != usize::from(spec.header.time_count) {
        return Err(PacketError::MissingDescriptors);
    }
    let headers: Vec<_> = std::iter::once(spec.header).chain(additional.iter().copied()).collect();
    let bytes = xengine_protocol::SpecGroup::encode(&headers).map_err(|_| PacketError::MissingDescriptors)?;
    write_with_header(out, spec, &bytes)
}

fn write_with_header(out: &mut [u8], spec: &WireSpec<'_>, header: &[u8]) -> Result<(), PacketError> {
    if spec.payload.len() != spec.header.payload_bytes as usize
        || xengine_protocol::spec_payload_size(spec.header.version, spec.header.payload_format,
            spec.header.scale_mode).ok() != Some(spec.payload.len()) {
        return Err(PacketError::Payload(spec.payload.len()));
    }
    let datagram_len = spec.header.header_bytes() + spec.payload.len();
    if out.len() != ETHERNET_HEADER + IPV4_HEADER + UDP_HEADER + datagram_len {
        return Err(PacketError::WireLength(out.len()));
    }
    out[0..6].copy_from_slice(&spec.destination_mac);
    out[6..12].copy_from_slice(&spec.source_mac);
    out[12..14].copy_from_slice(&0x0800u16.to_be_bytes());
    let ip = &mut out[ETHERNET_HEADER..ETHERNET_HEADER + IPV4_HEADER];
    ip[0] = 0x45;
    ip[1] = 0;
    ip[2..4].copy_from_slice(&((IPV4_HEADER + UDP_HEADER + datagram_len) as u16).to_be_bytes());
    ip[4..6].copy_from_slice(&0u16.to_be_bytes());
    ip[6..8].copy_from_slice(&0x4000u16.to_be_bytes());
    ip[8] = 64;
    ip[9] = 17;
    ip[12..16].copy_from_slice(&spec.source_ip.octets());
    ip[16..20].copy_from_slice(&spec.destination_ip.octets());
    ip[10..12].copy_from_slice(&0u16.to_be_bytes());
    let checksum = ipv4_checksum(ip);
    ip[10..12].copy_from_slice(&checksum.to_be_bytes());
    let udp_start = ETHERNET_HEADER + IPV4_HEADER;
    let udp = &mut out[udp_start..udp_start + UDP_HEADER];
    udp[0..2].copy_from_slice(&spec.source_port.to_be_bytes());
    udp[2..4].copy_from_slice(&spec.destination_port.to_be_bytes());
    udp[4..6].copy_from_slice(&((UDP_HEADER + datagram_len) as u16).to_be_bytes());
    // IPv4 UDP checksum deliberately zero, matching the T510 RTL stream.
    udp[6..8].copy_from_slice(&0u16.to_be_bytes());
    let data = udp_start + UDP_HEADER;
    out[data..data + spec.header.header_bytes()].copy_from_slice(header);
    out[data + spec.header.header_bytes()..].copy_from_slice(spec.payload);
    Ok(())
}

pub fn udp_payload(wire: &[u8]) -> Result<(u16, u16, &[u8]), PacketError> {
    if wire.len() < IPV4_HEADER + UDP_HEADER {
        return Err(PacketError::WireLength(wire.len()));
    }
    let is_l3 =
        wire[0] == 0x45 && usize::from(u16::from_be_bytes([wire[2], wire[3]])) == wire.len();
    let ip = if is_l3 {
        0
    } else {
        if wire.len() < ETHERNET_HEADER + IPV4_HEADER + UDP_HEADER || wire[12..14] != [0x08, 0x00] {
            return Err(PacketError::NotUdpIpv4);
        }
        ETHERNET_HEADER
    };
    if wire[ip] >> 4 != 4 || wire[ip + 9] != 17 || wire[ip + 6] & 0x3f != 0 || wire[ip + 7] != 0 {
        return Err(PacketError::NotUdpIpv4);
    }
    let length = u16::from_be_bytes([wire[ip + 2], wire[ip + 3]]) as usize;
    if length + ip != wire.len() {
        return Err(PacketError::WireLength(wire.len()));
    }
    let ihl = usize::from(wire[ip] & 0x0f) * 4;
    if ihl != IPV4_HEADER {
        return Err(PacketError::NotUdpIpv4);
    }
    let udp = ip + ihl;
    let udp_len = u16::from_be_bytes([wire[udp + 4], wire[udp + 5]]) as usize;
    if udp_len < UDP_HEADER || udp + udp_len != wire.len() {
        return Err(PacketError::WireLength(wire.len()));
    }
    let source_port = u16::from_be_bytes([wire[udp], wire[udp + 1]]);
    let destination_port = u16::from_be_bytes([wire[udp + 2], wire[udp + 3]]);
    Ok((source_port, destination_port, &wire[udp + UDP_HEADER..]))
}

pub struct UdpPacket<'a> {
    pub source_ip: Ipv4Addr,
    pub destination_ip: Ipv4Addr,
    pub source_port: u16,
    pub destination_port: u16,
    pub payload: &'a [u8],
}
pub fn udp_packet(wire: &[u8]) -> Result<UdpPacket<'_>, PacketError> {
    let (source_port, destination_port, payload) = udp_payload(wire)?;
    let ip = if wire[0] == 0x45 && usize::from(u16::from_be_bytes([wire[2], wire[3]])) == wire.len()
    {
        0
    } else {
        14
    };
    Ok(UdpPacket {
        source_ip: Ipv4Addr::new(wire[ip + 12], wire[ip + 13], wire[ip + 14], wire[ip + 15]),
        destination_ip: Ipv4Addr::new(wire[ip + 16], wire[ip + 17], wire[ip + 18], wire[ip + 19]),
        source_port,
        destination_port,
        payload,
    })
}

fn ipv4_checksum(header: &[u8]) -> u16 {
    let mut sum = 0u32;
    for chunk in header.chunks_exact(2) {
        sum += u32::from(u16::from_be_bytes([chunk[0], chunk[1]]));
    }
    while sum > 0xffff {
        sum = (sum & 0xffff) + (sum >> 16);
    }
    !(sum as u16)
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PacketError {
    #[error("missing or inconsistent SPEC7 descriptors")]
    MissingDescriptors,
    #[error("sample payload is {0} bytes")]
    Payload(usize),
    #[error("wire packet is {0} bytes")]
    WireLength(usize),
    #[error("packet is not a fixed-header IPv4 UDP datagram")]
    NotUdpIpv4,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn packed_iq4_fits_jumbo_mtu() {
        let mut header = Stage1Header::new(1, 2, 0);
        header.version = 7;
        header.payload_format = 2;
        header.product_id += 2;
        header.time_count = 4;
        header.scale_mode = 257;
        let spec = WireSpec {
            source_mac: [1; 6],
            destination_mac: [2; 6],
            source_ip: "10.0.0.1".parse().unwrap(),
            destination_ip: "10.0.0.2".parse().unwrap(),
            source_port: header.source_port(),
            destination_port: header.destination_port(),
            header,
            payload: &[9;8192],
        };
        let mut wire = vec![0; ETHERNET_HEADER+8860];
        assert_eq!(write_wire_packet(&mut wire,&spec),Err(PacketError::MissingDescriptors));
        let stride=xengine_protocol::stage32_sample0_stride_raw(header.spec_sample_rate_hz).unwrap();
        let rest=[1u16,2,3].map(|i| Stage1Header {
            time_index:i,sample0:u64::from(i)*u64::from(stride),..header
        });
        write_wire_group(&mut wire,&spec,&rest).unwrap();
        let parsed=udp_packet(&wire).unwrap();
        let (group,iq)=xengine_protocol::SpecGroup::datagram(parsed.payload).unwrap();
        assert_eq!(group.headers()[1..],rest);
        assert_eq!(iq,spec.payload);
    }

    #[test]
    fn builds_parseable_jumbo_frame() {
        let payload = [7u8; xengine_protocol::PAYLOAD_BYTES];
        let header = Stage1Header::new(1, 2, 3);
        let wire = build_wire_packet(&WireSpec {
            source_mac: [1; 6],
            destination_mac: [2; 6],
            source_ip: "10.0.0.1".parse().unwrap(),
            destination_ip: "10.0.0.2".parse().unwrap(),
            source_port: header.source_port(),
            destination_port: header.destination_port(),
            header,
            payload: &payload,
        })
        .unwrap();
        let (source, destination, datagram) = udp_payload(&wire).unwrap();
        let (decoded, samples) =
            Stage1Header::validate_datagram(datagram, source, destination).unwrap();
        assert_eq!(decoded, header);
        assert_eq!(samples, payload);
    }

    #[test]
    fn parses_l3_start_frame_from_mlx5_xdp_path() {
        let payload = [7u8; xengine_protocol::PAYLOAD_BYTES];
        let header = Stage1Header::new(1, 2, 3);
        let wire = build_wire_packet(&WireSpec {
            source_mac: [1; 6],
            destination_mac: [2; 6],
            source_ip: "10.0.0.1".parse().unwrap(),
            destination_ip: "10.0.0.2".parse().unwrap(),
            source_port: header.source_port(),
            destination_port: header.destination_port(),
            header,
            payload: &payload,
        })
        .unwrap();
        let (source, destination, datagram) = udp_payload(&wire[ETHERNET_HEADER..]).unwrap();
        let (decoded, samples) =
            Stage1Header::validate_datagram(datagram, source, destination).unwrap();
        assert_eq!(decoded, header);
        assert_eq!(samples, payload);
    }

    #[test]
    fn overwrites_all_reused_header_bytes_without_clearing_payload_storage() {
        let payload = [9u8; xengine_protocol::PAYLOAD_BYTES];
        let header = Stage1Header::new(3, 7, 11);
        let mut wire = [0xffu8; WIRE_PACKET_BYTES];
        write_wire_packet(
            &mut wire,
            &WireSpec {
                source_mac: [1; 6],
                destination_mac: [2; 6],
                source_ip: "10.0.0.1".parse().unwrap(),
                destination_ip: "10.0.0.2".parse().unwrap(),
                source_port: header.source_port(),
                destination_port: header.destination_port(),
                header,
                payload: &payload,
            },
        )
        .unwrap();
        let ip = &wire[ETHERNET_HEADER..ETHERNET_HEADER + IPV4_HEADER];
        assert_eq!(ip[1], 0);
        assert_eq!(&ip[4..6], &[0, 0]);
        assert_eq!(ipv4_checksum(ip), 0);
        let udp = ETHERNET_HEADER + IPV4_HEADER;
        assert_eq!(&wire[udp + 6..udp + 8], &[0, 0]);
        let (_, _, datagram) = udp_payload(&wire).unwrap();
        let (decoded, samples) = Stage1Header::validate_datagram(
            datagram,
            header.source_port(),
            header.destination_port(),
        )
        .unwrap();
        assert_eq!(decoded, header);
        assert_eq!(samples, payload);
    }
}
