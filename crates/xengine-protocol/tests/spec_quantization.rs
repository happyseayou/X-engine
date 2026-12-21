use xengine_protocol::*;

// Build the new fields independently from the encoder using F's test_t510_spec_quant vectors.
fn packet(fmt: u16, iq: &[u8]) -> Vec<u8> {
    let mut h = T510SpecHeader::new_with_sample_rate(1, 0, 0, 320_000_000).unwrap();
    h.version = 6;
    h.independent = IndependentIdentity {
        receive_session_id: 1,
        time_mapping_id: 1,
        independent_quality: 4 << 32,
        ..Default::default()
    };
    let mut bytes = h.encode();
    bytes[56..58].copy_from_slice(&fmt.to_le_bytes());
    bytes[64..68].copy_from_slice(&(8192u32 >> fmt).to_le_bytes());
    bytes[78..80].copy_from_slice(&(0xf101 + fmt).to_le_bytes());
    if fmt != 0 {
        bytes[68..72].copy_from_slice(&0x76543210u32.to_le_bytes());
        bytes[89..92].copy_from_slice(&[0x81, 1, 1]);
    }
    bytes.extend(iq.repeat(2048));
    bytes
}

#[test]
fn fengine_vectors() {
    for (fmt, vector, i, q) in [
        (0, &[0, 128, 255, 127][..], i16::MIN, i16::MAX),
        (1, &[128, 127], -128, 127),
        (2, &[120], -8, 7),
    ] {
        let p = packet(fmt, vector);
        let (h, src) = T510SpecHeader::validate_datagram(&p, SOURCE_BASE_PORT, BASE_PORT).unwrap();
        assert_eq!(p.len(), [8448, 4352, 2304][fmt as usize]);
        assert_eq!(h.encode(), p[..256]);
        assert_eq!(
            h.shift_bits(),
            if fmt == 0 {
                [0; 8]
            } else {
                [0, 1, 2, 3, 4, 5, 6, 7]
            }
        );
        assert_eq!(h.quant_clip_mask, if fmt == 0 { 0 } else { 129 });
        assert!(h.correction_valid());
        let mut dst = [0; PAYLOAD_BYTES];
        h.expand_iq(src, &mut dst).unwrap();
        assert!(dst
            .chunks_exact(4)
            .all(|v| v[..2] == i.to_le_bytes() && v[2..] == q.to_le_bytes()));
        assert!(h.expand_iq(&src[1..], &mut dst).is_err());
        assert!(h.expand_iq(src, &mut dst[1..]).is_err());
        let mut clean = h;
        clean.quant_clip_mask = 0;
        assert_eq!(h.contract(), clean.contract());
    }
}

#[test]
fn signed_packed_samples_keep_lane_and_bin_order() {
    for fmt in [1, 2] {
        let mut p = packet(fmt, if fmt == 2 { &[0] } else { &[0, 0] });
        for (j, x) in p[256..].iter_mut().enumerate() {
            *x = j as u8;
        }
        let (h, src) = T510SpecHeader::decode_datagram(&p).unwrap();
        let mut dst = [0; PAYLOAD_BYTES];
        h.expand_iq(src, &mut dst).unwrap();
        for (k, v) in dst.chunks_exact(2).enumerate() {
            let u = if fmt == 1 {
                src[k]
            } else {
                (src[k / 2] >> (4 * (k % 2))) & 15
            };
            let range = if fmt == 1 { 256 } else { 16 };
            let n = i16::from(u);
            assert_eq!(
                i16::from_le_bytes(v.try_into().unwrap()),
                if n >= range / 2 { n - range } else { n }
            );
        }
    }
}

#[test]
fn reject_inconsistent_formats_and_lengths() {
    for fmt in [1, 2] {
        let p = packet(fmt, if fmt == 2 { &[0] } else { &[0, 0] });
        for (index, bit) in [
            (56, 4),
            (58, 1),
            (60, 1),
            (62, 1),
            (64, 1),
            (78, 1),
            (88, 2),
            (90, 1),
            (91, 1),
        ] {
            let mut bad = p.clone();
            bad[index] ^= bit;
            assert!(
                T510SpecHeader::decode_datagram(&bad).is_err(),
                "byte {index}"
            );
        }
        let (mut h, _) = T510SpecHeader::decode_datagram(&p).unwrap();
        h.version = 5;
        assert!(T510SpecHeader::decode(&h.encode()).is_err());
        assert!(T510SpecHeader::decode_datagram(&p[0..p.len() - 1]).is_err());
        let mut long = p;
        long.push(0);
        assert!(T510SpecHeader::decode_datagram(&long).is_err());
    }
    let mut p = packet(0, &[0; 4]);
    p[89] = 1;
    assert!(T510SpecHeader::decode_datagram(&p).is_err());
    p[89..92].copy_from_slice(&[0, 1, 1]);
    assert!(T510SpecHeader::decode_datagram(&p).is_err());
}
