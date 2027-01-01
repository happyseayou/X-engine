use xengine_protocol::*;

const RTL: [&[u8]; 3] = [
    include_bytes!("fixtures/spec7-iq16.bin"),
    include_bytes!("fixtures/spec7-iq8.bin"),
    include_bytes!("fixtures/spec7-iq4.bin"),
];

// F-engine tests/data/spec7-iq*.bin are packetizer vectors. Their synthetic
// word 10 lacks PFB identity. Substitute only that word for science admission.
fn fixture(fmt: usize) -> Vec<u8> {
    let mut p = RTL[fmt].to_vec();
    for t in 0..1 << fmt {
        let off = if t == 0 { 80 } else { 128 * (1 + t) + 24 };
        p[off..off + 8]
            .copy_from_slice(&((8u64 << 48) | u64::from(SPEC_PFB_ACTIVE_FLAG)).to_le_bytes());
    }
    p
}
#[test]
fn rtl_science_bytes_and_independent_descriptors() {
    for fmt in 0..3 {
        assert!(matches!(
            SpecGroup::datagram(RTL[fmt]),
            Err(ProtocolError::Stage32Status(_))
        ));
        let p = fixture(fmt);
        let (g, data) = SpecGroup::datagram(&p).unwrap();
        assert_eq!(p.len(), [8448, 8576, 8832][fmt]);
        assert_eq!(data.len(), 8192);
        assert_eq!(g.headers().len(), 1 << fmt);
        assert_eq!(SpecGroup::encode(g.headers()).unwrap(), p[..p.len() - 8192]);
        for (t, (h, chunk)) in g
            .headers()
            .iter()
            .zip(data.chunks_exact(8192 >> fmt))
            .enumerate()
        {
            assert_eq!(h.sample0, (1 << 37) + 4096 * t as u64);
            assert_eq!(h.correction_id, 7 + t as u64);
            assert_eq!(h.independent.receive_session_id, 20);
            assert_eq!(h.quant_clip_mask, [0, 1, 31][fmt]);
            let mut iq = [0; 8192];
            h.expand_iq(chunk, &mut iq).unwrap();
            for (i, pair) in iq.chunks_exact(2).enumerate() {
                let lo = (t * 32 + i * 2) as u8;
                let x = i32::from(i16::from_le_bytes([lo, lo + 1]));
                let shift = if fmt == 0 {
                    0
                } else {
                    (0xfecba980u32 >> (i / 2 % 8 * 4)) & 15
                };
                let limit = 1 << ((16 >> fmt) - 1);
                let y = x.signum() * ((x.abs() + (1 << shift) / 2) >> shift);
                assert_eq!(
                    i16::from_le_bytes(pair.try_into().unwrap()),
                    y.clamp(-limit, limit - 1) as i16
                );
            }
        }
    }
}

#[test]
fn per_slot_transition_on_half_rate_grid() {
    let p = fixture(2);
    let (g, _) = SpecGroup::datagram(&p).unwrap();
    let mut slots = g.headers().to_vec();
    for (i, h) in slots.iter_mut().enumerate() {
        h.spec_sample_rate_hz = 160_000_000;
        h.spec_status_flags = stage32_product_status_flags(160_000_000).unwrap();
        h.sample0 = (1 << 37) + 8192 * i as u64;
        h.quant_clip_mask = 1 << i;
        h.independent.source_reference_sample0 = i as u64;
        h.pps_count += i as u64;
    }
    slots[1].correction_flags = 2;
    let bytes = SpecGroup::encode(&slots).unwrap();
    assert_eq!(SpecGroup::decode(&bytes).unwrap().headers(), slots);
    assert!(!slots[1].correction_valid());
    assert!(slots[2].correction_valid());
}
#[test]
fn bad_shape_or_late_descriptor_rejects_whole_packet() {
    for fmt in 0..3 {
        let p = fixture(fmt);
        for len in [0, 7, 255, p.len() - 8193, p.len() - 1] {
            assert!(SpecGroup::datagram(&p[..len]).is_err());
        }
        for idx in [0, 2, 56, 60, 64, 78] {
            let mut bad = p.clone();
            bad[idx] ^= if idx == 2 { 8 } else { 1 };
            assert!(SpecGroup::datagram(&bad).is_err());
        }
        let mut long = p;
        long.push(0);
        assert!(SpecGroup::datagram(&long).is_err());
    }
    for idx in [512 + 4, 512 + 28, 512 + 32, 512 + 34, 512 + 36] {
        let mut bad = fixture(2);
        bad[idx] ^= if idx == 516 { 64 } else { 1 };
        assert!(SpecGroup::datagram(&bad).is_err());
    }
    let mut p = fixture(2);
    p[32..40].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(SpecGroup::datagram(&p).is_err());
}

#[test]
fn overflow_history_is_preserved_in_every_spec7_slot_without_relaxing_other_flags() {
    for fmt in 0..3 {
        let clean = fixture(fmt);
        let contract = SpecGroup::datagram(&clean).unwrap().0.headers()[0].contract();
        for t in 0..1 << fmt {
            let mut packet = clean.clone();
            let offset = if t == 0 { 80 } else { 128 * (1 + t) + 24 };
            packet[offset] |= SPEC_PFB_OVERFLOW_FLAG as u8;
            let (group, data) = SpecGroup::datagram(&packet).unwrap();
            let h = group.headers()[t];
            assert_eq!(h.contract(), contract);
            assert_ne!(h.spec_status_flags & SPEC_PFB_OVERFLOW_FLAG, 0);
            assert_eq!(data, &clean[clean.len() - 8192..]);
            assert_eq!(SpecGroup::encode(group.headers()).unwrap(), packet[..packet.len()-8192]);
            packet[offset] |= SPEC_PFB_DATA_HALT_FLAG as u8;
            assert!(matches!(SpecGroup::datagram(&packet), Err(ProtocolError::Stage32Status(_))));
            packet[offset] = SPEC_PFB_OVERFLOW_FLAG as u8;
            packet[offset + 1] = 0;
            assert!(matches!(SpecGroup::datagram(&packet), Err(ProtocolError::Stage32Status(_))));
        }
    }
}
