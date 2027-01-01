use xengine_protocol::*;

#[test]
fn spec8_packetizer_vectors_and_structural_veto() {
    for (fmt, bytes) in [
        include_bytes!("fixtures/spec8-iq16.bin").as_slice(),
        include_bytes!("fixtures/spec8-iq8.bin").as_slice(),
        include_bytes!("fixtures/spec8-iq4.bin").as_slice(),
    ]
    .into_iter()
    .enumerate()
    {
        let mut p = bytes.to_vec();
        // The RTL packetizer fixture does not set the science PFB tap count.
        for t in 0..1 << fmt {
            let i = if t == 0 { 80 } else { 128 * (1 + t) + 24 };
            p[i + 6] = 8;
        }
        let (g, _) = SpecGroup::datagram(&p).unwrap();
        assert_eq!(g.headers().len(), 1 << fmt);
        assert_eq!(SpecGroup::encode(g.headers()).unwrap(), p[..p.len() - 8192]);
        for (t, h) in g.headers().iter().enumerate() {
            assert_eq!(h.version, 8);
            let i = if t == 0 { 80 } else { 128 * (1 + t) + 24 };
            for bit in [3, 7, 27, 28, 29, 30, 31] {
                let mut bad = p.clone();
                bad[i + bit / 8] ^= 1 << (bit % 8);
                assert!(SpecGroup::datagram(&bad).is_err());
            }
            let mut modified = p.clone();
            modified[i..i + 4].copy_from_slice(
                &((1u32 << 27) | (1 << 10) | (2 << 11) | (128 << 19)).to_le_bytes(),
            );
            let (m, _) = SpecGroup::datagram(&modified).unwrap();
            assert_eq!(m.headers()[t].quality_masks(), [2, 128, h.quant_clip_mask]);
            assert!(!m.headers()[t].same_spectrum_group(h));
            let mut local = *h;
            local.quant_clip_mask ^= 1;
            assert!(h.same_spectrum_group(&local));
            for j in 0..g.headers().len() {
                if j != t {
                    assert_eq!(g.headers()[j], m.headers()[j]);
                }
            }
        }
    }
}
