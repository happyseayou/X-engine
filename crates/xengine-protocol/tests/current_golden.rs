use xengine_protocol::*;
#[test]
fn real_current_packets_match_independent_fengine_decoder() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let p: serde_json::Value =
        serde_json::from_slice(&std::fs::read(root.join("provenance.json")).unwrap()).unwrap();
    for item in p["packets"].as_array().unwrap() {
        let block = item["block"].as_u64().unwrap();
        let raw = std::fs::read(root.join(format!("current-v4-block-{block:02}.bin"))).unwrap();
        let (h, payload) = T510SpecHeader::validate_datagram(
            &raw,
            item["source_port"].as_u64().unwrap() as u16,
            item["destination_port"].as_u64().unwrap() as u16,
        )
        .unwrap();
        let f = &item["header"];
        assert_eq!(h.board_id as u64, f["board_id"].as_u64().unwrap());
        assert_eq!(h.sample0, f["sample0"].as_u64().unwrap());
        assert_eq!(h.seq_no as u64, f["seq_no"].as_u64().unwrap());
        assert_eq!(h.frame_id, f["frame_id"].as_u64().unwrap());
        assert_eq!(h.epoch_mode as u64, f["epoch_mode"].as_u64().unwrap());
        assert_eq!(h.correction_id, f["correction_id"].as_u64().unwrap());
        assert_eq!(h.model_tag, f["correction_model_tag"].as_u64().unwrap());
        assert_eq!(
            h.effective_sample0,
            f["correction_effective_sample0"].as_u64().unwrap()
        );
        assert_eq!(
            h.configuration_crc32 as u64,
            f["correction_crc32"].as_u64().unwrap()
        );
        assert_eq!(
            h.correction_flags as u64,
            f["correction_flags"].as_u64().unwrap()
        );
        assert_eq!(h.encode().as_slice(), &raw[..160]);
        assert_eq!(payload.len(), 8192);
        assert_eq!(h.pfb_taps, 8);
        assert_eq!(h.fft_shift, 0x0556);
    }
}

#[test]
fn v5_preserves_v4_prefix_and_varying_header_offsets() {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures");
    let raw = std::fs::read(root.join("current-v4-block-00.bin")).unwrap();
    let (mut h, p) = T510SpecHeader::validate_datagram(&raw, 4008, 4308).unwrap();
    h.version = 5;
    h.model_reference_sample0 = h.sample0 - 4096;
    h.model_valid_until_sample0 = h.sample0 + 4096;
    h.source_epoch = 9007199254741001;
    h.source_model_id = 42;
    let encoded = h.encode();
    assert_eq!(encoded.len(), 192);
    assert_eq!(&encoded[8..160], &raw[8..160]);
    let mut packet = encoded;
    packet.extend_from_slice(p);
    let (decoded, payload) = T510SpecHeader::validate_datagram(&packet, 4008, 4308).unwrap();
    assert_eq!(decoded, h);
    assert_eq!(payload, p);
    assert!(decoded.correction_valid());
    h.sample0 = h.model_valid_until_sample0;
    assert!(!h.correction_valid());
    h.sample0 -= 1;
    h.correction_flags = MODEL_EXPIRED;
    assert!(!h.correction_valid());
    h.correction_flags = TIME_INVALID;
    assert!(!h.correction_valid());
}
#[test]
fn legacy_headers_do_not_consume_payload_as_correction_metadata() {
    for version in [2, 3, 4, 5] {
        let mut h = T510SpecHeader::new(1, 0, 17);
        h.version = version;
        if version < 4 {
            h.correction_id = 0;
            h.model_tag = 0;
            h.effective_sample0 = 0;
            h.configuration_crc32 = 0;
        }
        let mut packet = h.encode();
        packet.extend(std::iter::repeat_n(0xff, 8192));
        let (decoded, p) = T510SpecHeader::validate_datagram(&packet, 4008, 4308).unwrap();
        assert_eq!(p, &vec![0xff; 8192]);
        assert_eq!(decoded.correction_id, 0);
        assert_eq!(decoded.source_epoch, 0);
        assert_eq!(decoded.model_valid_until_sample0, u64::MAX);
        assert_eq!(decoded.version, version);
    }
}
