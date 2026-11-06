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
