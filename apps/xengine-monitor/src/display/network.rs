//! Verbs flow steering bypasses Linux netdev statistics. Read the physical
//! port counters once per monitor tick, never from the receiver hot path.
use serde_json::{json, Map, Value};
use std::{collections::BTreeSet, time::Duration};

fn physical(text: &str) -> Value {
    let mut fields = json!({"scope":"网卡累计 · 含未选流量","source":"ethtool"});
    for line in text.lines() {
        let Some((key, value)) = line.trim().split_once(':') else {
            continue;
        };
        if matches!(
            key,
            "rx_bytes_phy"
                | "rx_packets_phy"
                | "rx_discards_phy"
                | "rx_crc_errors_phy"
                | "rx_out_of_buffer"
        ) {
            if let Ok(n) = value.trim().parse::<u64>() {
                fields[key] = json!(n.to_string());
            }
        }
    }
    if fields["rx_bytes_phy"].is_null() {
        fields["error"] = json!("网卡物理计数不可用");
    }
    fields
}

async fn port(name: &str, verbs: bool) -> (String, Value) {
    let fields = if verbs {
        let command = tokio::process::Command::new("/usr/sbin/ethtool")
            .args(["-S", name])
            .kill_on_drop(true)
            .output();
        let output = tokio::time::timeout(Duration::from_millis(300), command)
            .await
            .ok()
            .and_then(Result::ok)
            .filter(|out| out.status.success());
        physical(
            output
                .as_ref()
                .and_then(|out| std::str::from_utf8(&out.stdout).ok())
                .unwrap_or_default(),
        )
    } else {
        let mut fields = json!({"scope":"系统接口累计 · 含未选流量","source":"sysfs"});
        for key in [
            "rx_packets",
            "rx_bytes",
            "rx_dropped",
            "rx_errors",
            "rx_missed_errors",
        ] {
            if let Ok(v) =
                tokio::fs::read_to_string(format!("/sys/class/net/{name}/statistics/{key}")).await
            {
                if let Ok(n) = v.trim().parse::<u64>() {
                    fields[key] = json!(n.to_string());
                }
            }
        }
        fields
    };
    (name.to_owned(), fields)
}

pub(super) async fn read(status: &Value) -> Map<String, Value> {
    let routes = status["receive_startup"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or_default();
    let verbs = routes.iter().any(|r| r["rx_backend"] == "verbs_raw");
    let interfaces = routes
        .iter()
        .filter_map(|r| r["interface"].as_str())
        .filter(|s| {
            !s.is_empty()
                && !s.starts_with(['-', '.'])
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"_-.:".contains(&c))
        })
        .collect::<BTreeSet<_>>();
    futures_util::future::join_all(interfaces.into_iter().map(|name| port(name, verbs)))
        .await
        .into_iter()
        .collect()
}

#[test]
fn physical_counters_only() {
    let v=physical(" rx_bytes: 0\n rx_bytes_phy: 24391543778653404\n rx_discards_phy: 12\n rx_crc_errors_phy: N/A");
    assert_eq!(v["rx_bytes_phy"], "24391543778653404");
    assert_eq!(v["rx_discards_phy"], "12");
    assert!(v["rx_crc_errors_phy"].is_null());
    assert!(physical("rx_bytes: 0")["error"].is_string());
}
