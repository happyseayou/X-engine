//! Local, read-only CPU identification and thread placement for the shared sampler.
use serde_json::{json, Value};
use std::{collections::BTreeMap, fs, path::Path};

fn arm_core(midr: &str) -> Option<(&'static str, &'static str)> {
    let id = u32::from_str_radix(midr.trim().strip_prefix("0x")?, 16).ok()?;
    // MIDR_EL1 implementer and part number. Ignore variant and revision.
    match (id >> 24, (id >> 4) & 0xfff) {
        (0x41, 0xd85) => Some(("big", "Cortex-X925")),
        (0x41, 0xd87) => Some(("little", "Cortex-A725")),
        _ => None,
    }
}

pub(super) fn topology<'a>(ids: impl Iterator<Item = &'a String>) -> Value {
    let mut cores = json!({});
    for id in ids.filter(|s| s.parse::<u32>().is_ok()) {
        let path = format!("/sys/devices/system/cpu/cpu{id}/regs/identification/midr_el1");
        cores[id] = fs::read_to_string(path)
            .ok()
            .and_then(|v| arm_core(&v))
            .map(|(kind, model)| json!({"kind":kind,"model":model}))
            .unwrap_or(Value::Null);
    }
    cores
}

// One affinity mask can include several roles, and a role can span several masks.
type Masks = BTreeMap<String, BTreeMap<String, usize>>;

fn add_task(masks: &mut Masks, process: &str, status: &str) -> Option<()> {
    let field = |key: &str| {
        status
            .lines()
            .find_map(|line| line.strip_prefix(key))
            .map(str::trim)
    };
    let allowed = field("Cpus_allowed_list:")?;
    if allowed.is_empty() {
        return None;
    }
    let name = field("Name:")?;
    let role = match process {
        "xengine" => match name {
            "x-compute" | "x-prepare" | "x-display" | "x-diagnostics" => &name[2..],
            s if s.starts_with("x-rx-") => &s[2..],
            "visibility-tx" => name,
            s if s.starts_with("cuda") => "cuda",
            _ => process,
        },
        _ => process,
    };
    *masks
        .entry(allowed.into())
        .or_default()
        .entry(role.into())
        .or_default() += 1;
    Some(())
}

fn sample_service(service: &str, masks: &mut Masks) -> std::io::Result<()> {
    let path = format!("/sys/fs/cgroup/system.slice/{service}.service/cgroup.procs");
    let pids = fs::read_to_string(path)?;
    let mut partial = false;
    for pid in pids.lines().filter(|s| s.parse::<u32>().is_ok()) {
        let root = Path::new("/proc").join(pid);
        let comm = fs::read_to_string(root.join("comm"))?;
        let process = comm.trim();
        if process != service
            && !(service == "processor-agent" && matches!(process, "bgcal" | "mswriter"))
        {
            continue;
        }
        for task in fs::read_dir(root.join("task"))? {
            match fs::read_to_string(task?.path().join("status")) {
                Ok(status) => partial |= add_task(masks, process, &status).is_none(),
                // A short-lived worker may exit between enumeration and read.
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                Err(e) => return Err(e),
            }
        }
    }
    if partial {
        return Err(std::io::Error::other("missing thread affinity"));
    }
    Ok(())
}

pub(super) fn affinity() -> Value {
    // Only these managed services and their known processors. Never scan unrelated processes.
    let mut masks = Masks::new();
    let mut unavailable = Vec::new();
    for service in ["xengine", "processor-agent", "xengine-monitor"] {
        if sample_service(service, &mut masks).is_err() {
            unavailable.push(service);
        }
    }
    json!({"masks":masks,"unavailable":unavailable})
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn arm_ids_ignore_revision_but_require_known_implementer_and_part() {
        assert_eq!(
            arm_core("0x00000000410fd871\n"),
            Some(("little", "Cortex-A725"))
        );
        assert_eq!(arm_core("0x411fd852"), Some(("big", "Cortex-X925")));
        for id in ["0x420fd851", "0x410ffff1", "n/a"] {
            assert_eq!(arm_core(id), None);
        }
    }

    #[test]
    fn shared_cores_and_multi_cpu_masks_keep_distinct_roles() {
        let mut masks = Masks::new();
        for (process, name, list) in [
            ("xengine", "x-compute", "18"),
            ("xengine", "visibility-tx", "18"),
            ("xengine", "visibility-tx", "18"),
            ("xengine", "x-display", "0-4,10-14"),
            ("xengine", "x-rx-2", "7"),
            ("bgcal", "tokio-rt-worker", "12"),
            ("mswriter", "mswriter", "0-19"),
        ] {
            add_task(
                &mut masks,
                process,
                &format!("Name:\t{name}\nCpus_allowed_list:\t{list}\n"),
            )
            .unwrap();
        }
        assert!(add_task(&mut masks, "bgcal", "Name: bgcal\n").is_none());
        assert_eq!(
            json!(masks),
            json!({
                "18":{"compute":1,"visibility-tx":2},"7":{"rx-2":1},
                "12":{"bgcal":1},"0-19":{"mswriter":1},"0-4,10-14":{"display":1}
            })
        );
    }
}
