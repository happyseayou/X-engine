//! Linux thread placement, verified from the kernel rather than configuration.
use anyhow::{ensure, Context, Result};
use serde::Serialize;
use std::{collections::BTreeSet, time::SystemTime};

#[derive(Clone, Debug, Serialize)]
pub(super) struct Evidence {
    pub tid: String,
    pub requested_cpu: usize,
    pub actual_cpus: Vec<usize>,
    pub verified_at_unix_ms: String,
}

pub(super) fn current_mask() -> Result<Vec<usize>> {
    let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    let rc = unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) };
    ensure!(
        rc == 0,
        "sched_getaffinity: {}",
        std::io::Error::last_os_error()
    );
    Ok((0..libc::CPU_SETSIZE as usize)
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu, &set) })
        .collect())
}

pub(super) fn validate_placement(rx: &[usize], compute: usize) -> Result<()> {
    ensure!(!rx.is_empty(), "RX CPU list is empty");
    let unique: BTreeSet<_> = rx.iter().copied().collect();
    ensure!(
        unique.len() == rx.len(),
        "RX CPU assignments must be unique"
    );
    ensure!(!unique.contains(&compute), "compute CPU overlaps RX CPUs");
    let allowed = current_mask()?;
    for cpu in rx.iter().copied().chain([compute]) {
        ensure!(
            cpu < libc::CPU_SETSIZE as usize && allowed.contains(&cpu),
            "requested CPU {cpu} is outside the calling thread's allowed mask {allowed:?}"
        );
    }
    Ok(())
}

pub(super) fn verify_current(cpu: usize) -> Result<Evidence> {
    let actual = current_mask()?;
    ensure!(
        actual == [cpu],
        "CPU affinity mismatch: requested [{cpu}], actual {actual:?}"
    );
    Ok(Evidence {
        tid: unsafe { libc::syscall(libc::SYS_gettid) }.to_string(),
        requested_cpu: cpu,
        actual_cpus: actual,
        verified_at_unix_ms: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .context("system clock predates UNIX epoch")?
            .as_millis()
            .to_string(),
    })
}

pub(super) fn pin_current(cpu: usize) -> Result<Evidence> {
    ensure!(
        cpu < libc::CPU_SETSIZE as usize,
        "CPU index exceeds CPU_SETSIZE"
    );
    ensure!(
        current_mask()?.contains(&cpu),
        "requested CPU {cpu} is not allowed"
    );
    pin_prevalidated(cpu)
}

/// For child workers inheriting a narrowed compute mask. The pipeline must
/// validate this CPU against its original allowed mask before spawning compute.
pub(super) fn pin_prevalidated(cpu: usize) -> Result<Evidence> {
    ensure!(
        cpu < libc::CPU_SETSIZE as usize,
        "CPU index exceeds CPU_SETSIZE"
    );
    let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    unsafe { libc::CPU_SET(cpu, &mut set) };
    let rc = unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) };
    ensure!(
        rc == 0,
        "sched_setaffinity CPU {cpu}: {}",
        std::io::Error::last_os_error()
    );
    verify_current(cpu)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_back_real_thread_mask_without_changing_parent() {
        let allowed = current_mask().unwrap();
        let cpu = allowed[0];
        let report = std::thread::spawn(move || pin_current(cpu).unwrap())
            .join()
            .unwrap();
        assert_eq!(report.requested_cpu, cpu);
        assert_eq!(report.actual_cpus, [cpu]);
        assert_ne!(
            report.tid,
            unsafe { libc::syscall(libc::SYS_gettid) }.to_string()
        );
        assert_eq!(current_mask().unwrap(), allowed);
    }

    #[test]
    fn rejects_unavailable_duplicate_or_overlapping_placement() {
        let allowed = current_mask().unwrap();
        assert!(pin_current(libc::CPU_SETSIZE as usize).is_err());
        assert!(validate_placement(&[], allowed[0]).is_err());
        assert!(validate_placement(&[allowed[0]], allowed[0]).is_err());
        assert!(validate_placement(&[allowed[0], allowed[0]], libc::CPU_SETSIZE as usize).is_err());
        if allowed.len() > 1 {
            validate_placement(&[allowed[0]], allowed[1]).unwrap();
            std::thread::spawn(move || {
                pin_current(allowed[0]).unwrap();
                assert!(verify_current(allowed[1]).is_err());
            })
            .join()
            .unwrap();
        }
    }
}
