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

pub(super) fn validate_service_pool(c: &super::Config) -> Result<()> {
    if c.service_cpus.is_empty() {
        return Ok(());
    }
    let mut assigned = BTreeSet::new();
    for cpu in c
        .rx_cpus
        .iter()
        .copied()
        .chain(c.prepare_cpu)
        .chain([c.gpu_cpu, c.writer_cpu])
        .chain(c.service_cpus.iter().copied())
    {
        ensure!(
            cpu < libc::CPU_SETSIZE as usize && assigned.insert(cpu),
            "duplicate, overlapping or invalid assigned CPU {cpu}"
        );
    }
    Ok(())
}

/// Check against the original launch mask before narrowing the current thread.
/// Newly created Tokio, blocking, diagnostic and display workers inherit this pool.
pub(super) fn enter_service_pool(c: &super::Config) -> Result<()> {
    if c.service_cpus.is_empty() {
        return Ok(());
    }
    validate_service_pool(c)?;
    let mut io = c.rx_cpus.clone();
    io.extend(c.prepare_cpu);
    io.extend(&c.service_cpus);
    validate_placement(&io, c.gpu_cpu)?;
    let mut set = unsafe { std::mem::zeroed::<libc::cpu_set_t>() };
    for &cpu in &c.service_cpus {
        unsafe { libc::CPU_SET(cpu, &mut set) };
    }
    let rc = unsafe { libc::sched_setaffinity(0, std::mem::size_of_val(&set), &set) };
    ensure!(
        rc == 0,
        "service CPU affinity: {}",
        std::io::Error::last_os_error()
    );
    verify_service_pool(c)
}

pub(super) fn verify_service_pool(c: &super::Config) -> Result<()> {
    let mut expected = c.service_cpus.clone();
    expected.sort_unstable();
    ensure!(current_mask()? == expected, "service CPU affinity changed");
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
    fn pooled_service_workers_and_dedicated_workers_inherit_separately() {
        let allowed = current_mask().unwrap();
        if allowed.len() < 6 {
            return;
        }
        let mut config = super::super::Config {
            rx_cpus: vec![allowed[0]],
            prepare_cpu: Some(allowed[1]),
            gpu_cpu: allowed[2],
            writer_cpu: allowed[3],
            service_cpus: vec![allowed[5], allowed[4]],
            ..Default::default()
        };
        std::thread::spawn(move || {
            enter_service_pool(&config).unwrap();
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .build()
                .unwrap();
            rt.block_on(async move {
                tokio::spawn(async move {
                    verify_service_pool(&config).unwrap();
                    let gpu = config.gpu_cpu;
                    std::thread::spawn(move || pin_prevalidated(gpu).unwrap())
                        .join()
                        .unwrap();
                    verify_service_pool(&config).unwrap();
                    config.service_cpus.push(gpu);
                    assert!(validate_service_pool(&config).is_err());
                })
                .await
                .unwrap();
            });
        })
        .join()
        .unwrap();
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
