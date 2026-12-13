//! Admission evidence from the kernel, sampled once after CUDA registration.
use super::Ring;
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};

#[derive(Default)]
struct Mapping {
    start: usize,
    end: usize,
    resident: Option<usize>,
    locked: Option<usize>,
    lock_flag: bool,
}

fn mappings(smaps: &str) -> Result<Vec<Mapping>> {
    let mut maps = Vec::new();
    for line in smaps.lines() {
        let mut fields = line.split_whitespace();
        let Some(key) = fields.next() else { continue };
        if let Some((a, b)) = key.split_once('-') {
            maps.push(Mapping {
                start: usize::from_str_radix(a, 16)?,
                end: usize::from_str_radix(b, 16)?,
                ..Default::default()
            });
        } else if let Some(m) = maps.last_mut() {
            match key {
                "VmFlags:" => m.lock_flag = fields.any(|v| v == "lo"),
                "Rss:" | "Locked:" => {
                    let kb = fields
                        .next()
                        .context("missing smaps count")?
                        .parse::<usize>()?;
                    ensure!(fields.next() == Some("kB"), "unexpected smaps unit");
                    let bytes = kb.checked_mul(1024).context("smaps overflow")?;
                    if key == "Rss:" {
                        m.resident = Some(bytes)
                    } else {
                        m.locked = Some(bytes)
                    }
                }
                _ => {}
            }
        }
    }
    Ok(maps)
}

// Adjacent anonymous rings can be one VMA, and a ring can span multiple VMAs.
// Verify full coverage rather than comparing process-wide VmLck with a budget.
fn verify(maps: &[Mapping], mut pos: usize, bytes: usize) -> Result<()> {
    let end = pos.checked_add(bytes).context("mapping address overflow")?;
    for m in maps {
        if m.end <= pos {
            continue;
        }
        ensure!(m.start <= pos && pos < m.end, "gap in ring mapping");
        let size = Some(m.end - m.start);
        ensure!(m.lock_flag && m.locked==size && m.resident==size,
            "ring VMA not fully locked and resident (size={size:?} locked={:?} resident={:?} lo={})",m.locked,m.resident,m.lock_flag);
        if m.end >= end {
            return Ok(());
        }
        pos = m.end;
    }
    anyhow::bail!("ring missing from smaps")
}

pub(crate) fn verify_host_pages<'a>(rings: impl Iterator<Item = &'a Ring>) -> Result<Value> {
    let maps = mappings(
        &std::fs::read_to_string("/proc/self/smaps").context("reading host page evidence")?,
    )?;
    let (mut iq, mut headers) = (0usize, 0usize);
    for (i, r) in rings.enumerate() {
        verify(&maps, r.base.as_ptr() as usize, r.bytes)
            .with_context(|| format!("IQ route {i}"))?;
        verify(&maps, r.headers.as_ptr() as usize, r.header_bytes)
            .with_context(|| format!("header route {i}"))?;
        iq += r.bytes;
        headers += r.header_bytes;
    }
    ensure!(iq > 0 && headers > 0, "no host rings");
    Ok(
        json!({"writable_prefault_before_admission":true,"header_layout":"separate_contiguous_cpu_array",
        "headers_locked":true,"iq_locked":true,"iq_resident":true,"lock_method":"mlock",
        "verification":"proc_self_smaps_after_cuda_registration","iq_locked_bytes":iq.to_string(),
        "iq_resident_bytes":iq.to_string(),"header_locked_bytes":headers.to_string()}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn verifies_merged_split_and_partial_regions() {
        let text="1000-3000 rw-p\nRss: 8 kB\nLocked: 8 kB\nVmFlags: rd wr lo\n3000-4000 rw-p\nRss: 4 kB\nLocked: 4 kB\nVmFlags: rd lo";
        let v = mappings(text).unwrap();
        verify(&v, 0x2000, 0x1800).unwrap();
        assert!(verify(&v, 0x2000, 0x2001).is_err());
        for wrong in ["Locked: 4", "Rss: 4", "rd lo", "3000-4000"] {
            let partial = mappings(&text.replace(
                wrong,
                if wrong.contains('-') {
                    "3400-4000"
                } else {
                    "Other: 0"
                },
            ))
            .unwrap();
            assert!(verify(&partial, 0x1000, 0x3000).is_err());
        }
    }
    #[test]
    fn explicit_locks_are_required_for_both_ranges() {
        let ring = Ring::new(4).unwrap();
        assert!(verify_host_pages(std::iter::once(&ring)).is_err());
        ring.prepare_host_pages().unwrap();
        let evidence = verify_host_pages(std::iter::once(&ring)).unwrap();
        assert_eq!(evidence["iq_locked_bytes"], ring.bytes.to_string());
        unsafe { assert_eq!(libc::munlock(ring.base.as_ptr().cast(), ring.bytes), 0) };
        assert!(verify_host_pages(std::iter::once(&ring)).is_err());
    }
}
