//! A receive-only UDP path cannot keep the switch source MAC table warm.
//! Announce only locally assigned route destinations on their actual ingress.
use super::*;
use std::ffi::CStr;
use std::os::fd::{FromRawFd, OwnedFd};

const PERIOD: Duration = Duration::from_secs(60);
type Port = (String, Ipv4Addr);

pub(super) fn ports(c: &Contract, ingresses: &[(String, BTreeSet<u16>)]) -> Vec<Port> {
    let mut ports = BTreeSet::new();
    for (interface, boards) in ingresses {
        for r in &c.routes {
            if r.node_id == c.node_id
                && boards.contains(&r.board_id)
                && !r.destination_ip.is_multicast()
                && !r.destination_ip.is_unspecified()
                && !r.destination_ip.is_broadcast()
                && !r.destination_ip.is_loopback()
            {
                ports.insert((interface.clone(), r.destination_ip));
            }
        }
    }
    ports.into_iter().collect()
}

fn local_link((name, ip): &Port) -> Result<(i32, [u8; 6])> {
    let mut head = std::ptr::null_mut();
    let mut local = false;
    let mut link = None;
    // getifaddrs owns both the names and the family-specific addresses until freeifaddrs.
    unsafe {
        if libc::getifaddrs(&mut head) != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let mut ptr = head;
        while !ptr.is_null() {
            let a = &*ptr;
            ptr = a.ifa_next;
            if a.ifa_addr.is_null()
                || a.ifa_flags & libc::IFF_UP as u32 == 0
                || CStr::from_ptr(a.ifa_name).to_bytes() != name.as_bytes()
            {
                continue;
            }
            match (*a.ifa_addr).sa_family as i32 {
                libc::AF_INET => {
                    let addr = &*a.ifa_addr.cast::<libc::sockaddr_in>();
                    local |= addr.sin_addr.s_addr.to_ne_bytes() == ip.octets();
                }
                libc::AF_PACKET => {
                    let addr = &*a.ifa_addr.cast::<libc::sockaddr_ll>();
                    if addr.sll_hatype == libc::ARPHRD_ETHER && addr.sll_halen == 6 {
                        let mut mac = [0; 6];
                        mac.copy_from_slice(&addr.sll_addr[..6]);
                        link = Some((addr.sll_ifindex, mac));
                    }
                }
                _ => {}
            }
        }
        libc::freeifaddrs(head);
    }
    ensure!(local, "{ip} is not assigned to active ingress {name}");
    link.context("missing Ethernet address")
}

fn announcement(mac: [u8; 6], ip: Ipv4Addr) -> [u8; 28] {
    let mut arp = [0; 28];
    arp[..8].copy_from_slice(&[0, 1, 8, 0, 6, 4, 0, 1]);
    arp[8..14].copy_from_slice(&mac);
    arp[14..18].copy_from_slice(&ip.octets());
    arp[24..].copy_from_slice(&ip.octets());
    arp
}

fn send(port: &Port) -> Result<String> {
    let (index, mac) = local_link(port)?;
    let arp = announcement(mac, port.1);
    // Protocol zero prevents capturing any ingress traffic. SOCK_DGRAM makes
    // Linux supply the Ethernet header from this interface, independent of routes.
    unsafe {
        let fd = libc::socket(
            libc::AF_PACKET,
            libc::SOCK_DGRAM | libc::SOCK_CLOEXEC | libc::SOCK_NONBLOCK,
            0,
        );
        if fd < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        let socket = OwnedFd::from_raw_fd(fd);
        let mut dest: libc::sockaddr_ll = std::mem::zeroed();
        dest.sll_family = libc::AF_PACKET as _;
        dest.sll_protocol = (libc::ETH_P_ARP as u16).to_be();
        dest.sll_ifindex = index;
        dest.sll_halen = 6;
        dest.sll_addr[..6].fill(255);
        let n = libc::sendto(
            socket.as_raw_fd(),
            arp.as_ptr().cast(),
            arp.len(),
            0,
            (&dest as *const libc::sockaddr_ll).cast(),
            std::mem::size_of_val(&dest) as _,
        );
        if n < 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        ensure!(n as usize == arp.len(), "incomplete ARP send");
    }
    Ok(mac
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<Vec<_>>()
        .join(":"))
}

pub(super) fn start(
    ports: Vec<Port>,
    view: Arc<Mutex<View>>,
    rx_stop: Arc<AtomicBool>,
    stop: Arc<AtomicBool>,
) -> Result<thread::JoinHandle<()>> {
    let mut rows=ports.iter().map(|(name,ip)|json!({"interface":name,"ip":ip,"interval_s":PERIOD.as_secs(),"sent":0,"errors":0})).collect::<Vec<_>>();
    let mut refresh = move || {
        for (row, port) in rows.iter_mut().zip(&ports) {
            match send(port) {
                Ok(mac) => {
                    row["mac"] = json!(mac);
                    row["sent"] = json!(row["sent"].as_u64().unwrap() + 1);
                    row["error"] = Value::Null;
                }
                Err(e) => {
                    if row["error"].is_null() {
                        eprintln!("MAC refresh {:?}: {e:#}", port);
                    }
                    row["errors"] = json!(row["errors"].as_u64().unwrap() + 1);
                    row["error"] = json!(e.to_string());
                }
            }
        }
        view.lock().mac_refresh = json!(rows);
    };
    refresh();
    Ok(thread::Builder::new()
        .name("x-mac-refresh".into())
        .spawn(move || {
            let mut next = Instant::now() + PERIOD;
            while !rx_stop.load(Ordering::Acquire) && !stop.load(Ordering::Acquire) {
                if Instant::now() >= next {
                    refresh();
                    next = Instant::now() + PERIOD;
                }
                thread::sleep(Duration::from_millis(100));
            }
        })?)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn announces_only_local_route_on_assigned_port() {
        let (mut c, _) = super::super::tests::fixture(2, 1, 0, true);
        let mut r = c.routes[0].clone();
        r.board_id = 1;
        r.destination_ip = Ipv4Addr::new(10, 1, 1, 1);
        let mut other = r.clone();
        other.node_id.push_str("-other");
        other.destination_ip = Ipv4Addr::new(10, 1, 1, 2);
        c.routes = vec![r.clone(), r.clone(), other];
        let p = ports(
            &c,
            &[
                ("unused".into(), BTreeSet::from([2])),
                ("data".into(), BTreeSet::from([1])),
            ],
        );
        assert_eq!(p, vec![("data".into(), r.destination_ip)]);
        assert!(local_link(&("lo".into(), r.destination_ip)).is_err());
        assert_eq!(
            announcement([2, 1, 2, 3, 4, 5], r.destination_ip),
            [
                0, 1, 8, 0, 6, 4, 0, 1, 2, 1, 2, 3, 4, 5, 10, 1, 1, 1, 0, 0, 0, 0, 0, 0, 10, 1, 1,
                1
            ]
        );
    }
}
