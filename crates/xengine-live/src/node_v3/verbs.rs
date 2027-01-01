// Verbs owns the NIC side of each cell until its successful completion.
// Reassembly then transfers ownership to the logical ring or recycles it.
use super::*;
use crate::net::{Ring, CELL};
use std::ffi::{c_void, CString};
use xengine_config::node::Route;
use xengine_xdp::packet_mmap::PacketMmapStats;

#[derive(Clone, Copy, Default)]
#[repr(C)]
struct Completion {
    route: u32,
    id: u32,
    len: u32,
}
unsafe extern "C" {
    fn raw_open(device: *const libc::c_char, n: u32) -> *mut c_void;
    fn raw_add(s: *mut c_void, i: u32, p: *mut c_void, n: usize, off: u32) -> i32;
    fn raw_flow(s: *mut c_void, i: u32, src: u32, dst: u32, sp: u32, dp: u32) -> i32;
    fn raw_post(s: *mut c_void, i: u32, ids: *const u32, n: u32) -> i32;
    fn raw_poll(s: *mut c_void, out: *mut Completion) -> i32;
    fn raw_wait(s: *mut c_void) -> i32;
    fn raw_park(s:*mut c_void)->i32;
    fn raw_ready(s:*mut c_void,i:u32)->i32;
    fn raw_close(s: *mut c_void);
}
fn check(rc: i32) -> Result<()> {
    if rc != 0 {
        return Err(std::io::Error::from_raw_os_error(rc).into());
    }
    Ok(())
}
struct Lane {
    route: Route,
    ring: Arc<Ring>,
    posted: usize,
    low: usize,
    packets: u64,
    prior: u64,
    at: Instant,
}
pub(super) struct Raw {
    handle: *mut c_void,
    lanes: Vec<Lane>,
    active: bool,
    last: Instant,
}
// Exclusive ownership moves between the idle cache and a pinned RX worker. No concurrent CQ access.
unsafe impl Send for Raw {}
impl Drop for Raw {
    fn drop(&mut self) {
        unsafe { raw_close(self.handle) }
    }
}
impl Raw {
    pub(super) fn park(mut self)->Result<Self>{
        check(unsafe { raw_park(self.handle) }).context("quiesce RAW_PACKET queues")?;
        self.active=false;
        Ok(self)
    }
    pub(super) fn resume(mut self,rings:&mapped::Rings,indices:&[usize])->Result<Socket>{
        ensure!(self.lanes.len()==indices.len() && !self.active,"invalid parked reader");
        for (i,(lane,index)) in self.lanes.iter_mut().zip(indices).enumerate(){
            let r=&rings[*index];
            ensure!(Arc::ptr_eq(&lane.ring,&r.ring),"DMA binding changed");
            lane.route=r.route.clone();
            lane.posted=0; lane.low=8192; lane.packets=0; lane.prior=0; lane.at=Instant::now();
            check(unsafe {raw_ready(self.handle,i as u32)})?;
        }
        self.last=Instant::now();
        self.fill()?;
        Ok(Socket::Verbs(self))
    }
    fn fill(&mut self) -> Result<()> {
        for (i, l) in self.lanes.iter_mut().enumerate() {
            let pool = l.ring.pool.as_ref().unwrap();
            while l.posted < 8192 {
                let mut ids = [0; 64];
                let n = (8192 - l.posted).min(64);
                for id in &mut ids[..n] {
                    *id = pool.free.try_recv().context("DMA pool exhausted")?;
                }
                check(unsafe { raw_post(self.handle, i as u32, ids.as_ptr(), n as u32) })
                    .context("post receive")?;
                l.posted += n;
            }
        }
        Ok(())
    }
    fn drain(&mut self, mut cb: impl FnMut(&[u8], Option<(&Route,usize)>) -> Result<bool>) -> Result<usize> {
        if !self.active {
            return Ok(0);
        }
        let mut batch = [Completion::default(); 64];
        let n = unsafe { raw_poll(self.handle, batch.as_mut_ptr()) };
        ensure!(n >= 0, "verbs CQ or device error {n}");
        if n == 0 {
            return Ok(0);
        }
        self.last = Instant::now();
        for wc in &batch[..n as usize] {
            let l = self.lanes.get_mut(wc.route as usize).context("invalid completion route")?;
            let pool = l.ring.pool.as_ref().unwrap();
            ensure!(
                (wc.id as usize) < pool.packets && wc.len as usize + pool.offset <= CELL,
                "invalid RAW_PACKET completion length {}",
                wc.len
            );
            l.posted -= 1;
            l.low = l.low.min(l.posted);
            l.packets += 1;
            let wire = unsafe {
                std::slice::from_raw_parts(
                    (pool.base + wc.id as usize * CELL + pool.offset) as *const u8,
                    wc.len as usize,
                )
            };
            // A rejected frame never reached Reorder, which otherwise owns the cell.
            if !cb(wire,Some((&l.route,768+8192-pool.offset)))? { pool.release(wc.id); }
        }
        self.fill()?;
        Ok(n as usize)
    }
}
pub(super) enum Socket {
    Kernel(PacketMmapRx),
    Verbs(Raw),
}
impl Socket {
    pub fn open(interface: &str, rings: &mapped::Rings, indices: Vec<usize>) -> Result<Self> {
        let dev = std::fs::read_dir(format!("/sys/class/net/{interface}/device/infiniband"))?
            .collect::<std::io::Result<Vec<_>>>()?;
        ensure!(dev.len() == 1, "ambiguous RDMA device for {interface}");
        let name = CString::new(dev[0].file_name().as_encoded_bytes())?;
        let handle = unsafe { raw_open(name.as_ptr(), indices.len() as u32) };
        ensure!(!handle.is_null(), "cannot create verbs CQ on {interface}");
        let mut raw = Raw {
            handle,
            lanes: vec![],
            active: false,
            last: Instant::now(),
        };
        for (i, index) in indices.into_iter().enumerate() {
            let r = &rings[index];
            let p = r.ring.pool.as_ref().unwrap();
            raw.lanes.push(Lane {
                ring: r.ring.clone(),
                route: r.route.clone(),
                posted: 0,
                low: 8192,
                packets: 0,
                prior: 0,
                at: Instant::now(),
            });
            check(unsafe {
                raw_add(
                    handle,
                    i as u32,
                    p.base as *mut c_void,
                    p.packets * CELL,
                    p.offset as u32,
                )
            })
            .context("register RX memory and RAW_PACKET QP")?;
        }
        raw.fill()?;
        Ok(Self::Verbs(raw))
    }
    pub fn enable_selected(&mut self, ports: &[u16]) -> Result<()> {
        match self {
            Self::Kernel(k) => k.enable_selected(ports),
            Self::Verbs(v) => {
                for (i, l) in v.lanes.iter().enumerate() {
                    let r = &l.route;
                    check(unsafe {
                        raw_flow(
                            v.handle,
                            i as u32,
                            r.source_ip.into(),
                            r.destination_ip.into(),
                            r.source_port.into(),
                            r.destination_port.into(),
                        )
                    })
                    .context("SPEC steering")?;
                }
                v.active = true;
                Ok(())
            }
        }
    }
    pub fn drain_available(&mut self, mut cb: impl FnMut(&[u8], Option<(&Route,usize)>) -> Result<bool>) -> Result<usize> {
        match self {
            Self::Kernel(k) => k.drain_available(|wire|cb(wire,None).map(|_|())),
            Self::Verbs(v) => v.drain(cb),
        }
    }
    pub fn statistics(&self) -> Result<PacketMmapStats> {
        match self {
            Self::Kernel(k) => k.statistics(),
            Self::Verbs(_) => Ok(PacketMmapStats::default()),
        }
    }
    pub fn wait(&self) -> Result<()> {
        match self {
            Self::Kernel(k) => {
                k.wait_readable(1)?;
            }
            Self::Verbs(v) if v.last.elapsed() > Duration::from_micros(25) => {
                ensure!(unsafe { raw_wait(v.handle) } == 0, "verbs wait failed")
            }
            _ => std::hint::spin_loop(),
        }
        Ok(())
    }
    pub fn report(&mut self, view: &Arc<Mutex<View>>) {
        if let Self::Verbs(v) = self {
            let mut state = view.lock();
            for l in &mut v.lanes {
                let pps =
                    ((l.packets - l.prior) as f64 / l.at.elapsed().as_secs_f64()).round() as u64;
                l.prior = l.packets;
                l.at = Instant::now();
                let id = format!("{}-{}", l.route.board_id, l.route.block_index);
                state.verbs[&id] = json!({"pps":pps,"packets":l.packets.to_string(),"posted":l.posted,"low":l.low,
                    "free":l.ring.pool.as_ref().unwrap().free.len(),"queued":l.ring.packet_depth(l.ring.len())});
            }
        }
    }
}
