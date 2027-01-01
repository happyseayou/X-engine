//! CPU preparation owns reservations; completed GPU work alone releases IQ.
use super::*;
use std::sync::atomic::AtomicU64;

pub(super) struct Prepared {
    pub batch: Batch,
    pub preparation: Duration,
    pub starts: Vec<u64>,
    pub release_through: Vec<u64>,
    pub preroll_discarded: u64,
    pub late_discarded: u64,
    pub group: Option<Group>,
}
pub(super) struct Group {
    pub parts:Vec<Batch>,
    pub slots:Option<Vec<u32>>,
}

pub(super) struct Stage {
    rx: Receiver<Prepared>,
    stop: Arc<AtomicBool>,
    draining: Arc<AtomicBool>,
    approvals: Arc<Mutex<approvals::PacketApprovals>>,
    error: Arc<Mutex<Option<String>>>,
    headers_ns: Arc<AtomicU64>,
    thread: Option<thread::JoinHandle<()>>,
}
impl Stage {
    pub fn start(c:Contract,rings:Rings,approved:approvals::PacketApprovals,
        config:Config,view:Arc<Mutex<View>>) -> Result<Self> {
        let cpu=config.prepare_cpu.context("streaming preparation CPU missing")?;
        let (tx,rx)=bounded(config.prepared_batches);
        let (ready_tx,ready_rx)=bounded(1);
        let stop=Arc::new(AtomicBool::new(false));
        let draining=Arc::new(AtomicBool::new(false));
        let approvals=Arc::new(Mutex::new(approved));
        let error=Arc::new(Mutex::new(None));
        let headers_ns=Arc::new(AtomicU64::new(0));
        let (s,d,a,e,h)=(stop.clone(),draining.clone(),approvals.clone(),error.clone(),headers_ns.clone());
        let thread=thread::Builder::new().name("x-prepare".into()).spawn(move || {
            let result=(|| -> Result<()> {
                let evidence=affinity::pin_prevalidated(cpu)?;
                view.lock().thread_affinity.insert("prepare".into(),evidence);
                ready_tx.send(Ok(())).ok();
                run(c,rings,config,&a,&s,&d,&tx,&h,&view)
            })();
            if let Err(err)=result {
                let message=format!("prepare: {err:#}");
                ready_tx.try_send(Err(message.clone())).ok();
                *e.lock()=Some(message.clone());fault(&view,&message);
            }
        })?;
        let stage=Self {rx,stop,draining,approvals,error,headers_ns,thread:Some(thread)};
        match ready_rx.recv_timeout(Duration::from_secs(5)) {
            Ok(Ok(()))=>Ok(stage),
            other=>bail!("CPU preparation startup failed: {other:?}"),
        }
    }
    pub fn update_approvals(&self,approved:&approvals::PacketApprovals) {
        *self.approvals.lock()=approved.clone();
    }
    pub fn receive(&self,draining:bool)->Result<Option<Prepared>> {
        if let Some(error)=self.error.lock().clone() {bail!("{error}");}
        if draining {
            self.draining.store(true,Ordering::Release);
            match self.rx.recv_timeout(Duration::from_secs(3)) {
                Ok(job)=>Ok(Some(job)),
                Err(crossbeam_channel::RecvTimeoutError::Disconnected)=>{
                    if let Some(error)=self.error.lock().clone() {bail!("{error}");}
                    Ok(None)
                }
                Err(_)=>bail!("prepared GPU queue failed to drain within bounded timeout"),
            }
        } else {
            match self.rx.try_recv() {
                Ok(job)=>Ok(Some(job)),
                Err(crossbeam_channel::TryRecvError::Empty)=>Ok(None),
                Err(crossbeam_channel::TryRecvError::Disconnected)=>{
                    if let Some(error)=self.error.lock().clone() {bail!("{error}");}
                    Ok(None)
                }
            }
        }
    }
    pub fn queued(&self)->usize {self.rx.len()}
    pub fn headers_ns(&self)->u64 {self.headers_ns.load(Ordering::Relaxed)}
}
impl Drop for Stage {
    fn drop(&mut self) {
        self.stop.store(true,Ordering::Release);
        if let Some(thread)=self.thread.take() {let _=thread.join();}
    }
}

fn deliver(mut job:Prepared,tx:&Sender<Prepared>,stop:&AtomicBool)->Result<bool> {
    loop {
        if stop.load(Ordering::Acquire) {return Ok(false);}
        match tx.send_timeout(job,Duration::from_millis(20)) {
            Ok(())=>return Ok(true),
            Err(crossbeam_channel::SendTimeoutError::Timeout(returned))=>job=returned,
            Err(_)=>bail!("GPU descriptor consumer disconnected"),
        }
    }
}

// Packet arrival anchors a conservative local deadline, never a new spectrum
// identity. It can close missing windows after the explicit lateness allowance;
// received IQ continues to use only its approved hardware sample0.
fn missing_deadline(high:u64,elapsed:Duration,lag:u64,end:u64)->u64 {
    let ticks=(elapsed.as_nanos().saturating_mul(320_000_000)/1_000_000_000)
        .min(u128::from(u64::MAX)) as u64;
    high.saturating_add(ticks).saturating_sub(lag).min(end)
}

fn run(c:Contract,rings:Rings,config:Config,approvals:&Mutex<approvals::PacketApprovals>,
    stop:&AtomicBool,draining:&AtomicBool,tx:&Sender<Prepared>,headers_ns:&AtomicU64,
    view:&Arc<Mutex<View>>) -> Result<()> {
    let origin=decimal(&c.start_sample0)?;
    let end=decimal(&c.end_sample0)?;
    let stride=if c.sample_rate_hz==320_000_000 {4096} else {8192};
    let lag=config.pipeline_lag_ms*320_000;
    let cells = c.bins().len() * c.pairs().len();
    let window_budget = (256 * 1024 * 1024 / (cells * 24).max(1)).max(1) as u64;
    let mut first=origin;
    let mut positions=rings.iter().map(|r|r.ring.consumer.load(Ordering::Acquire)).collect::<Vec<_>>();
    let mut tails=vec![None;rings.len()];
    let mut anchor:Option<(u64,Instant)>=None;
    let mut last_affinity=Instant::now();
    while !stop.load(Ordering::Acquire) && first<end {
        if last_affinity.elapsed()>=AFFINITY_CHECK_INTERVAL {
            let evidence=affinity::verify_current(config.prepare_cpu.unwrap())?;
            view.lock().thread_affinity.insert("prepare".into(),evidence);
            last_affinity=Instant::now();
        }
        if view.lock().state=="FAULT" {return Ok(());}
        let before=positions.clone();
        let began=Instant::now();
        for (position,r) in positions.iter_mut().zip(rings.iter()) {
            *position=r.prune_position(*position,first)?;
        }
        let discarded=positions.iter().zip(&before).map(|(a,b)|a-b).sum::<u64>();
        headers_ns.fetch_add(began.elapsed().as_nanos() as u64,Ordering::Relaxed);
        // Releasing preroll cannot wait for the future science origin. The
        // release message remains FIFO-ordered with every outstanding GPU lease.
        if discarded>0 {
            let batch=Batch {first,spectra:0,headers:vec![None;rings.len()],consumed:vec![0;rings.len()]};
            let job=Prepared {batch,preparation:Duration::ZERO,starts:positions.clone(),release_through:positions.clone(),
                preroll_discarded:if first==origin {discarded} else {0},
                late_discarded:if first==origin {0} else {discarded},group:None};
            if !deliver(job,tx,stop)? {return Ok(());}
        }
        for (tail,r) in tails.iter_mut().zip(rings.iter()) {
            let p=r.ring.producer.load(Ordering::Acquire);
            if p>0 {
                if let Some(header)=r.ring.header_at(p-1) {*tail=Some(r.common(header)?+stride);}
            }
        }
        let high=tails.iter().flatten().copied().max().unwrap_or(0);
        if high>0 && anchor.is_none_or(|(last,_)|high>last) {
            anchor=Some((high,Instant::now()));
        }
        let drain=draining.load(Ordering::Acquire);
        let all=tails.iter().all(Option::is_some);
        let slowest=if all {tails.iter().flatten().copied().min().unwrap_or(0)} else {0};
        // Every route gets the same data-time lateness allowance. A fast route
        // can close another only after that explicit bounded allowance.
        let deadline=if config.packet_loss_policy=="bounded_missing" {
            anchor.map(|(t,at)|missing_deadline(t,at.elapsed(),lag,end)).unwrap_or(0)
        } else {0};
        let until=end.min(if drain {high} else {slowest.max(high.saturating_sub(lag)).max(deadline)});
        if first>=until {
            if drain {return Ok(());}
            thread::sleep(Duration::from_micros(500));continue;
        }
        let interval_end=if c.integration_spectra.is_some() {end} else {origin+((first-origin)/BASE+1)*BASE};
        let output_budget=if c.integration_spectra.is_some(){let n={let v=view.lock();v.pending_integration.as_ref().map(|p|p.spectra).unwrap_or(v.integration_spectra).max(1)};window_budget.saturating_mul(n).min(config.gpu_batch as u64) as usize}else{config.gpu_batch};
        let maximum=output_budget.min(spectra_between(origin,first,interval_end,stride) as usize);
        let available=((until-first+stride-1)/stride) as usize;
        if !drain && available<maximum {
            thread::sleep(Duration::from_micros(500));continue;
        }
        let began=Instant::now();
        let starts=positions.clone();
        let group_first=first;
        let mut parts=Vec::new();let mut total=0;
        let approved=approvals.lock();
        while total<maximum {
            let part=select_batch_from(&rings,stride,&c,&approved,first,maximum-total,until,&BTreeSet::new(),&positions)?;
            if part.spectra==0 {break;}
            first+=part.spectra as u64*stride;total+=part.spectra;
            for (position,n) in positions.iter_mut().zip(&part.consumed) {*position+=*n as u64;}
            parts.push(part);
        }
        drop(approved);
        headers_ns.fetch_add(began.elapsed().as_nanos() as u64,Ordering::Relaxed);
        if total==0 {thread::yield_now();continue;}
        let slots=scatter(&parts,&rings,&starts,total)?;
        let batch=Batch {first:group_first,spectra:total,headers:parts[0].headers.clone(),
            consumed:positions.iter().zip(&starts).map(|(a,b)|(a-b) as usize).collect()};
        let job=Prepared {batch,preparation:began.elapsed(),starts,release_through:positions.clone(),preroll_discarded:0,late_discarded:0,
            group:Some(Group {parts,slots})};
        if !deliver(job,tx,stop)? {return Ok(());}
    }
    Ok(())
}

pub(super) fn scatter(parts:&[Batch],rings:&[RouteRing],starts:&[u64],total:usize)->Result<Option<Vec<u32>>> {
        let mut slots=None;
        // A context boundary with all routes valid still has contiguous IQ.
        // Retain every provenance fragment but avoid a per-frame scatter map.
        if parts.iter().any(|p| p.headers.iter().any(|h|
            h.is_some_and(|h| h.invalid_lanes()!=0) ||
            (parts.len()>1 && !h.is_some_and(|h|h.correction_valid())))) {
            ensure!(rings.iter().all(|r|r.ring.capacity()<1<<24),"scatter ring exceeds 24-bit slot");
            let mut map=vec![u32::MAX;total*rings.len()];
            let mut at=0;let mut cursor=starts.to_vec();
            for part in parts {
                for (i,r) in rings.iter().enumerate() {
                    if let Some(h)=part.headers[i].filter(|h|h.correction_valid()) {
                        // Low 24 bits address IQ. Upper byte excludes individual ADCs.
                        let mask=u32::from(h.invalid_lanes())<<24;
                        for t in 0..part.spectra {map[(at+t)*rings.len()+i]=mask | ((cursor[i]+t as u64)%r.ring.capacity() as u64) as u32;}
                    }
                    cursor[i]+=part.consumed[i] as u64;
                }
                at+=part.spectra;
            }
            slots=Some(map);
        }
        Ok(slots)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node_v3::tests::{fixture,packet};

    #[test]
    fn silence_closes_only_expired_windows_without_relabelling_iq() {
        let high=3_200_000_000;let lag=320_000_000;
        assert_eq!(missing_deadline(high,Duration::from_millis(500),lag,u64::MAX),high-160_000_000);
        assert_eq!(missing_deadline(high,Duration::from_secs(2),lag,u64::MAX),high+320_000_000);
        assert_eq!(missing_deadline(high,Duration::from_secs(20),lag,high+640_000_000),high+640_000_000);
    }

    fn setup()->(Contract,Rings,Vec<Approval>,Config,Arc<Mutex<View>>) {
        let (mut c,a)=fixture(2,1,0,false);
        c.end_sample0=(3416+8*4096).to_string();
        let rings=allocate(&c,8192).unwrap();
        let config=Config {prepare_cpu:Some(affinity::current_mask().unwrap()[0]),gpu_batch:4,prepared_batches:1,..Config::default()};
        let view=Arc::new(Mutex::new(View::default()));view.lock().state="RECEIVING".into();
        (c,rings,a,config,view)
    }
    #[test]
    fn prepared_missing_and_invalid_frames_keep_the_exact_grid_and_gpu_ownership() {
        let (c,rings,a,config,view)=setup();
        for (route,r) in rings.iter().enumerate() {
            for t in 0..8 {
                if route==1 && t==2 {continue;}
                let p=packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416+t*4096);
                let (mut h,payload)=Header::decode_datagram(&p.bytes).unwrap();
                if h.board_id==1 && t==5 {h.correction_flags=2;}
                r.ring.push(h,payload).unwrap();
            }
        }
        let stage=Stage::start(c.clone(),rings.clone(),approvals::PacketApprovals::new(&c,&a).unwrap(),config,view).unwrap();
        let mut times=Vec::new();let mut jointly_valid=0;let mut jobs=0;
        while let Some(job)=stage.receive(true).unwrap() {
            jobs+=1;
            for (r,start) in rings.iter().zip(&job.starts) {
                assert!(r.ring.consumer.load(Ordering::Acquire)<=*start);
            }
            for part in &job.group.as_ref().unwrap().parts {for t in 0..part.spectra {
                times.push(part.first+t as u64*4096);
                if part.headers.iter().all(|h|h.is_some_and(|h|h.correction_valid())) {jointly_valid+=1;}
            }
            }
            for (r,release) in rings.iter().zip(&job.release_through) {r.ring.release_through(*release).unwrap();}
        }
        assert_eq!(times,(0..8).map(|t|3416+t*4096).collect::<Vec<_>>());
        assert_eq!(jointly_valid,6);
        assert_eq!(jobs,2,"holes must remain inside the two four-spectrum GPU jobs");
        assert!(rings.iter().all(|r|r.ring.len()==0));
    }
    #[test]
    fn rejected_model_group_is_one_packet_and_resumes_on_the_exact_grid() {
        for format in 0..=2 {
            let (c,_,mut a,mut config,view)=setup();
            for b in &mut a {
                b.payload_format=format;
                if format!=0 {b.scale_id=0x76543210;b.scale_mode=0x101;}
            }
            let width=1usize<<format;
            let mut rings=allocate_native(&c,8192,&a).unwrap();
            let stats=view.lock().anomalies.clone();
            config.gpu_batch=3;
            for (i,r) in Arc::get_mut(&mut rings).unwrap().iter_mut().enumerate() {
                r.anomalies=Some(stats.clone());
                for t in (0..8).step_by(width) {
                    let p=packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416+t as u64*4096);
                    let (mut h,payload)=Header::decode_datagram(&p.bytes).unwrap();
                    h.payload_format=format;
                    h.time_count=width as u16;
                    h.product_id+=format;
                    h.scale_id=a[0].scale_id;h.scale_mode=a[0].scale_mode;
                    let headers=(0..width).map(|k|{
                        let mut slot=h;slot.sample0+=k as u64*4096;slot.time_index=k as u16;
                        if i==0 && t+k==3 {slot.effective_sample0=slot.sample0+4096;}
                        slot
                    }).collect::<Vec<_>>();
                    r.ring.try_group(&headers,payload).unwrap();
                }
            }
            let stage=Stage::start(c.clone(),rings.clone(),approvals::PacketApprovals::new(&c,&a).unwrap(),config,view).unwrap();
            let mut samples=0;
            while let Some(job)=stage.receive(true).unwrap() {
                let group=job.group.as_ref().unwrap();
                let mut index=0;
                for part in &group.parts {
                    for _ in 0..part.spectra {
                        let missing=(4-width..4).contains(&samples);
                        assert_eq!(part.headers[0].is_none(),missing);
                        assert!(part.headers[1..].iter().all(Option::is_some));
                        if let Some(slots)=&group.slots {
                            assert_eq!(slots[index*rings.len()],if missing {u32::MAX} else {samples as u32});
                        }
                        samples+=1;index+=1;
                    }
                }
                for (r,end) in rings.iter().zip(job.release_through){r.ring.release_through(end).unwrap();}
            }
            assert_eq!(samples,8);
            assert_eq!(stats.status()["total"],"1");
            assert!(stats.status()["last_warning"]["detail"].as_str().unwrap().contains("effective_sample0"));
            assert!(rings.iter().all(|r|r.ring.len()==0));
        }
    }

    #[test]
    fn dropping_a_full_prepared_queue_joins_the_waiting_worker() {
        let (c,rings,a,mut config,view)=setup();config.gpu_batch=1;
        for r in rings.iter() {
            for t in 0..8 {
                let p=packet(&c,&a[r.route.board_id as usize],r.route.block_index,3416+t*4096);
                let (h,payload)=Header::decode_datagram(&p.bytes).unwrap();r.ring.push(h,payload).unwrap();
            }
        }
        let stage=Stage::start(c.clone(),rings.clone(),approvals::PacketApprovals::new(&c,&a).unwrap(),config,view).unwrap();
        let deadline=Instant::now()+Duration::from_secs(3);
        while stage.queued()==0 {assert!(Instant::now()<deadline);thread::sleep(Duration::from_millis(1));}
        assert!(rings.iter().all(|r|r.ring.consumer.load(Ordering::Acquire)==0));
        let began=Instant::now();drop(stage);assert!(began.elapsed()<Duration::from_secs(2));
    }
}
