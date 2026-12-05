//! Bounded rolling coverage per frequency block and baseline, after exact row
//! coverage validation. A global packet average must not hide a failed route.
use super::*;
use std::collections::VecDeque;

pub(super) struct Coverage {
    blocks:usize,
    pairs:usize,
    window:usize,
    minimum:f64,
    expected:u64,
    counts:Vec<u64>,
    rows:VecDeque<(u64,Vec<u64>)>,
}
impl Coverage {
    pub fn new(blocks:usize,pairs:usize,window:usize,minimum:f64)->Self {
        Self {blocks,pairs,window,minimum,expected:0,counts:vec![0;blocks*pairs],rows:VecDeque::new()}
    }
    pub fn observe_frames(&mut self,expected:u64,counts:Vec<u64>)->Result<Value> {
        ensure!(counts.len()==self.counts.len(),"coverage summary dimensions");
        self.expected+=expected;for (total,n) in self.counts.iter_mut().zip(&counts){*total+=*n;}
        self.rows.push_back((expected,counts));
        while self.rows.len()>4096 || self.rows.front().is_some_and(|(n,_)|self.expected.saturating_sub(*n)>=self.window as u64) {
            let (n,counts)=self.rows.pop_front().unwrap();self.expected-=n;for (total,n) in self.counts.iter_mut().zip(counts){*total-=n;}
        }
        let fraction=if self.expected==0{0.}else{self.counts.iter().min().copied().unwrap_or(0) as f64/self.expected as f64};
        let ready=self.expected>=self.window as u64;
        Ok(json!({"schema":"xengine.rolling-coverage.v2","covered_spectra":self.expected.to_string(),"target_spectra":self.window.to_string(),"window_ready":ready,"minimum_block_baseline_fraction":fraction,"coverage_alert":ready && fraction+1e-12<self.minimum,"state":if fraction<1.{"DEGRADED"}else{"COMPLETE"}}))
    }
    pub fn observe(&mut self,row:&Row)->Result<Value> {
        ensure!(row.count.len()==self.blocks*256*self.pairs,"rolling coverage shape");
        let expected=row.provenance["expected_spectra"].as_u64().context("row expected spectrum coverage")?;
        let counts=(0..self.blocks).flat_map(|b|row.count[b*256*self.pairs..b*256*self.pairs+self.pairs].iter().copied()).collect::<Vec<_>>();
        self.expected=self.expected.checked_add(expected).context("coverage total overflow")?;
        for (sum,n) in self.counts.iter_mut().zip(&counts) {*sum=sum.checked_add(*n).context("valid coverage overflow")?;}
        self.rows.push_back((expected,counts));
        if self.rows.len()>self.window {
            let (old,counts)=self.rows.pop_front().unwrap();self.expected-=old;
            for (sum,n) in self.counts.iter_mut().zip(counts) {*sum-=n;}
        }
        let worst=self.counts.iter().copied().min().unwrap_or(0);
        let fraction=if self.expected==0 {0.} else {worst as f64/self.expected as f64};
        let ready=self.rows.len()==self.window;
        Ok(json!({"schema":"xengine.rolling-coverage.v1","base_rows":self.rows.len(),"window_base_rows":self.window,
            "minimum_block_baseline_fraction":fraction,"minimum_required_fraction":self.minimum,"window_ready":ready,
            "coverage_alert":ready && fraction+1e-12<self.minimum,"policy":"continue_with_explicit_missing",
            "state":if fraction<1. {"DEGRADED"} else {"COMPLETE"},"strict_acquisition_flags_preserved":true}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn row(first:u64,second:u64)->Row {
        let mut count=vec![100;256*3];
        for c in count.chunks_exact_mut(3) {c[0]=first;c[1]=second;}
        Row {start:0,end:BASE,dump_index:0,sum:vec![0;256*3*2],count,
            flags:vec![xengine_core::node::MISSING;256*3],provenance:json!({"expected_spectra":100})}
    }
    #[test]
    fn localized_persistent_loss_is_not_hidden_by_other_baselines_or_blocks() {
        let mut q=Coverage::new(1,3,3,0.99);
        q.observe(&row(98,100)).unwrap();q.observe(&row(98,100)).unwrap();
        assert_eq!(q.observe(&row(98,100)).unwrap()["coverage_alert"],true);
    }
    #[test]
    fn isolated_loss_preserves_flags_and_expires_from_the_rolling_window() {
        let mut q=Coverage::new(1,3,3,0.99);let r=row(99,100);
        let v=q.observe(&r).unwrap();assert_eq!(v["state"],"DEGRADED");
        assert!(r.flags.iter().all(|v|*v==xengine_core::node::MISSING));
        for _ in 0..3 {q.observe(&row(100,100)).unwrap();}
        assert_eq!(q.observe(&row(100,100)).unwrap()["minimum_block_baseline_fraction"],1.);
    }
}
