//! Aggregate the accepted time grid. Never sum identical FIR/FFT masks across blocks.
use super::*;
use std::io::Write;

#[derive(Default)]
struct Lane {
    fir: u64,
    fft: u64,
    valid: u64,
    clips: Vec<u64>,
}
#[derive(Default)]
pub(super) struct Interval {
    node: String,
    center: f64,
    rate: u32,
    first: u64,
    end: u64,
    expected: u64,
    blocks: Vec<u16>,
    received: Vec<u64>,
    seen: Vec<u64>,
    lanes: Vec<(u32, u16, u8, usize, Lane)>,
}
impl Interval {
    pub(super) fn add(
        &mut self,
        c: &Contract,
        rings: &mapped::Rings,
        first: u64,
        n: usize,
        headers: &[Option<Header>],
    ) {
        let boards = c.boards.len();
        if self.expected == 0 {
            self.node = c.node_id.clone();
            self.center = c.center_hz;
            self.rate = c.sample_rate_hz;
            self.first = first;
            self.blocks = rings
                .iter()
                .step_by(boards)
                .map(|r| r.route.block_index)
                .collect();
            self.received = vec![0; headers.len()];
            self.seen = vec![0; boards];
            self.lanes = c
                .inputs
                .iter()
                .map(|i| {
                    (
                        i.id,
                        i.board_id,
                        i.board_input,
                        c.boards
                            .iter()
                            .position(|b| b.board_id == i.board_id)
                            .unwrap(),
                        Lane {
                            clips: vec![0; self.blocks.len()],
                            ..Default::default()
                        },
                    )
                })
                .collect();
        }
        let n = n as u64;
        self.expected += n;
        self.end = first + n * c.spectrum_stride();
        for (total, h) in self.received.iter_mut().zip(headers) {
            if h.is_some() {
                *total += n;
            }
        }
        for b in 0..boards {
            let Some(h) = headers[b..].iter().step_by(boards).flatten().next() else {
                continue;
            };
            self.seen[b] += n;
            let [fir, fft, _] = h.quality_masks();
            for (_, _, adc, _, lane) in self.lanes.iter_mut().filter(|x| x.3 == b) {
                let bit = 1 << *adc;
                if fir & bit != 0 {
                    lane.fir += n;
                }
                if fft & bit != 0 {
                    lane.fft += n;
                }
                for (j, slot) in headers[b..].iter().step_by(boards).enumerate() {
                    if let Some(slot) = slot {
                        if slot.quant_clip_mask & bit != 0 {
                            lane.clips[j] += n;
                        }
                        if slot.input_valid(*adc) {
                            lane.valid += n;
                        }
                    }
                }
            }
        }
    }

    pub(super) fn publish(self, dir: &Path, id: &str, now: u128, view: &Arc<Mutex<View>>) {
        if self.expected == 0 {
            return;
        }
        let boards = self.seen.len();
        let ratio = |n: u64, d: u64| (d != 0).then(|| n as f64 / d as f64);
        let total = self.expected * self.blocks.len() as u64;
        let received: Vec<_> = (0..boards)
            .map(|b| {
                self.received[b..]
                    .iter()
                    .step_by(boards)
                    .copied()
                    .collect::<Vec<_>>()
            })
            .collect();
        let inputs=self.lanes.iter().map(|(input,board,adc,b,l)|{
            let count=received[*b].iter().sum::<u64>();
            let clipped=l.clips.iter().sum::<u64>();
            json!({"input":input,"board":board,"adc":adc,"seen":self.seen[*b],"fir":l.fir,"fft":l.fft,
                "received":received[*b],"clips":l.clips,"valid":l.valid,
                "fir_rate":ratio(l.fir,self.seen[*b]),"fft_rate":ratio(l.fft,self.seen[*b]),
                "clip_rate":ratio(clipped,count),"missing_rate":ratio(total-count,total),"valid_rate":ratio(l.valid,total)})
        }).collect::<Vec<_>>();
        let mut item = json!({"schema":"xengine.signal-quality.v1","observation_id":id,"node_id":self.node,
            "unix_ms":now.to_string(),"first_sample0":self.first.to_string(),"end_sample0":self.end.to_string(),
            "center_hz":self.center,"sample_rate_hz":self.rate,"expected":self.expected,"blocks":self.blocks,"inputs":inputs});
        let result = (|| -> Result<()> {
            fs::create_dir_all(dir)?;
            let mut bytes = serde_json::to_vec(&item)?;
            bytes.push(b'\n');
            fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(dir.join("signal.jsonl"))?
                .write_all(&bytes)?;
            Ok(())
        })();
        if let Err(e) = result {
            item["write_error"] = json!(e.to_string());
        }
        view.lock().signal_latest = item;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn masks_deduplicate_and_missing_blocks_do_not_dilute_rates() {
        let (c, _) = super::super::tests::fixture(1, 2, 0, false);
        let rings = mapped::allocate(&c, 8192).unwrap();
        let mut h = Header::new(0, 0, 0);
        h.version = 8;
        h.spec_status_flags |= (1 << 27) | (1 << 19);
        let mut local = h;
        local.quant_clip_mask = 2;
        let mut x = Interval::default();
        x.add(&c, &rings, 0, 3, &[Some(h), Some(local)]);
        x.add(&c, &rings, 3 * c.spectrum_stride(), 2, &[None, Some(h)]);
        x.add(&c, &rings, 5 * c.spectrum_stride(), 1, &[None, None]);
        assert_eq!(x.expected, 6);
        assert_eq!(x.seen, [5]);
        assert_eq!(x.received, [3, 5]);
        assert_eq!(x.lanes[0].4.fft, 5);
        assert_eq!(x.lanes[1].4.clips, [0, 3]);
        let dir = std::env::temp_dir().join(format!(
            "signal-quality-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let view = Arc::new(Mutex::new(View::default()));
        x.publish(&dir, "rx", 1000, &view);
        let mut missing = Interval::default();
        missing.add(&c, &rings, 6 * c.spectrum_stride(), 1, &[None, None]);
        missing.publish(&dir, "rx", 2000, &view);
        let rows: Vec<Value> = fs::read_to_string(dir.join("signal.jsonl"))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["end_sample0"], rows[1]["first_sample0"]);
        assert_eq!(rows[0]["inputs"][0]["fft_rate"], 1.0);
        assert_eq!(rows[0]["inputs"][1]["clip_rate"], 0.375);
        assert_eq!(rows[0]["inputs"][1]["missing_rate"], 1.0 / 3.0);
        assert_eq!(rows[1]["inputs"][0]["fft_rate"], Value::Null);
        assert_eq!(rows[1]["inputs"][0]["missing_rate"], 1.0);
        assert_eq!(rows[1], view.lock().signal_latest);
        fs::remove_dir_all(dir).unwrap();
    }
}
