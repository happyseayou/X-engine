//! Build an offline, node-local observation package. No access to Hub state.
use super::offline::{check_link, file_json, verify_template};
use anyhow::{ensure, Context, Result};
use clap::Parser;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::{BufWriter, Write},
    path::{Path, PathBuf},
};
use xengine_config::node::{decimal, Contract};
use xengine_output::{
    node_pipeline::ValidRun,
    observation::{self, Row},
    visibility::uuid_bytes,
};

#[derive(Parser)]
#[command(
    name = "bgcal bundle",
    about = "Verify and index sealed raw files of one observation on one X node"
)]
struct Args {
    /// Repeat for each recording.
    #[arg(long, required = true)]
    raw: Vec<PathBuf>,
    #[arg(long)]
    root: PathBuf,
    /// New directory. observation.json is written last, after verification.
    #[arg(long)]
    output: PathBuf,
    /// Also include a template measured before or after this set of recordings.
    #[arg(long)]
    template_id: Vec<String>,
    /// Copy instead of hard-linking sealed raw files, e.g. across filesystems.
    #[arg(long)]
    copy_raw: bool,
}

pub fn run() -> Result<()> {
    let a = Args::parse_from(std::env::args_os().skip(1));
    println!(
        "{}",
        export(&a.raw, &a.root, &a.output, &a.template_id, a.copy_raw)?
    );
    Ok(())
}

#[derive(Default)]
struct Timeline {
    last: Option<(u64, u64, Value)>,
    intervals: usize,
    flagged_cells: u64,
    missing_cells: u64,
    cells: u64,
}
impl Timeline {
    fn flush(&mut self, out: &mut impl Write) -> Result<()> {
        if let Some((start, end, mut value)) = self.last.take() {
            value["start_sample0"] = json!(start.to_string());
            value["end_sample0"] = json!(end.to_string());
            writeln!(out, "{value}")?;
            self.intervals += 1;
        }
        Ok(())
    }

    fn row(&mut self, c: &Contract, row: &Row, out: &mut impl Write) -> Result<()> {
        let phase = &row.provenance["visibility_phase_center"];
        let runs: Vec<ValidRun> = serde_json::from_value(row.provenance["valid_runs"].clone())?;
        let mut edges = BTreeSet::from([row.start, row.end]);
        let mut blocks = BTreeMap::<u16, Vec<_>>::new();
        let expected_blocks = c.bins().len() / 256;
        self.cells += row.count.len() as u64;
        self.missing_cells += row.count.iter().filter(|n| **n == 0).count() as u64;
        self.flagged_cells += row.flags.iter().filter(|f| **f != 0).count() as u64;
        for r in &runs {
            let a = decimal(&r.first_sample0)?;
            let b = r
                .spectra
                .checked_mul(c.spectrum_stride())
                .and_then(|dt| a.checked_add(dt))
                .context("run overflow")?
                .min(row.end);
            ensure!(a >= row.start && b > a, "invalid run interval");
            edges.extend([a, b]);
            blocks.entry(r.block).or_default().push((a, b, r));
        }
        for group in blocks.values_mut() {
            group.sort_by_key(|r| std::cmp::Reverse(r.0));
        }
        let edges: Vec<_> = edges.into_iter().collect();
        for w in edges.windows(2) {
            let mut revisions = BTreeSet::new();
            let mut covered = blocks.len() == expected_blocks;
            let mut by_board = BTreeMap::<String, BTreeSet<String>>::new();
            for group in blocks.values_mut() {
                while group.last().is_some_and(|r| r.1 <= w[0]) {
                    group.pop();
                }
                let Some(&(_, _, r)) = group.last().filter(|r| r.0 <= w[0] && r.1 >= w[1]) else {
                    covered = false;
                    continue;
                };
                covered &=
                    r.valid_inputs.iter().all(|v| *v != 0) && r.flags.iter().all(|v| *v == 0);
                for (i, board) in c.boards.iter().enumerate() {
                    let Some(ctx) = r.contexts.get(i).and_then(Option::as_ref) else {
                        covered = false;
                        continue;
                    };
                    if r.packet_correction_flags.get(i) != Some(&Some(1))
                        || ctx.correction_id == 0
                        || !c.inputs.iter().enumerate().any(|(k, input)| {
                            input.board_id == board.board_id && r.valid_inputs[k] != 0
                        })
                    {
                        covered = false;
                        continue;
                    }
                    let rev = ctx.model_tag.to_string();
                    revisions.insert(rev.clone());
                    by_board
                        .entry(board.board_id.to_string())
                        .or_default()
                        .insert(rev);
                }
            }
            let status = if revisions.len() > 1 {
                "MIXED"
            } else if !covered || revisions.is_empty() {
                "INCOMPLETE"
            } else if !phase["revision_id"].is_string() {
                "UNKNOWN"
            } else if revisions
                .first()
                .is_some_and(|v| Some(v.as_str()) == phase["revision_id"].as_str())
            {
                "MATCHED"
            } else {
                "MISMATCH"
            };
            let value = json!({"recording_id":c.observation_id,"node_id":c.node_id,
                "loaded_phase_center":phase,"actual_revisions":revisions,"actual_by_board":by_board,
                "status":status,"physical_pointing":"unknown"});
            if let Some((_, end, prior)) = self.last.as_mut() {
                if *end == w[0] && *prior == value {
                    *end = w[1];
                    continue;
                }
            }
            self.flush(out)?;
            self.last = Some((w[0], w[1], value));
        }
        Ok(())
    }
}

pub(crate) fn export(
    raw: &[PathBuf],
    root: &Path,
    dir: &Path,
    extras: &[String],
    copy: bool,
) -> Result<Value> {
    ensure!(!raw.is_empty(), "raw files required");
    fs::create_dir(dir)?;
    for sub in ["raw", "templates", "validation"] {
        fs::create_dir(dir.join(sub))?;
    }
    let mut timeline = BufWriter::new(fs::File::create_new(dir.join("targets.jsonl"))?);
    let mut identity = None;
    let mut recordings = Vec::new();
    let mut templates = BTreeMap::<String, Value>::new();
    let mut missing = BTreeSet::new();
    for path in raw {
        let f = hdf5::File::open(path)?;
        let c: Contract = serde_json::from_value(file_json(&f, "observation/contract")?)?;
        check_link(&c)?;
        uuid_bytes(&c.observation_id)?;
        let current = json!({"observation_id":c.science["receiver_observation_id"],"receiver_session_id":c.science["receiver_session_id"],
            "node_id":c.node_id,"owner_generation":c.owner_generation,"instance_id":c.instance_id,"topology_revision":c.science["topology_revision"]});
        ensure!(
            *identity.get_or_insert(current.clone()) == current,
            "mixed observations, receivers or nodes"
        );
        let file = format!("raw/{}.h5", c.observation_id);
        let dest = dir.join(&file);
        ensure!(!dest.exists(), "duplicate recording");
        if copy {
            fs::copy(path, &dest)?;
        } else {
            fs::hard_link(fs::canonicalize(path)?, &dest)
                .context("raw hard link failed; use --copy-raw across filesystems")?;
        }
        let mut t = Timeline::default();
        let review =
            observation::review_rows(&dest, |contract, row| t.row(contract, row, &mut timeline))?;
        t.flush(&mut timeline)?;
        let link = &c.science["metadata"]["calibration"];
        let reference = &link["reference"];
        let bound = reference["template_id"].as_str();
        for tid in bound.into_iter().chain(extras.iter().map(String::as_str)) {
            uuid_bytes(tid)?;
            if !templates.contains_key(tid) {
                // Loss of the optional reference must not prevent extraction
                // of a verified raw timeline. Corruption still fails review.
                if bound == Some(tid)
                    && !extras.iter().any(|extra| extra == tid)
                    && (!root.join(format!("templates/{tid}.json")).try_exists()?
                        || !root.join(format!("validation/{tid}.json")).try_exists()?)
                {
                    missing.insert(tid.to_owned());
                    continue;
                }
                let (wrapper, report, _) = verify_template(root, tid, &c)?;
                let r = &wrapper["template"]["reference"];
                templates.insert(tid.to_string(),json!({"template_sha256":wrapper["sha256"],"validation_sha256":report["validation_sha256"],
                    "manifest_sha256":report["manifest_sha256"],"validation_passed":report["passed"],"start_sample0":r["start_sample0"],
                    "validation_end_sample0":r["validation_end_sample0"],"inspection_only":r["inspection_only"]}));
                super::atomic_json(&dir.join(format!("templates/{tid}.json")), &wrapper)?;
                super::atomic_json(&dir.join(format!("validation/{tid}.json")), &report)?;
            }
            if bound == Some(tid) {
                for k in [
                    "template_sha256",
                    "validation_sha256",
                    "manifest_sha256",
                    "validation_passed",
                ] {
                    ensure!(
                        templates[tid][k] == reference[k],
                        "bound template receipt differs"
                    );
                }
            }
        }
        let result = file_json(&f, "observation/result")?;
        recordings.push(json!({"recording_id":c.observation_id,"raw":file,
            "raw_seal":hex::encode(f.dataset("integrity/seal")?.read_raw::<u8>()?),
            "start_sample0":c.start_sample0,"end_sample0":result["end_sample0"],"deadline_sample0":c.end_sample0,
            "reason":result["reason"],"review":review,"calibration":link,"background_applied":false,
            "target_intervals":t.intervals,"quality":{"cells":t.cells.to_string(),
            "flagged_cells":t.flagged_cells.to_string(),"zero_count_cells":t.missing_cells.to_string(),"science_qualification":"not_assessed"}}));
    }
    timeline.flush()?;
    timeline.get_ref().sync_all()?;
    let mut index = identity.unwrap();
    index["schema"] = json!("bgcal.observation.v1");
    index["recordings"] = json!(recordings);
    index["templates"] = json!(templates);
    index["missing_templates"] = json!(missing);
    index["targets"] = json!("targets.jsonl");
    index["science_qualification"] = json!("not_assessed");
    super::atomic_json(&dir.join("observation.json"), &index)?;
    Ok(index)
}
