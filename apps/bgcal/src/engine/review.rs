use super::*;
use compute::ORIGIN;

// Only local exceptions carry extra diagnostics. Never send the whole grid to Hub.
pub(super) fn qualify(item: &mut Value, c: &Fit, model: C, min: u64, history: &[Fit; 4]) {
    let mut gains = vec![];
    let quarters = history
        .iter()
        .map(|fit| {
            let Some(k) = fit.upstream(1).map(|v| v.k) else {
                return Value::Null;
            };
            let gain = k.norm_sqr() - (k - model).norm_sqr();
            gains.push(gain);
            json!({"rows":fit.rows.to_string(),"raw":k,"residual":k-model,"gain":gain})
        })
        .collect::<Vec<_>>();
    item["quarters"] = json!(quarters);
    item["stable"] = json!(gains.len() >= 2 && gains.iter().all(|&v| v > 0.));
    item["eligible"] = json!(false);
    item["rows_c"] = json!(c.rows.to_string());
    let Some(k) = c.upstream(min).map(|v| v.k) else {
        return;
    };
    let rss = (c.yy - k.norm_sqr() * c.uu).max(0.);
    let se = (rss / c.uu / (c.rows - 1) as f64).sqrt();
    let error = (k - model).norm();
    let improvement = k.norm_sqr() - error * error;
    item["c"] = json!(k);
    item["prediction"] = json!(model);
    item["error"] = json!(error);
    item["se"] = json!(se);
    item["gain"] = json!(improvement);
    // Conservative screening for manual review only. No automatic acceptance.
    item["eligible"] = json!(
        model.norm_sqr() > 0.
            && item["supported"] == true
            && item["stable"] == true
            && improvement > 6. * model.norm() * se
            && error <= 6. * se + 1e-10 * model.norm()
    );
}
impl Engine {
    pub fn review(&mut self, body: &Value) -> Result<()> {
        ensure!(
            self.active
                && self.state == "ACTIVE"
                && self
                    .reference
                    .as_ref()
                    .is_some_and(|r| body["template_id"] == r.template_id),
            "inactive or stale template"
        );
        let mut changes = vec![None; self.bins.len() * self.pairs.len()];
        for d in body["decisions"]
            .as_array()
            .filter(|a| a.len() <= 4096)
            .context("invalid decisions")?
        {
            let pair: [usize; 2] = serde_json::from_value(d["pair"].clone())?;
            let p = self
                .pairs
                .binary_search(&pair)
                .ok()
                .context("unknown pair")?;
            let ch = self
                .bins
                .iter()
                .position(|&b| d["bin"] == b)
                .context("unknown channel")?;
            let slot = ch * self.pairs.len() + p;
            ensure!(changes[slot].is_none(), "duplicate decision");
            let accept = match d["action"].as_str() {
                Some("accept") => true,
                Some("keep") => false,
                _ => anyhow::bail!("unknown decision"),
            };
            if accept {
                ensure!(
                    self.cells.get(slot, ORIGIN).is_some_and(|c| c.passed
                        || (c.coefficients.k.norm_sqr() > 0.
                            && self
                                .model
                                .review
                                .get(&slot)
                                .is_some_and(|r| r["eligible"] == true))),
                    "no independently validated prediction for {pair:?} bin {}",
                    self.bins[ch]
                );
            }
            changes[slot] = Some(accept);
        }
        self.exclude(&body["fixed_spurs"])?;
        self.decisions = changes;
        self.review_revision = body["revision"].clone();
        Ok(())
    }
}
