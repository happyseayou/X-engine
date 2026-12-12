//! Same-window bgcal display: corrected cross cells and untouched auto power.
use super::{bounded, read_catalog, Selection, Shared};
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

pub(super) async fn frame(s: &Shared, selection: &Selection) -> Result<Value> {
    let target=selection.spectrum_target.unwrap_or_else(||selection.targets.split(',').find_map(|v|v.parse().ok()).unwrap_or(selection.reference));
    let mut query=vec![("reference",selection.reference.to_string()),("targets",selection.targets.clone()),("bin",selection.bin.unwrap_or(3164).to_string()),("spectrum_target",target.to_string())];
    for (name,value) in [("from",selection.from),("to",selection.to)] {if let Some(value)=value {query.push((name,value.to_string()));}}
    let response=s.client.get("http://127.0.0.1:50083/api/bgcal/v1/display").query(&query).timeout(Duration::from_secs(2)).send().await?;
    if response.status()==reqwest::StatusCode::CONFLICT {
        anyhow::bail!("尚无可用背景数据，请在 Hub 检查背景流、模板和积分窗口");
    }
    let product:Value=serde_json::from_slice(&bounded(response,2*1024*1024).await?)?;
    let catalog=read_catalog(s).await?;
    project(&product,catalog,selection,&s.status.read())
}

fn project(product:&Value,catalog:Value,selection:&Selection,current:&Value)->Result<Value> {
    ensure!(current["state"]=="RECEIVING" && current["valid_data"]==true,"X 当前无有效接收");
    ensure!(product["schema"]=="bgcal.display.v1" && product["observation_id"].is_string() && product["observation_id"]==current["observation_id"] && product["receiver_session_id"]==catalog["receiver_session_id"] && product["owner_generation"]==current["owner_generation"],"background receiver identity differs from current X");
    let preview=selection.data_source.as_deref()==Some("bgcal_candidate");
    if preview {
        ensure!(matches!(product["state"].as_str(),Some("VALIDATING"|"VALIDATED"|"VALIDATION_FAILED"|"ACTIVE")),"候选参考尚未冻结（{}）",product["state"]);
    } else {
        ensure!(product["state"]=="ACTIVE" && product["applied"]==true,"请先在 Hub 启用已验证扣除预览（{}）",product["state"]);
    }
    let decimal=|v:&Value|v.as_str().context("missing decimal sample0")?.parse::<u64>().map_err(anyhow::Error::from);
    let start=decimal(&product["start_sample0"])?;let end=decimal(&product["end_sample0"])?;
    ensure!(end>start,"invalid background window");
    let latest=decimal(&current["latest_sample0"])?;
    ensure!(latest.saturating_sub(end)<=3*320_000_000 && current["age_ms"].as_u64().unwrap_or(0)<3000,"background visibility is stale");
    let target=selection.spectrum_target.unwrap_or_else(||selection.targets.split(',').find_map(|v|v.parse().ok()).unwrap_or(selection.reference));
    let pair=[selection.reference.min(target),selection.reference.max(target)];
    let snapshots=product["snapshots"].as_array().context("missing background pairs")?;
    let mut matrix=BTreeMap::new();let mut bins=Vec::new();let mut real=Vec::new();let mut imag=Vec::new();
    for snapshot in snapshots {
        ensure!(snapshot["observation_id"]==product["observation_id"] && snapshot["template_id"]==product["template_id"] && snapshot["start_sample0"]==product["start_sample0"] && snapshot["end_sample0"]==product["end_sample0"],"background windows or template identities differ");
        let i=snapshot["pair"][0].as_u64().context("missing baseline i")? as usize;
        let j=snapshot["pair"][1].as_u64().context("missing baseline j")? as usize;
        for cell in snapshot["cells"].as_array().context("missing calibrated cells")? {
            let auto=i==j && cell["raw_flags"]==0 && cell["raw"].is_array();
            let visible=cell["quality"]=="APPLIED" || (preview && cell["quality"]=="CANDIDATE");
            let corrected=if auto {cell["raw"].clone()} else if visible {cell["corrected"].clone()} else {Value::Null};
            if cell["bin"].as_u64()==selection.bin.map(u64::from) {
                matrix.insert((i,j),json!({"i":i,"j":j,"mean":corrected,"coherence":if auto {cell["raw_coherence"].clone()} else if visible {cell["corrected_coherence"].clone()} else {Value::Null},"count":cell["count"],"flags":cell["raw_flags"],"quality":if auto {json!("AUTO_POWER")} else {cell["quality"].clone()}}));
            }
            if [i,j]==pair && cell["bin"].as_u64().is_some_and(|b| b>=u64::from(selection.from.unwrap_or(0)) && b<=u64::from(selection.to.unwrap_or(4095))) {
                bins.push(cell["bin"].clone());real.push(corrected[0].clone());
                imag.push(corrected[1].as_f64().map(|v|json!(if target>selection.reference {-v} else {v})).unwrap_or(Value::Null));
            }
        }
    }
    let expected=((end-start)/4096).to_string();
    Ok(json!({"catalog":catalog,"science_age_ms":latest.saturating_sub(end)/320000,"science":{"data_source":"bgcal","calibration_preview":preview,"applied":product["applied"],"template_id":product["template_id"],"calibration_state":product["state"],"available_pairs":product["available_pairs"],"spectrum_stride":product["spectrum_stride"],"sequence":product["sequence"],"reference":selection.reference,"targets":selection.targets.split(',').filter_map(|v|v.parse::<usize>().ok()).collect::<Vec<_>>(),"focus_bin":selection.bin,"start_sample0":product["start_sample0"],"end_sample0":product["end_sample0"],"duration_ms":(end-start) as f64/320000.,"integration_spectra":expected,"expected_spectra":expected,"matrix":matrix.into_values().collect::<Vec<_>>(),"bins":bins,"traces":[{"target":target,"real":real,"imag":imag}],"auto_db":[]},"fast":null}))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn corrected_source_preserves_window_orientation_and_never_falls_back_to_raw() {
        let sel=Selection{reference:0,targets:"1".into(),spectrum_target:Some(1),bin:Some(3164),..Selection::default()};
        let mut p=json!({"schema":"bgcal.display.v1","observation_id":"rx","receiver_session_id":"rx","owner_generation":"7","state":"ACTIVE","applied":true,"template_id":"template","start_sample0":"9007199254740993","end_sample0":"9007199320276993","sequence":"1","snapshots":[{"observation_id":"rx","template_id":"template","start_sample0":"9007199254740993","end_sample0":"9007199320276993","pair":[0,1],"cells":[{"bin":3164,"quality":"APPLIED","raw":[100,200],"corrected":[3,4],"corrected_coherence":0.01,"count":"16000","raw_flags":0}]}]});
        let catalog=json!({"receiver_session_id":"rx"});let current=json!({"state":"RECEIVING","valid_data":true,"observation_id":"rx","owner_generation":"7","latest_sample0":"9007199320276993"});
        let v=project(&p,catalog.clone(),&sel,&current).unwrap();
        assert_eq!(v["science"]["start_sample0"],"9007199254740993");assert_eq!(v["science"]["matrix"][0]["mean"],json!([3,4]));assert_eq!(v["science"]["traces"][0]["imag"][0],-4.);
        p["snapshots"][0]["cells"][0]["quality"]=json!("MODEL_UNCOVERED");
        assert!(project(&p,catalog.clone(),&sel,&current).unwrap()["science"]["matrix"][0]["mean"].is_null());
        p["applied"]=json!(false);assert!(project(&p,catalog.clone(),&sel,&current).is_err());
        p["state"]=json!("VALIDATION_FAILED");p["snapshots"][0]["cells"][0]["quality"]=json!("CANDIDATE");
        let preview=Selection{data_source:Some("bgcal_candidate".into()),..sel.clone()};
        let value=project(&p,catalog.clone(),&preview,&current).unwrap();
        assert_eq!(value["science"]["matrix"][0]["mean"],json!([3,4]));
        assert_eq!(value["science"]["calibration_preview"],true);
        assert_eq!(value["science"]["applied"],false);
        assert_eq!(value["science"]["calibration_state"],"VALIDATION_FAILED");
        p["state"]=json!("VALIDATING");
        let validating=project(&p,catalog.clone(),&preview,&current).unwrap();
        assert_eq!(validating["science"]["matrix"][0]["mean"],json!([3,4]));
        assert_eq!(validating["science"]["calibration_state"],"VALIDATING");
        assert_eq!(validating["science"]["applied"],false);
        assert!(project(&p,catalog.clone(),&sel,&current).is_err());
        p["state"]=json!("TRAINING");assert!(project(&p,catalog.clone(),&preview,&current).is_err());
        p["state"]=json!("VALIDATION_FAILED");
        assert!(project(&p,catalog.clone(),&sel,&current).is_err());
        let mut auto=p["snapshots"][0].clone();
        auto["pair"]=json!([0,0]);auto["cells"][0]["raw"]=json!([400,0]);
        auto["cells"][0]["corrected"]=Value::Null;auto["cells"][0]["quality"]=json!("NOT_SELECTED");
        p["snapshots"].as_array_mut().unwrap().push(auto);
        let autos=project(&p,catalog.clone(),&preview,&current).unwrap();
        let autocell=autos["science"]["matrix"].as_array().unwrap().iter().find(|c|c["i"]==c["j"]).unwrap();
        assert_eq!(autocell["mean"],json!([400,0]));assert_eq!(autocell["quality"],"AUTO_POWER");
        p["snapshots"][0]["cells"][0]["quality"]=json!("STATE_UNCOVERED");
        assert!(project(&p,catalog.clone(),&preview,&current).unwrap()["science"]["matrix"].as_array().unwrap().iter().find(|c|c["i"]!=c["j"]).unwrap()["mean"].is_null());
        p["state"]=json!("EXPIRED");assert!(project(&p,catalog.clone(),&preview,&current).is_err());
        p["state"]=json!("ACTIVE");
        p["applied"]=json!(true);p["observation_id"]=json!("old");assert!(project(&p,catalog,&sel,&current).is_err());
    }
}
