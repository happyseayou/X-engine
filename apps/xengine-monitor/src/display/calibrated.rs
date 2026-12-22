//! Same-window bgcal display: corrected cross cells and untouched auto power.
use super::{bounded, read_catalog, Selection, Shared};
use anyhow::{ensure, Context, Result};
use serde_json::{json, Value};
use std::{collections::BTreeMap, time::Duration};

pub(super) async fn frame(s: &Shared, selection: &Selection) -> Result<Value> {
    let target=selection.spectrum_target.unwrap_or_else(||selection.targets.split(',').find_map(|v|v.parse().ok()).unwrap_or(selection.reference));
    let mut query=vec![("reference",selection.reference.to_string()),("targets",selection.targets.clone()),("bin",selection.bin.unwrap_or(3164).to_string()),("spectrum_target",target.to_string())];
    for (name,value) in [("from",selection.from),("to",selection.to)] {if let Some(value)=value {query.push((name,value.to_string()));}}
    if selection.chart.as_deref()==Some("waterfall") {query.push(("waterfall","true".into()));}
    if let Some(pairs)=&selection.baselines {query.push(("baselines",json!(pairs).to_string()));}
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
    let targets=if selection.chart.as_deref()==Some("waterfall") {
        selection.targets.split(',').map(str::parse::<usize>).collect::<std::result::Result<Vec<_>,_>>()?
    } else {vec![target]};
    let pairs=selection.baselines.clone().unwrap_or_else(||targets.iter().map(|&t|[selection.reference,t]).collect());
    let snapshots=product["snapshots"].as_array().context("missing background pairs")?;
    let mut matrix=BTreeMap::new();let mut spectra=BTreeMap::new();
    for snapshot in snapshots {
        ensure!(snapshot["observation_id"]==product["observation_id"] && snapshot["template_id"]==product["template_id"] && snapshot["start_sample0"]==product["start_sample0"] && snapshot["end_sample0"]==product["end_sample0"],"background windows or template identities differ");
        let i=snapshot["pair"][0].as_u64().context("missing baseline i")? as usize;
        let j=snapshot["pair"][1].as_u64().context("missing baseline j")? as usize;
        let show=pairs.iter().any(|&[r,t]| [i,j]==[r.min(t),r.max(t)]);
        for cell in snapshot["cells"].as_array().context("missing calibrated cells")? {
            let auto=i==j && cell["raw_flags"]==0 && cell["raw"].is_array();
            let visible=cell["quality"]=="APPLIED" || cell["quality"]=="NO_RELIABLE_BACKGROUND" || cell["quality"]=="MANUAL_KEEP" || cell["quality"]=="FIXED_SPUR" || (preview && cell["quality"]=="CANDIDATE");
            let corrected=if auto {cell["raw"].clone()} else if visible {cell["corrected"].clone()} else {Value::Null};
            if cell["bin"].as_u64()==selection.bin.map(u64::from) {
                matrix.insert((i,j),json!({"i":i,"j":j,"mean":corrected,"coherence":if auto {cell["raw_coherence"].clone()} else if visible {cell["corrected_coherence"].clone()} else {Value::Null},"count":cell["count"],"flags":cell["raw_flags"],"quality":if auto {json!("AUTO_POWER")} else {cell["quality"].clone()}}));
            }
            if show && cell["bin"].as_u64().is_some_and(|b| b>=u64::from(selection.from.unwrap_or(0)) && b<=u64::from(selection.to.unwrap_or(4095))) {
                let bin=cell["bin"].as_u64().context("missing bin")?;
                spectra.insert(([i,j],bin),(corrected[0].clone(),corrected[1].as_f64()));
            }
        }
    }
    let bins=spectra.keys().map(|k|k.1).collect::<std::collections::BTreeSet<_>>();
    let traces=pairs.into_iter().map(|[reference,target]|{
        let pair=[reference.min(target),reference.max(target)];
        let (real,imag):(Vec<Value>,Vec<Value>)=bins.iter().map(|b| {
            let (x,y)=spectra.get(&(pair,*b)).cloned().unwrap_or_default();
            (x,json!(y.map(|v|if target>reference {-v} else {v})))
        }).unzip();
        json!({"reference":reference,"target":target,"real":real,"imag":imag})
    }).collect::<Vec<_>>();
    let expected=((end-start)/4096).to_string();
    Ok(json!({"catalog":catalog,"science_age_ms":latest.saturating_sub(end)/320000,"science":{"data_source":"bgcal","calibration_preview":preview,"applied":product["applied"],"template_id":product["template_id"],"calibration_state":product["state"],"available_pairs":product["available_pairs"],"spectrum_stride":product["spectrum_stride"],"sequence":product["sequence"],"reference":selection.reference,"targets":selection.targets.split(',').filter_map(|v|v.parse::<usize>().ok()).collect::<Vec<_>>(),"focus_bin":selection.bin,"start_sample0":product["start_sample0"],"end_sample0":product["end_sample0"],"duration_ms":(end-start) as f64/320000.,"integration_spectra":expected,"expected_spectra":expected,"matrix":matrix.into_values().collect::<Vec<_>>(),"bins":bins,"traces":traces,"auto_db":[]},"fast":null}))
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
        // Targets on either side of the reference require opposite conjugation.
        let multi=Selection{reference:1,targets:"2,0".into(),spectrum_target:Some(2),
            chart:Some("waterfall".into()),..sel.clone()};
        let mut both=p.clone();
        let mut second=p["snapshots"][0].clone();
        second["pair"]=json!([1,2]);
        second["cells"][0]["corrected"]=json!([5,6]);
        second["cells"].as_array_mut().unwrap().push(json!({"bin":3165,"quality":"APPLIED","corrected":[7,8]}));
        both["snapshots"].as_array_mut().unwrap().push(second);
        let out=project(&both,catalog.clone(),&multi,&current).unwrap();
        assert_eq!(out["science"]["bins"],json!([3164,3165]));
        assert_eq!(out["science"]["traces"],json!([
            {"reference":1,"target":2,"real":[5,7],"imag":[-6.,-8.]},
            {"reference":1,"target":0,"real":[3,null],"imag":[4.,null]}
        ]));
        let mixed=Selection{baselines:Some(vec![[0,1],[2,1]]),..multi.clone()};
        let out=project(&both,catalog.clone(),&mixed,&current).unwrap();
        assert_eq!(out["science"]["traces"][0]["imag"][0],-4.);
        assert_eq!(out["science"]["traces"][1]["imag"][0],6.);
        both["snapshots"][1]["start_sample0"]=json!("0");
        assert!(project(&both,catalog.clone(),&multi,&current).is_err());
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
