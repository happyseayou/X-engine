const assert=require('node:assert/strict'),fs=require('node:fs');
(async()=>{
 const astro=await import('data:text/javascript;base64,'+Buffer.from(fs.readFileSync('apps/xengine-monitor/web/astro.js','utf8')).toString('base64'));
 const utc=Date.parse('2026-12-07T04:50:00Z'),site={latitude_deg:40,longitude_deg:116,height_m:50},baseline=[50,15,0];
 const state={sourceSpec:{frame:'icrs',ra_deg:180,dec_deg:60},receiverSpec:{frame:'icrs',ra_deg:20,dec_deg:30}};
 const params={baselineEnu:baseline,site,state,mode:'tracking',freqHz:220e6};
 const base=astro.evaluateFringePoint(params,utc);
 const shifted=astro.evaluateFringePoint({...params,state:{...state,sourceTimeOffsetMs:3600000}},utc);
 const direction=astro.resolveDirectionSpec(state.sourceSpec,site,utc+3600000);
 const expected=direction.enu.reduce((sum,x,i)=>sum+x*baseline[i],0)/299792458*1e9;
 assert.ok(Math.abs(shifted.tauSrcNs-expected)<1e-9);
 assert.equal(shifted.tauDcNs,base.tauDcNs,'source simulation clock must never change the receiver delay-center clock');
 assert.ok(Math.abs(shifted.tauSrcNs-base.tauSrcNs)>1,'source clock offset must affect its prediction');
 console.log('PASS independent source model time; receiver compensation clock preserved');
})().catch(e=>{console.error(e);process.exit(1)});
