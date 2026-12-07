const assert=require('node:assert/strict'),fs=require('node:fs');
(async()=>{
 const astro=await import('data:text/javascript;base64,'+Buffer.from(fs.readFileSync('apps/xengine-monitor/web/astro.js','utf8')).toString('base64'));
 const array={antennas:[{id:'A',enu_m:[0,0,0]},{id:'B',enu_m:[50,15,0]}]},a={board_id:1,board_input:0},b={board_id:1,board_input:1};
 const context={signal_paths:[{source_board_id:130,dac:0,board_id:1,adc:0},{source_board_id:130,dac:1,board_id:1,adc:1}],outputs:[{board_id:130,board_input:0,antenna:'B'},{board_id:130,board_input:1,antenna:'A'}]};
 const mapped=astro.mappedSourceBaseline(context,a,b,array);assert.deepEqual(mapped,[-50,-15,0]);
 assert.equal(astro.mappedSourceBaseline(context,a,{board_id:1,board_input:2},array),null);
 assert.equal(astro.mappedSourceBaseline({signal_paths:[]},a,b,array),undefined);
 const utc=Date.parse('2026-12-07T04:50:00Z'),site={latitude_deg:40,longitude_deg:116,height_m:50},state={sourceSpec:{frame:'icrs',ra_deg:180,dec_deg:60},receiverSpec:{frame:'icrs',ra_deg:20,dec_deg:30}};
 const params={baselineEnu:[50,15,0],site,state,mode:'tracking'};
 const direct=astro.evaluateFringePoint(params,utc),cross=astro.evaluateFringePoint({...params,sourceBaselineEnu:mapped},utc);
 assert.ok(Math.abs(direct.tauSrcNs+cross.tauSrcNs)<1e-9,'reversing DAC antenna assignments must reverse source delay');
 assert.equal(direct.tauDcNs,cross.tauDcNs,'changing source wiring must not change receiver compensation');
 console.log('PASS crossed DAC/ADC geometry, partial wiring and independent receiver compensation');
})().catch(e=>{console.error(e);process.exit(1)});
