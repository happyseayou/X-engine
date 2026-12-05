const fs=require('node:fs'),assert=require('node:assert/strict');
(async()=>{const src=fs.readFileSync('apps/xengine-monitor/web/model.js','utf8');const {phase,wrap,oriented,relativeSeconds,History,trend}=await import('data:text/javascript;base64,'+Buffer.from(src).toString('base64'));
assert.equal(phase(0,1),90);assert.equal(phase(0,0),null);assert.equal(phase(null,0),null);assert.equal(wrap(181),-179);
assert.equal(oriented({mean:[0,-1]},0,1),90);assert.equal(oriented({mean:[0,-1]},1,0),-90);
assert.equal(relativeSeconds('18446744073709551615','18446744073677551615'),.1);
const h=new History(2,4096);h.push({start_sample0:'9007199254740993'},'A');h.push({start_sample0:'9007199254740994'},'A');assert.equal(h.push({start_sample0:'9007199254740994'},'A'),false);h.push({start_sample0:'9007199254740995'},'A');assert.equal(h.rows.length,2);h.push({start_sample0:'1'},'B');assert.equal(h.rows.length,1);assert.equal(h.rows[0].start_sample0,'1');assert.equal(h.push({start_sample0:'2',payload:'x'.repeat(5000)},'B'),false);
const r=(start,end,degrees,model='M')=>({start_sample0:String(start),end_sample0:String(end),matrix:[{i:0,j:1,mean:[Math.cos(degrees*Math.PI/180),-Math.sin(degrees*Math.PI/180)],count:'1',flags:0}],model_key:model});
const values=trend([r(0,32000000,179),r(32000000,64000000,-179),r(96000000,128000000,-170),r(128000000,160000000,-160,'N')],0,1,0,true);
assert.ok(Math.abs(values[1].y-181)<1e-6);assert.ok(values[2].break);assert.ok(Math.abs(values[2].y+170)<1e-6);assert.ok(values[3].break);console.log('PASS phase conventions, missing samples, exact u64 time, history limits and unwrap boundaries');})().catch(e=>{console.error(e);process.exitCode=1;});
