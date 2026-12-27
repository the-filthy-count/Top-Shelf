const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('static/activity-banner.js', 'utf8');
const start = source.indexOf('  function _filingJobCards(');
const end = source.indexOf('  function _renderSidebarStack(', start);
const ctx = {}; vm.createContext(ctx); vm.runInContext(source.slice(start,end),ctx);
const job = {file_id:'a', filename:'Folder/file.mp4', state:'running', phase:'Searching fingerprints'};
let cards = ctx._filingJobCards([job,job,{...job,file_id:'b'}]);
assert.equal(cards.length,2);
assert.equal(cards[0].label,'Matching');
const slot=cards[0].slot;
cards=ctx._filingJobCards([{...job,phase:'Filing'}]);
assert.equal(cards[0].slot,slot);assert.equal(cards[0].label,'Filing');
cards=ctx._filingJobCards([{...job,state:'pending',phase:'Provider locked',error:'Database unavailable',available_at:Date.now()/1000+300}]);
assert.equal(cards[0].slot,'filing:paused');assert.equal(cards[0].label,'Filing');
assert.equal(cards[0].taskState,'paused');assert.equal(cards[0].indeterminate,false);
assert.match(cards[0].tooltip,/Database unavailable/);assert.match(cards[0].tooltip,/Next retry in/);
assert.equal(ctx._filingJobCards([]).length,0);
console.log('Sidebar job identity and state transitions passed');

const pending = {...job,state:'pending',error:'Waiting for database'};
cards=ctx._filingJobCards([pending,pending,{...pending,file_id:'b',filename:'Folder/second.mp4'}, {...job,file_id:'active'}]);
assert.equal(cards.length,2);
assert.equal(cards[0].slot,'filing:active');
assert.equal(cards[1].slot,'filing:paused');
assert.match(cards[1].iconHtml,/>2<\/span>/);
assert.doesNotMatch(cards[1].tooltip,/second.mp4/);
assert.match(cards[1].tooltip,/2 file\(s\)/);
cards=ctx._filingJobCards([{...job,file_id:'b'},pending]);
assert.equal(cards.length,2);
assert.match(cards[1].iconHtml,/>1<\/span>/);
console.log('Paused grouping, deduplication and resume passed');

cards=ctx._filingJobCards(Array.from({length:176},(_,i)=>({...pending,file_id:String(i)})));
assert.equal(cards.length,1);
assert.match(cards[0].tooltip,/176 file/);
assert.ok(cards[0].tooltip.length < 250);
assert.equal(cards[0].tooltip.split('Waiting for database').length-1,1);

cards=ctx._filingJobCards([{...pending, available_at:1796475247}],1796475047);
assert.match(cards[0].tooltip,/Next retry in 3m 20s/);
assert.doesNotMatch(cards[0].tooltip,/07:54|12:54/);
cards=ctx._filingJobCards([{...pending, available_at:1796475247}],1796475248);
assert.match(cards[0].tooltip,/1 ready for retry/);

const cooldownJob = {...pending, error:'javstash: Provider blocked by Cloudflare; cooling down', available_at:100};
cards=ctx._filingJobCards([cooldownJob],200,[{id:'javstash',name:'JAVStash',state:'ok',seconds:0}]);
assert.match(cards[0].tooltip,/JAVStash: available; job queued for retry/);
assert.doesNotMatch(cards[0].tooltip,/cooldown|cooling down/);
cards=ctx._filingJobCards([cooldownJob],200,[{id:'javstash',name:'JAVStash',state:'cooldown',seconds:45}]);
assert.match(cards[0].tooltip,/Next retry in 0m 45s/);
assert.doesNotMatch(cards[0].tooltip,/ready for retry/);
cards=ctx._filingJobCards([cooldownJob],200,[]);
assert.match(cards[0].tooltip,/Previous attempt:/);
console.log('Job wait reasons agree with current provider status');

assert.equal(ctx._filingJobCards([pending])[0].label,'Filing');
assert.equal(ctx._filingJobCards([pending])[0].taskState,'paused');

cards=ctx._filingJobCards([job,{...pending,file_id:'paused'}],0,[],{pipeline_total:45,pipeline_done:0});
assert.equal(cards[0].label,'Matching');
assert.match(cards[0].tooltip,/File 1 of 45/);
assert.equal(cards[0].indeterminate,false);
assert.equal(cards[0].pct,1 / 45 * 100);
assert.equal(cards[1].pct,0);
cards=ctx._filingJobCards([job],0,[],{pipeline_total:45,pipeline_done:44});
assert.match(cards[0].tooltip,/File 45 of 45/);
assert.equal(cards[0].pct,100);
