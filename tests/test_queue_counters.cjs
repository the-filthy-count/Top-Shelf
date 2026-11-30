const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync(require('node:path').join(__dirname, '../static/queue.js'), 'utf8');
const extract = name => source.match(new RegExp('  (?:async )?function '+name+'\\([^]*?\\n  }'))[0];
function setup() {
  const elements = new Map();
  const element = id => {
    if (!elements.has(id)) elements.set(id, {value:'old search', style:{},classList:{remove(){},add(){},toggle(){}},setAttribute(k,v){this[k]=v;}});
    return elements.get(id);
  };
  const ctx = { document:{getElementById:element,querySelector:()=>null,body:element('body')},
    localStorage:{setItem(){}}, queueMode:'movies', _queueStatusFilter:'error|no_dir',
    _queueErrorsOnly:true,_queueMatchedOnly:true,_queueVicesOnly:true,_queueCurrentFolder:'@studio:Example',
    _queuePage:4,_queueLoadGen:2,_lastRenderedSig:'old',_queueStatsPayload:null,
    _cancelQueuePayloadReads(){},closeMovieSearchPanel(){},clearSelectedFile(){},loadQueue(){},_prefetchInactiveQueue(){},loadQueueStats(){},
    _renderQueueStatusChip(){},_recomputeQueueFilter(){},_renderQueuePage(){},
  };
  vm.createContext(ctx);
  vm.runInContext(['_resetQueueFilters','setQueueMode','clearAllQueueFilters','filterQueueByStatus'].map(extract).join('\n'),ctx);
  return {ctx,element};
}
test('Scenes counter clears every filter, folder and page together',()=>{
  const {ctx,element}=setup(); ctx.setQueueMode('scenes');
  assert.equal(ctx.queueMode,'scenes');
  for(const key of ['_queueErrorsOnly','_queueMatchedOnly','_queueVicesOnly']) assert.equal(ctx[key],false);
  assert.equal(ctx._queueStatusFilter,'');assert.equal(ctx._queueCurrentFolder,'');assert.equal(ctx._queuePage,0);
  assert.equal(element('btnQueueErrorsOnly')['aria-pressed'],'false');assert.equal(element('queueFilter').value,'');
  assert.equal(ctx._queueLoadGen,3);
});
test('Total clears folder and secondary filters',()=>{
  const {ctx}=setup();ctx.clearAllQueueFilters();
  assert.equal(ctx._queueCurrentFolder,'');assert.equal(ctx._queueMatchedOnly,false);assert.equal(ctx._queueVicesOnly,false);
});
test('Errors remains in Movies',()=>{
  const {ctx}=setup();ctx.filterQueueByStatus('error');assert.equal(ctx.queueMode,'movies');
  assert.equal(ctx._queueErrorsOnly,true);assert.equal(ctx._queueCurrentFolder,'');
});
test('late Movies response cannot overwrite newly selected Scenes',async()=>{
  const {ctx}=setup();let resolve;
  Object.assign(ctx,{_movieQueuePayload:null,_readQueuePayload:()=>new Promise(r=>resolve=r),_applyMovieQueuePayload(){throw Error('stale payload applied');}});
  vm.runInContext(extract('loadMovieQueue'),ctx);
  const pending=ctx.loadMovieQueue({});ctx.setQueueMode('scenes');
  resolve({json:async()=>({files:[]})});await pending;
  assert.equal(ctx.queueMode,'scenes');
});

test('review is separate from errors and pending work',()=>{
 const ctx={};vm.createContext(ctx);
 vm.runInContext(['_queueCounterStatus','_tallyQueueFiles','_queueDiskSize'].map(extract).join('\n'),ctx);
 const counts=ctx._tallyQueueFiles([
  {prev_status:'error',size_bytes:100},
  {prev_status:'no_dir',size_bytes:200},
  {prev_status:'unmatched',size_bytes:300},
  {prev_status:'pending',size_bytes:400},
  {prev_status:'processing',size_bytes:500},
 ]);
 assert.equal(counts.error,1);assert.equal(counts.review,2);
 assert.equal(counts.total,5);assert.equal(counts.size_bytes,1500);
 assert.equal(ctx._queueDiskSize(1024**4).unit,'TB');
 assert.equal(ctx._queueDiskSize(1024**4).value,1);
 assert.equal(ctx._queueDiskSize(292.7 * 1024**3).value,293);
 assert.equal(ctx._tallyQueueFiles([{size_mb:1}]).size_bytes,1024**2);
});
