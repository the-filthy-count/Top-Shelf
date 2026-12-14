const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('static/ts-utils.js','utf8');
const fn = source.slice(source.indexOf('  window.mountEmbeddedProwlarrSearch ='), source.indexOf('  // ─── Scene-info'));
function setup(fetch) {
  const status={textContent:''}, results={innerHTML:''}, filters={innerHTML:'',hidden:false};
  const host={isConnected:true,querySelector:s=>s.endsWith('status')?status:s.endsWith('filters')?filters:results};
  const alerts=[];
  const ctx={window:{unmountEmbeddedProwlarrSearch(){},toast:(...args)=>alerts.push(args)},
    _embedHost:null,_embedToken:0,_embedController:null,AbortController,AbortSignal,URLSearchParams,fetch,
    _wireEmbedHost(){},_refreshQueuedTitles:async()=>{},_composeProwlarrQueries:()=>['name'],_appendStrictSceneParams(){}};
  vm.createContext(ctx);vm.runInContext(fn,ctx);
  return {ctx,host,status,results,alerts};
}
test('HTTP errors clear loading and expose sidebar retry',async()=>{
 const s=setup(async()=>({ok:false,status:503,json:async()=>({})}));
 await s.ctx.window.mountEmbeddedProwlarrSearch(s.host,{title:'name'});
 assert.equal(s.status.textContent,'');assert.equal(s.results.innerHTML,'');
 assert.match(s.alerts[0][0],/503/);assert.equal(typeof s.alerts[0][1].action.callback,'function');
});
test('timeouts clear loading and expose sidebar retry',async()=>{
 const s=setup(async()=>{throw Object.assign(new Error('expired'),{name:'TimeoutError'});});
 await s.ctx.window.mountEmbeddedProwlarrSearch(s.host,{title:'name'});
 assert.equal(s.results.innerHTML,'');assert.match(s.alerts[0][0],/timed out/);
});
