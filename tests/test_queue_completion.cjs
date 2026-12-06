const fs=require('node:fs'), vm=require('node:vm'), assert=require('node:assert/strict');
const source=fs.readFileSync('static/queue.js','utf8');
let scene={files:[{filename:'done'},{filename:'pending'}]}, rendered=0,stats=0;
const ctx={queueMode:'scenes',_sceneQueuePayload:scene,_movieQueuePayload:null,_queueLoadGen:1,
 AbortSignal,fetch:async()=>({ok:true,json:async()=>({filenames:['done']})}),
 _applySceneQueuePayload:(payload,preserve)=>{assert.equal(preserve,true);rendered++;},
 loadQueueStats:()=>stats++};
vm.createContext(ctx);
vm.runInContext(source.slice(source.indexOf('  async function _reconcileFiledQueue('),source.indexOf('  let _appVersionWritten')),ctx);
(async()=>{
 await ctx._reconcileFiledQueue(1);
 assert.equal(scene.files.length,1);assert.equal(scene.files[0].filename,'pending');
 assert.equal(rendered,1);assert.equal(stats,1);
 scene.files=[{filename:'done'}];
 await ctx._reconcileFiledQueue(0);
 assert.equal(scene.files.length,1);assert.equal(rendered,1);
 console.log('Completed tiles removed from cached view; stale responses ignored');
})().catch(e=>{console.error(e);process.exit(1)});
