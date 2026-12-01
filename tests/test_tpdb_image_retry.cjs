const assert=require('node:assert/strict');
const vm=require('node:vm');
const fs=require('node:fs');
const test=require('node:test');
const src=fs.readFileSync('static/ts-utils.js','utf8').split('// Retry a failed TPDB CDN image')[1];
let handler;
class Img { constructor(src){this.src=src;this.dataset={};} removeAttribute(){} }
vm.runInNewContext('// Retry a failed TPDB CDN image'+src,{HTMLImageElement:Img, URL, encodeURIComponent, document:{addEventListener:(name,fn)=>handler=fn}});
test('TPDB fallback runs once before placeholder and leaves other images alone',()=>{
 const img=new Img('https://cdn.theporndb.net/performer/a/poster/a.webp');
 let stopped=0;const event={target:img,stopImmediatePropagation:()=>stopped++};
 handler(event);assert.equal(stopped,1);assert.ok(img.src.startsWith('/api/metadata/tpdb-image?url='));
 handler(event);assert.equal(stopped,1);
 const local=new Img('/api/favourites/folder-poster?row_id=1');
 handler({target:local,stopImmediatePropagation:()=>{throw Error('local image intercepted');}});
 assert.equal(local.src,'/api/favourites/folder-poster?row_id=1');
});
