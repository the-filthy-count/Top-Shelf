const test=require('node:test'),assert=require('node:assert/strict'),fs=require('node:fs'),vm=require('node:vm');
const fn=fs.readFileSync('static/favourites.js','utf8').match(/  async function toggleMatchesLock\([^]*?\n  }/)[0];
function setup(row,ok=true){
 const requests=[];
 const ctx={_claimInflight:()=>true,_releaseInflight(){},_findRowAcrossLists:()=>row,_replaceTileInDom(){},_entityPanelRowId:null,document:{dispatchEvent(){}},CustomEvent:function(){},window:{toast(){}},fetch:async(url,o)=>{requests.push([url,JSON.parse(o.body)]);return {ok,json:async()=>({error:'Failed'})};}};
 vm.createContext(ctx);vm.runInContext(fn,ctx);return {ctx,requests};
}
test('vice lock uses saved name instead of synthetic negative ID',async()=>{
 const row={id:-1,kind:'vice',vice_name:'Original / Name',folder_name:'Original Name',matches_locked:false};
 const {ctx,requests}=setup(row);await ctx.toggleMatchesLock(-1,true);
 assert.equal(requests[0][0],'/api/vices/lock');assert.equal(requests[0][1].name,'Original / Name');assert.equal(row.locked,true);
});
test('normal favourites retain their endpoint and failures roll back',async()=>{
 const row={id:4,kind:'performer',matches_locked:0};const {ctx,requests}=setup(row,false);await ctx.toggleMatchesLock(4,true);
 assert.equal(requests[0][0],'/api/favourites/lock');assert.equal(requests[0][1].id,4);assert.equal(row.matches_locked,0);
});
