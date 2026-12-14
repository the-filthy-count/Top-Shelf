const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('static/ts-utils.js', 'utf8');
const code = source.slice(source.indexOf('// Release-only vice highlighting.'), source.indexOf('function _libraryHighlight(text) {'));
const esc = text => String(text).replace(/[&<>"']/g, char => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[char]));
function setup(vices) {
  const nodes = [];
  let requests = 0;
  const ctx = {esc, _libraryHighlight:esc, Date, AbortSignal,
    document:{querySelectorAll:()=>nodes},
    fetch:async()=>{requests++;return {ok:true,json:async()=>({vices})};}};
  vm.createContext(ctx);
  vm.runInContext(code + '\nglobalThis.highlight=_releaseTitleHighlight;globalThis.compile=_buildReleaseViceRegex;',ctx);
  return {ctx,nodes,requests:()=>requests};
}
const tick = () => new Promise(resolve=>setImmediate(resolve));
test('shared tags load once, repaint existing results, and highlight later results',async()=>{
  const {ctx,nodes,requests}=setup([{name:'Not a tag',tags:[{name:'Foot Fetish',tpdb_id:'123'},{name:'foot fetish',fansdb_id:'abc'}]}]);
  nodes.push({textContent:'A FOOT_FETISH release',matches:()=>true});
  assert.equal(ctx.highlight('first'),'first');
  ctx.highlight('second');
  await tick();
  assert.equal(requests(),1);
  assert.match(nodes[0].innerHTML, /color:#ff6b1a">FOOT_FETISH<\/span>/);
  assert.match(ctx.highlight('foot.fetish'),/release-vice-tag/);
  assert.doesNotMatch(ctx.highlight('123 abc Not a tag'),/release-vice-tag/);
});
test('whole words, Unicode boundaries, longest phrases, and HTML escaping',async()=>{
  const {ctx}=setup([{tags:[{name:'foot'},{name:'foot fetish'},{name:'a+b'},{name:'<tag>'}]}]);
  ctx.highlight('');await tick();
  assert.doesNotMatch(ctx.highlight('footage barefoot footé'),/release-vice-tag/);
  assert.equal((ctx.highlight('FOOT-FETISH').match(/release-vice-tag/g)||[]).length,1);
  assert.match(ctx.highlight('a+b'),/>a\+b<\/span>/);
  const html=ctx.highlight('<script>alert(1)</script> <tag>');
  assert.doesNotMatch(html,/<script>|<tag>/);
  assert.match(html,/&lt;tag&gt;/);
});
test('existing library rendering is retained outside tag matches',async()=>{
  const {ctx}=setup([{tags:[{name:'tag'}]}]);ctx.highlight('');await tick();
  const html=ctx.highlight('Performer tag',s=>esc(s).replace('Performer','<a>Performer</a>'));
  assert.match(html,/<a>Performer<\/a> <span class="release-vice-tag"/);
});
