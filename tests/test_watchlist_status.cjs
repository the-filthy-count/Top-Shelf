const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const test = require('node:test');
const source = fs.readFileSync('static/performer-watchlist.js','utf8').replace('window.PerformerWatchlist={mount,openAdd};','window.PerformerWatchlist={status,visibleRow,canReview,setFilter:value=>listFilter=value};');
const context = {window:{}};
vm.runInNewContext(source,context);
const ui = context.window.PerformerWatchlist;
const row = {candidates:[], checks:{TPDB:'Checked',FansDB:'Not configured'}, checked_at:123, monitored:1};
test('failed, pending and unconfigured searches are not no-match results',()=>{
  assert.equal(ui.status(row),'No matches');
  const failed={...row,checks:{TPDB:'Check failed — retry later'}};
  assert.equal(ui.status(failed),'Search failed');
  assert.equal(ui.status({...row,checks:{TPDB:'Not configured'}}),'Search unavailable');
  assert.equal(ui.status({...row,checked_at:null}),'Searching');
  ui.setFilter('unmatched');
  assert.equal(ui.visibleRow(row),true);
  assert.equal(ui.visibleRow(failed),false);
  ui.setFilter('failed');
  assert.equal(ui.visibleRow(failed),true);
});
test('identity, review and monitoring states',()=>{
  assert.equal(ui.status({...row,confirmed:{id:'a'}}),'Matched');
  assert.equal(ui.status({...row,in_library:true}),'In library');
  assert.equal(ui.status({...row,candidates:[{source:'TPDB'}]}),'Needs review');
  assert.equal(ui.status({...row,monitored:0,checked_at:null}),'Not monitored');
});

test('Coomer candidates allow review without changing status or review filter',()=>{
  const coomer={...row,candidates:[{source:'Coomer',external_only:true}]};
  assert.equal(ui.canReview(coomer),true);
  assert.equal(ui.canReview(row),false);
  assert.equal(ui.status(coomer),'No matches');
  ui.setFilter('review');
  assert.equal(ui.visibleRow(coomer),false);
  ui.setFilter('unmatched');
  assert.equal(ui.visibleRow(coomer),true);
});
