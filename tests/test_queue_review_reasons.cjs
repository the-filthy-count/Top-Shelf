const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const source = fs.readFileSync('static/queue.js','utf8');
const start = source.indexOf('  function _queueReviewInfo(');
const end = source.indexOf('  window.queueReviewDetails',start);
const statusStart = source.indexOf('  function _queueCounterStatus(');
const statusEnd = source.indexOf('  function _tallyQueueFiles',statusStart);
const ctx = {};
vm.runInNewContext(source.slice(start,end)+source.slice(statusStart,statusEnd)+';this.review=_queueReviewInfo;',ctx);
assert.equal(ctx.review({prev_status:'no_dir'}).label,'No filing destination');
assert.equal(ctx.review({prev_status:'unmatched'}),null);
assert.equal(ctx.review({prev_status:'unmatched',review_required:true}).label,'No confirmed match');
assert.match(ctx.review({review_required:true}).reason,/no detailed reason was saved/);
assert.equal(ctx.review({prev_status:'review',error:'Competing fingerprint matches'}).label,'Conflicting matches');
assert.match(ctx.review({prev_status:'no_dir',performers_missing_in_library:['Example']}).reason,/Example/);
assert.equal(ctx.review({prev_status:'error',error:'Broken file'}),null);
console.log('Review reason coverage passed');

for (const status of ['unmatched', 'pending', 'untracked']) {
  const info = ctx.review({prev_status:status, in_duplicate_group:true, duplicate_group_size:3});
  assert.equal(info.label,'Possible duplicate');
  assert.equal(info.action,'duplicates');
  assert.match(info.reason,/2 other/);
}
assert.equal(ctx.review({prev_status:'error', in_duplicate_group:true}),null);
