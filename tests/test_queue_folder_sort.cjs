const fs=require('fs'),vm=require('vm'),assert=require('assert');
const source=fs.readFileSync('static/queue.js','utf8');
const start=source.indexOf('  function _cmpQueueFiles('),end=source.indexOf('  //: Parent posix path',start);
const context={queueSort:'size-asc'};vm.createContext(context);vm.runInContext(source.slice(start,end),context);
const a={name:'Alpha',count:2,statuses:{pending:1}},z={name:'Zulu',count:1,statuses:{error:1}},unknown={name:'Unknown',count:0};
context._addQueueFolderMetrics(a,{size_mb:100,media_duration:10});
context._addQueueFolderMetrics(a,{size_mb:200,media_duration:20});
context._addQueueFolderMetrics(z,{size_mb:50,media_duration:100});
function order(mode){context.queueSort=mode;return [a,z,unknown].sort(context._cmpQueueFolders).map(x=>x.name);}
assert.deepEqual(order('size-asc'),['Zulu','Alpha','Unknown']);
assert.deepEqual(order('size-desc'),['Alpha','Zulu','Unknown']);
assert.deepEqual(order('count-asc'),['Unknown','Zulu','Alpha']);
assert.deepEqual(order('count-desc'),['Alpha','Zulu','Unknown']);
context.queueSort='count-desc';
assert(context._cmpQueueFiles({filename:'Alpha.mp4'},{filename:'Zulu.mp4'}) < 0);
assert.deepEqual(order('name-desc'),['Zulu','Unknown','Alpha']);
assert.equal((source.match(/_addQueueFolderMetrics\(info, f\)/g)||[]).length,2);
assert(source.includes('.sort(_cmpQueueFolders)'));
console.log('PASS: folder totals and selected name/size/file-count ordering');
