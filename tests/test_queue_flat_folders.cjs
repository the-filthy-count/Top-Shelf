const fs = require('node:fs');
const vm = require('node:vm');
const assert = require('node:assert/strict');
const test = require('node:test');
const source = fs.readFileSync('static/queue.js', 'utf8');
const code = source.slice(source.indexOf('  function _queueFileParent('), source.indexOf('  function openFiledHistory('));

for (const [queueMode, prefix] of [['scenes', ''], ['vices', 'Vices/'], ['jav', 'JAV/']]) {
  test(queueMode + ' groups only the first folder and preserves nested file identities', () => {
    const files = ['Star/clip.mp4', 'Stars/other.mp4', 'Star/set/clip.mp4',
      'Star/set/disc/clip.mp4', 'loose.mp4'].map(path => ({filename:prefix + path}));
    const ctx = {queueMode, window:{_queueFiles:files}, document:{getElementById:()=>null},
      _queueCurrentFolder:'', _queueActiveKind:'scenes', _queueStatusFilter:'',
      _queueMatchedOnly:false, _queueVicesOnly:false, _queueErrorsOnly:false,
      _viceNames:[], _addQueueFolderMetrics(){}, _cmpQueueFolders:()=>0};
    vm.runInNewContext(code, ctx);
    ctx._recomputeQueueFilter();
    const root = ctx._queueFilteredIndexes;
    assert.equal(root.length, 3);
    assert.equal(root[0].info.count, 3);
    assert.equal(root[2].fi, 4);
    ctx._queueCurrentFolder = 'Star';
    ctx._recomputeQueueFilter();
    const visible = Array.from(ctx._queueFilteredIndexes, entry => files[entry.fi]);
    assert.deepEqual(visible, [files[0], files[2], files[3]]);
    assert.deepEqual(ctx._queueFolderFiles(files, prefix + 'Star'), visible);
    ctx.window._queueFiles = [files[1]];
    ctx._recomputeQueueFilter();
    assert.equal(ctx._queueCurrentFolder, '');
    assert.equal(ctx._queueFilteredIndexes[0].info.name, 'Stars');
  });
}
