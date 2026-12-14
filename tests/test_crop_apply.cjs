const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');

function harness(fetch) {
  const btn = {disabled: false, innerHTML: 'Apply', setAttribute() {}, removeAttribute() {}};
  const modal = {classList: {remove() {}}};
  const errors = [];
  const window = {location: {href: 'http://app.local/performer', origin: 'http://app.local'}, toast: (msg, opts) => errors.push([msg, opts])};
  const document = {getElementById: id => id === 'cropConfirmBtn' ? btn : id === 'cropModal' ? modal : null,
    querySelectorAll: () => [], dispatchEvent() {}};
  const context = {window, document, URL, FormData, Blob, fetch, console: {error() {}},
    CustomEvent: class {}, sessionStorage: {setItem() {}}, setTimeout};
  let source = fs.readFileSync('static/poster-role-picker.js', 'utf8');
  source = source.replace('  window.confirmCrop = confirmCrop;', `
    window.setupCrop = (src, ready=true) => {
      _cropSrc=src; _cropReady=ready; _cropRowId=123; _posterRoleRowId=123;
      _cropVpW=300; _cropVpH=400; _cropBaseScale=1; _cropScale=1;
    };
    window.confirmCrop = confirmCrop;`);
  vm.runInNewContext(source, context);
  return {window, btn, errors};
}

test('absolute app image is uploaded with browser credentials and errors allow retry', async () => {
  const calls = [];
  const h = harness(async (url, opts) => {
    calls.push([url, opts]);
    if (opts.method === 'POST') return {ok: false, status: 400, json: async () => ({error: 'Test rejection'})};
    return {ok: true, blob: async () => new Blob(['image'], {type:'image/jpeg'})};
  });
  h.window.setupCrop('http://app.local/api/performers/iafd-image?row_id=123');
  await h.window.confirmCrop();
  assert.equal(calls[0][1].credentials, 'same-origin');
  const form = calls[1][1].body;
  assert.equal(form.get('image_url'), null);
  assert.ok(form.get('file'));
  assert.equal(form.get('row_id'), '123');
  assert.equal(h.errors[0][0], 'Test rejection');
  assert.equal(h.errors[0][1].kind, 'error');
  assert.equal(h.btn.disabled, false);
  assert.equal(h.btn.innerHTML, 'Apply');
});

test('remote image posts once, shows busy state, and keeps crop open on failure', async () => {
  let finish; let count = 0;
  const h = harness((url, opts) => {
    count++;
    assert.equal(opts.body.get('image_url'), 'https://images.example/image.jpg');
    return new Promise(resolve => {finish = resolve;});
  });
  h.window.setupCrop('https://images.example/image.jpg');
  const pending = h.window.confirmCrop();
  assert.equal(h.btn.disabled, true);
  assert.match(h.btn.innerHTML, /fa-spin/);
  await h.window.confirmCrop();
  h.window.closeCropModal(); // A pending save cannot discard its target/source.
  assert.equal(count, 1);
  finish({ok:false,status:422,json:async()=>({detail:'Bad crop'})});
  await pending;
  assert.equal(h.errors[0][0], 'Bad crop');
  assert.equal(h.btn.disabled, false);
});

test('Apply cannot submit before the source image loads', async () => {
  let count = 0;
  const h = harness(() => {count++;});
  h.window.setupCrop('/image.jpg', false);
  await h.window.confirmCrop();
  assert.equal(count, 0);
});

test('successful save closes the crop and restores the button', async () => {
  const h = harness(async () => ({ok:true,status:200,json:async()=>({ok:true})}));
  h.window.setupCrop('https://images.example/image.jpg');
  await h.window.confirmCrop();
  assert.equal(h.btn.innerHTML, 'Apply');
  assert.equal(h.btn.disabled, true); // Closed dialog requires another loaded image.
  assert.ok(h.errors.some(([message]) => message === 'Headshot updated'));
});
