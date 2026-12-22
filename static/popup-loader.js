/* Lazy-load performer / studio popups + link modals on first use.
 *
 * Two-stage strategy:
 *   • At idle time, we still preload the bundle so the FIRST click on a
 *     popup link doesn't pay a 200–400 ms script fetch + parse. That
 *     preload now runs in PARALLEL (Promise.all) instead of the
 *     previous sequential .then chain — saves ~50–100 ms on first open.
 *   • On a synchronous click (before idle preload has finished), we only
 *     load the popup the user actually clicked — performer-popup vs.
 *     studio-popup — plus the always-needed link-modals.js. The other
 *     popup waits until it's needed. The shared link-modals + the
 *     poster-role-picker still load opportunistically.
 *
 * Public surface:
 *   • window.ensurePopupBundle()   — load every popup script (used by
 *     the idle preloader; harmless if called repeatedly).
 *   • window.openPerformerPopup()  — stub that loads only what's needed
 *     for the performer popup and then dispatches.
 *   • window.openStudioPopup()     — same for the studio popup.
 *   • window.ensurePosterRolePicker() — load poster-role-picker on
 *     demand (called from the performer popup's headshot click).
 */
(function () {
  'use strict';

  /** Cache-bust token kept in sync with the rest of the static JS. */
  var V = '20261014-navigation-2';

  /** Per-popup script lists. link-modals.js is shared by both. */
  var SCRIPTS = {
    'performer-popup': '/static/performer-popup.js?v=20261219-performer-source',
    'studio-popup':    '/static/studio-popup.js?v=20261201-filing-modes',
    'link-modals':     '/static/link-modals.js?v=20261214-profile-search',
    'poster-roles':    '/static/poster-role-picker.js?v=20261207-crop-apply',
  };

  /** Cache promises by URL so a second caller awaits the first load's
   * completion instead of short-circuiting. The previous version
   * checked `document.querySelector('script[data-ts-popup=...]')` and
   * resolved if the tag existed, but a script tag in DOM doesn't mean
   * the script has parsed/executed — a second await could resolve
   * BEFORE `window.openPosterRolePicker` was assigned, sending the
   * performer popup's headshot-click fallback to /library.
   */
  var scriptPromises = {};
  var openGeneration = 0;
  window.addEventListener('pagehide', function () { openGeneration++; });
  document.addEventListener('keydown', function (event) {
    if (event.key === 'Escape') openGeneration++;
  }, true);
  function loadError(error) {
    window.dispatchEvent(new CustomEvent('ts-popup-load-error', {detail: {message: error.message || 'Could not open this record.'}}));
    if (typeof window.toast === 'function') window.toast('Could not open this record. Please try again.', {kind: 'error'});
  }

  function loadScript(src) {
    if (scriptPromises[src]) return scriptPromises[src];
    scriptPromises[src] = new Promise(function (resolve, reject) {
      var s = document.querySelector('script[data-ts-popup="' + src + '"]');
      if (s && s.dataset.tsPopupLoaded === '1') { resolve(); return; }
      var fresh = !s;
      if (!s) {
        s = document.createElement('script');
        s.src = src;
        s.async = false;
        s.setAttribute('data-ts-popup', src);
      }
      var timer = setTimeout(function () { fail(new Error('Viewer download timed out. Please retry.')); }, 30000);
      function clean() {
        clearTimeout(timer);
        s.removeEventListener('load', loaded);
        s.removeEventListener('error', failed);
      }
      function loaded() { clean(); s.dataset.tsPopupLoaded = '1'; resolve(); }
      function fail(error) { clean(); s.remove(); delete scriptPromises[src]; reject(error); }
      function failed() { fail(new Error('Failed to load the viewer. Please retry.')); }
      s.addEventListener('load', loaded, {once: true});
      s.addEventListener('error', failed, {once: true});
      if (fresh) document.head.appendChild(s);
    });
    return scriptPromises[src];
  }

  /** Load each requested src in parallel; throws if any single load
   * errors. Used by both the targeted (performer-only or studio-only)
   * loaders and the full preload. */
  function loadAllParallel(srcs) {
    return Promise.all(srcs.map(loadScript));
  }

  /** Loads only what the performer popup needs. */
  function ensurePerformerPopup() {
    if (window._performerPopupInited) return Promise.resolve();
    return loadAllParallel([SCRIPTS['performer-popup'], SCRIPTS['link-modals']]);
  }

  /** Loads only what the studio popup needs. */
  function ensureStudioPopup() {
    if (typeof window.openStudioPopup === 'function' && window._studioPopupLoaded) {
      return Promise.resolve();
    }
    return loadAllParallel([SCRIPTS['studio-popup'], SCRIPTS['link-modals']]);
  }

  /** Full preload — used at idle and by call sites that don't know
   * which popup they'll need. Parallel across every script. */
  function ensurePopupBundle() {
    if (window._performerPopupInited && window._studioPopupLoaded) {
      return Promise.resolve();
    }
    return loadAllParallel([
      SCRIPTS['performer-popup'],
      SCRIPTS['studio-popup'],
      SCRIPTS['link-modals'],
    ]).then(function () {
      // Poster-role-picker isn't required for popup boot — it's lazily
      // pulled in when the user clicks the headshot. Preload it after
      // the popups so a quick headshot click after open doesn't race
      // with the first script tag load.
      return loadScript(SCRIPTS['poster-roles']).catch(function () {});
    });
  }

  function ensurePosterRolePicker() {
    if (typeof window.openPosterRolePicker === 'function') {
      return Promise.resolve();
    }
    return loadScript(SCRIPTS['poster-roles']);
  }
  window.ensurePosterRolePicker = ensurePosterRolePicker;
  window.ensurePopupBundle = ensurePopupBundle;

  /** Stub that loads the targeted bundle then calls the real popup
   * function once the script tags have executed. We tag each stub with
   * `_stubs[name]` so the post-load identity check `fn !== stub` short-
   * circuits the recursion that would otherwise happen when the real
   * implementation hasn't replaced the stub yet (race). */
  function stubPopup(name, ensureFn) {
    return function (opts) {
      var generation = ++openGeneration;
      return ensureFn().then(function () {
        if (generation !== openGeneration) return;
        var fn = window[name];
        if (typeof fn === 'function' && fn !== stubPopup._stubs[name]) {
          return fn(opts);
        }
      }).catch(function (error) {
        if (generation === openGeneration) loadError(error);
      });
    };
  }
  stubPopup._stubs = {};

  if (typeof window.openPerformerPopup !== 'function') {
    stubPopup._stubs.openPerformerPopup = stubPopup('openPerformerPopup', ensurePerformerPopup);
    window.openPerformerPopup = stubPopup._stubs.openPerformerPopup;
  }
  if (typeof window.openStudioPopup !== 'function') {
    stubPopup._stubs.openStudioPopup = stubPopup('openStudioPopup', ensureStudioPopup);
    window.openStudioPopup = stubPopup._stubs.openStudioPopup;
  }

  /** Click-time fallback: if the user clicks a `[data-performer-link]`
   * before idle preload completes, the click bubbles here and we
   * dispatch through the performer-targeted ensure. Same for studio. */
  document.addEventListener('click', function (e) {
    if (window._performerPopupInited) return;
    var link = e.target && e.target.closest && e.target.closest('[data-performer-link]');
    if (!link) return;
    e.preventDefault();
    e.stopImmediatePropagation();
    var generation = ++openGeneration;
    ensurePerformerPopup().then(function () {
      if (generation !== openGeneration || !link.isConnected) return;
      link.dispatchEvent(new MouseEvent('click', { bubbles: true, cancelable: true }));
    }).catch(function (error) {
      if (generation === openGeneration) loadError(error);
    });
  }, true);

  /** Idle preload — every page outside /library reaches here without
   * the popup bundle on disk, so the first popup click pays a
   * ~3-script load cost (sequential awaits over a few hundred KB).
   * Kick off the load when the browser is idle so the first click
   * lands on a warm bundle. requestIdleCallback when available; falls
   * back to a 1.5s setTimeout. Network errors are swallowed because
   * the click-time loader will retry. */
  function _idlePreload() {
    try { ensurePopupBundle().catch(function () {}); } catch (_) {}
  }
  if (typeof window.requestIdleCallback === 'function') {
    window.requestIdleCallback(_idlePreload, { timeout: 3000 });
  } else {
    setTimeout(_idlePreload, 1500);
  }
})();
