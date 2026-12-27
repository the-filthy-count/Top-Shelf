/* Read requests owned by a dialog. Closing (including generic Escape)
 * aborts these reads; save/grab/file mutations deliberately use normal fetch. */
(function () {
  const scopes = new Map();
  function visible(el) {
    return el && !el.hidden && el.style.display !== 'none' &&
      (el.open || el.classList.contains('open') || el.classList.contains('is-open') || el.style.display === 'flex' || el.style.display === 'block');
  }
  window.tsCancelModalLoads = function (owner) {
    const scope = scopes.get(owner);
    if (!scope) return;
    scope.requests.forEach(controller => controller.abort());
    scope.requests.clear();
  };
  window.tsModalFetch = async function (owner, url, options = {}) {
    let scope = scopes.get(owner);
    const el = typeof owner === 'string' ? document.getElementById(owner) : owner;
    if (!scope || scope.el !== el) {
      window.tsCancelModalLoads(owner);
      scope?.observer?.disconnect();
      if (scope?.cleanup) scope.el?.removeEventListener('close', scope.cleanup);
      scope = {el, requests: new Map(), wasOpen: visible(el)};
      const cleanup = () => {
        const open = visible(el);
        if (scope.wasOpen && !open) {
          window.tsCancelModalLoads(owner);
          scope.closed = true;
          el.querySelectorAll('img').forEach(img => {
            // Permanent button artwork survives reopening the dialog. Only
            // record-specific images need their outstanding loads cancelled.
            const src = img.getAttribute('src') || '';
            const url = new URL(src, location.href);
            if (url.origin === location.origin && /^\/static\/(logos|icons)\//.test(url.pathname)) return;
            img.onload = null;
            img.onerror = null;
            img.removeAttribute('src');
            img.removeAttribute('srcset');
          });
          el.querySelectorAll('.ts-prowlarr-embed, .mobile-record-downloads').forEach(host => window.unmountEmbeddedProwlarrSearch?.(host));
        }
        scope.wasOpen = open;
      };
      scope.cleanup = cleanup;
      scope.observer = new MutationObserver(cleanup);
      if (el) {
        scope.observer.observe(el, {attributes:true, attributeFilter:['class','style','open','hidden']});
        el.addEventListener('close', cleanup);
      }
      scopes.set(owner, scope);
    }
    if (visible(el)) { scope.closed = false; scope.wasOpen = true; }
    if (scope.closed) throw new DOMException('Dialog closed', 'AbortError');
    // Replacing the same request supersedes its previous result.
    const key = new URL(url, location.href).href;
    scope.requests.get(key)?.abort();
    const controller = new AbortController();
    scope.requests.set(key, controller);
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(60000), ...(options.signal ? [options.signal] : [])]);
    const release = () => {
      if (scope.requests.get(key) === controller) scope.requests.delete(key);
    };
    let response;
    try {
      response = await fetch(url, {...options, signal});
      signal.throwIfAborted();
    } catch (error) {
      release();
      throw error;
    }
    // Keep cancellation active through body consumption, then release the
    // controller. Repeated searches must not retain every completed request.
    for (const method of ['json', 'text', 'blob', 'arrayBuffer', 'formData']) {
      if (typeof response[method] !== 'function') continue;
      const consume = response[method].bind(response);
      response[method] = async () => {
        try {
          signal.throwIfAborted();
          const data = await consume();
          signal.throwIfAborted();
          return data;
        } finally {
          release();
        }
      };
    }
    return response;
  };
  window.addEventListener('pagehide', () => scopes.forEach((_, owner) => window.tsCancelModalLoads(owner)));
})();

// Return keyboard users to the control that opened a record, without
// jumping the underlying page or stealing focus from a newer dialog.
(function () {
  const triggers = new WeakMap();
  window.tsPopupOpened = function (overlay) {
    if (!overlay || triggers.has(overlay)) return;
    const trigger = document.activeElement;
    triggers.set(overlay, trigger && !overlay.contains(trigger) ? trigger : null);
    overlay.querySelector('[aria-label="Close"], .performer-popup-close, .studio-popup-close, .movie-detail-close')?.focus({preventScroll: true});
  };
  window.tsPopupClosed = function (overlay) {
    if (!overlay) return;
    const trigger = triggers.get(overlay);
    triggers.delete(overlay);
    const active = document.activeElement;
    if (active !== document.body && !overlay.contains(active)) return;
    if (trigger?.isConnected && trigger.getClientRects().length) trigger.focus({preventScroll: true});
  };
})();

// HTML escaping
function esc(str) {
  return String(str || '').replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;').replace(/"/g, '&quot;');
}

// Backend stamps log lines with an ISO 8601 UTC prefix
// (``2026-05-29T01:00:49Z``) so the wire format is unambiguous about
// timezone. Frontend reformats to the browser's local clock so the
// user sees "their" time even when the server runs in UTC.
//
// Display shape is ``MM-DD HH:MM:SS`` — compact (14 chars vs 20 for
// the wire prefix) but keeps the date visible so a multi-day log
// doesn't make "Tuesday 09:00" and "Wednesday 09:00" indistinguishable.
//
// Lines that don't carry the ISO prefix (legacy, hand-rolled, or the
// scheduler's "—" separators) pass through untouched.
const _TS_LOG_PREFIX_RE = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})Z\s([\s\S]*)$/;
function tsLogFormatLine(line) {
  const s = String(line == null ? '' : line);
  const m = _TS_LOG_PREFIX_RE.exec(s);
  if (!m) return s;
  const d = new Date(Date.UTC(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]));
  if (isNaN(d.getTime())) return s;
  const pad = n => String(n).padStart(2, '0');
  const stamp = `${pad(d.getMonth() + 1)}-${pad(d.getDate())} ${pad(d.getHours())}:${pad(d.getMinutes())}:${pad(d.getSeconds())}`;
  return `${stamp} ${m[7]}`;
}
window.tsLogFormatLine = tsLogFormatLine;

/** Rik spike-bar loader markup. Optional extra class(es), e.g. `loader--btn`. */
function loaderHtml(extraClass) {
  const cls = extraClass ? 'loader ' + extraClass : 'loader';
  return '<span class="' + cls + '" role="status" aria-label="Loading"></span>';
}
window.loaderHtml = loaderHtml;

/** Menu-icon modifier for each route (matches header `ts-nav-icon--*`). */
const TS_PAGE_NAV_ICON = {
  queue: 'queue',
  downloads: 'downloads',
  index: 'index',
  scenes: 'scenes',
  discover: 'discover',
  library: 'library',
  news: 'news',
  health: 'health',
  settings: 'settings',
  log: 'list',
};

/**
 * Ensure a title node has icon + text (+ optional meta) markup.
 * Safe to call repeatedly — only rebuilds when the icon modifier changes.
 */
function tsEnsurePageTitle(el, iconMod, text, metaHtml) {
  if (!el) return;
  const mod = iconMod || 'scenes';
  el.classList.add('ts-page-title');
  if (!el.querySelector('.ts-page-title__icon')) {
    el.innerHTML =
      '<i class="ts-page-title__icon ts-nav-icon ts-nav-icon--' + esc(mod) + '" aria-hidden="true"></i>' +
      '<span class="ts-page-title__text"></span>';
  } else {
    const ico = el.querySelector('.ts-page-title__icon');
    if (ico) ico.className = 'ts-page-title__icon ts-nav-icon ts-nav-icon--' + mod;
  }
  const textEl = el.querySelector('.ts-page-title__text');
  if (textEl && text != null) textEl.textContent = String(text);
  let metaEl = el.querySelector('.ts-page-title__meta');
  if (metaHtml != null) {
    if (!metaEl) {
      metaEl = document.createElement('span');
      metaEl.className = 'ts-page-title__meta';
      el.appendChild(metaEl);
    }
    metaEl.innerHTML = metaHtml;
  }
}
window.tsEnsurePageTitle = tsEnsurePageTitle;

/** Update only the title text; rebuilds structure if needed. */
function tsSetPageTitleText(el, text, iconMod) {
  if (!el) return;
  if (!el.querySelector('.ts-page-title__text')) {
    tsEnsurePageTitle(el, iconMod || 'scenes', text);
    return;
  }
  if (iconMod) {
    const ico = el.querySelector('.ts-page-title__icon');
    if (ico) ico.className = 'ts-page-title__icon ts-nav-icon ts-nav-icon--' + iconMod;
  }
  const textEl = el.querySelector('.ts-page-title__text');
  if (textEl) textEl.textContent = String(text);
}
window.tsSetPageTitleText = tsSetPageTitleText;

/**
 * Build a small inline gender badge for a performer name. Returns an
 * empty string when the gender is unknown so callers can concatenate
 * unconditionally without worrying about stray spaces. The TPDB /
 * StashDB raw values come through unchanged; this helper normalises
 * them and maps to the three-colour scheme: men blue, women (incl.
 * trans-women) pink, everyone else (intersex / non-binary / trans-men)
 * green. Display only — never used for headshot tiles where the photo
 * is the visual cue.
 */
function genderBadge(gender) {
  const g = String(gender || '').trim().toLowerCase();
  if (!g) return '';
  if (g === 'male' || g === 'm' || g === 'man') {
    return '<i class="fa-solid fa-mars g-badge g-male" title="Male" aria-label="Male"></i>';
  }
  if (g === 'female' || g === 'f' || g === 'woman'
      || g === 'transgender_female' || g === 'trans_female' || g === 'trans-female') {
    return '<i class="fa-solid fa-venus g-badge g-female" title="Female" aria-label="Female"></i>';
  }
  if (g === 'trans' || g === 'transgender' || g === 'transgender_male' || g === 'trans-male') {
    return '<i class="fa-solid fa-transgender g-badge g-other" title="Trans" aria-label="Trans"></i>';
  }
  return '<i class="fa-solid fa-transgender g-badge g-other" title="' + esc(g.replace(/_/g, ' ')) + '" aria-label="Other"></i>';
}

/**
 * Async helper: scan `rootEl` for elements that already carry a
 * `data-perf-name` attribute, fetch their genders in a single batch
 * call, and append the matching `genderBadge(...)` glyph after each
 * name. Used on pages whose rows come from local-DB string columns
 * (history, library tables, queue, favourites) where the renderer
 * had only the performer name and no gender.
 *
 * Idempotent — elements with `data-perf-enriched` set are skipped on
 * subsequent calls. Names that resolve to an empty gender (no library
 * match) get no badge but are still flagged as enriched so we don't
 * keep retrying them.
 *
 * Cached in a module-level Map so navigating between rows that share
 * performers (e.g. a star with 50 scenes in the queue) only hits the
 * backend once per unique name.
 */
window._genderCache = window._genderCache || new Map();
async function enrichPerformerNames(rootEl) {
  if (!rootEl || typeof rootEl.querySelectorAll !== 'function') return;
  const els = rootEl.querySelectorAll('[data-perf-name]:not([data-perf-enriched])');
  if (!els.length) return;
  const need = new Set();
  els.forEach(el => {
    const nm = (el.getAttribute('data-perf-name') || '').trim();
    if (!nm) return;
    if (!window._genderCache.has(nm.toLowerCase())) need.add(nm);
  });
  if (need.size) {
    try {
      const r = await fetch('/api/performers/genders-by-name?names=' + encodeURIComponent([...need].join(',')));
      const d = await r.json();
      const map = (d && d.genders) || {};
      Object.keys(map).forEach(k => {
        window._genderCache.set(String(k).toLowerCase(), map[k] || '');
      });
      // Anything we asked about but didn't get back: cache as unknown
      // so we don't refetch repeatedly.
      need.forEach(n => {
        const k = n.toLowerCase();
        if (!window._genderCache.has(k)) window._genderCache.set(k, '');
      });
    } catch (_) {}
  }
  els.forEach(el => {
    const nm = (el.getAttribute('data-perf-name') || '').trim();
    if (!nm) { el.setAttribute('data-perf-enriched', '1'); return; }
    const g = window._genderCache.get(nm.toLowerCase()) || '';
    if (g) {
      // Append the badge as raw HTML so the glyph renders. The name
      // itself is already escaped by the upstream renderer.
      el.insertAdjacentHTML('beforeend', genderBadge(g));
    }
    el.setAttribute('data-perf-enriched', '1');
  });
}

/**
 * Wrap a comma-separated performer-name string in name-spans tagged
 * for `enrichPerformerNames()`. Each name becomes
 *   `<span data-perf-name="…">…</span>`
 * so a follow-up call to `enrichPerformerNames(rootEl)` can inject
 * gender badges asynchronously. Pure presentation — no fetches here.
 */
/**
 * Per-gender clickability gate. Direct one-to-one mapping between
 * content-filter settings and gender:
 *
 *   FEMALE → cat_solo_female
 *   MALE   → cat_gay (acts as "show male performer pages")
 *   TRANS  → cat_trans
 *
 * Settings are fetched once and cached on window. While the fetch is
 * in flight (and on hard failure) the helper returns `true` so the
 * UI never breaks; once the response lands, subsequent renders apply
 * the gate. Missing/unknown gender → always clickable.
 */
window.performerLinkAllowed = (function () {
  let cached = null;
  let pending = null;
  function load() {
    if (cached) return Promise.resolve(cached);
    if (!pending) {
      pending = fetch('/api/settings', { credentials: 'same-origin' })
        .then(r => r.json())
        .then(s => {
          const on = (v, dflt) => String(v ?? (dflt ? 'true' : 'false')).toLowerCase() === 'true';
          cached = {
            female: on(s.cat_solo_female, true),
            male:   on(s.cat_gay, true),
            trans:  on(s.cat_trans, true),
          };
          return cached;
        })
        .catch(() => {
          cached = { female: true, male: true, trans: true };
          return cached;
        });
    }
    return pending;
  }
  load();
  function _bucketsFromCached(c) {
    // Map the cached per-gender booleans to the backend
    // ALLOWED_GENDER_BUCKETS the /api/metadata/search endpoint expects:
    // {"female", "male", "trans", "other"}. "other" rides on cat_trans
    // since that's the catch-all bucket the existing UI gate uses.
    const out = [];
    if (c.female) out.push('female');
    if (c.male)   out.push('male');
    if (c.trans)  out.push('trans', 'other');
    return out;
  }
  // Promise-returning lookup — guarantees the caller sees the user's
  // actual filter, not the optimistic "all allowed" default that the
  // pre-cache fast-path returns.
  window.performerGenderAllowlist = async function () {
    const c = cached || await load();
    return _bucketsFromCached(c);
  };
  return function (gender) {
    if (!gender) return true;
    if (!cached) { load(); return true; }
    const g = String(gender).toUpperCase();
    if (g === 'FEMALE' || g === 'F' || g === 'CIS_FEMALE' || g === 'WOMAN') return cached.female;
    if (g === 'MALE' || g === 'M' || g === 'CIS_MALE' || g === 'MAN') return cached.male;
    if (g.includes('TRANS') || g === 'NON_BINARY' || g === 'NONBINARY' || g === 'INTERSEX' || g === 'OTHER') return cached.trans;
    return true;
  };
})();

/**
 * Build the data-* attributes that turn a span into a popup link.
 * Returns an empty string (no attributes, no clickability) when the
 * caller's gender is excluded by the user's content filter — see
 * `performerLinkAllowed` above for the per-gender mapping.
 *
 * Optional opts:
 *   gender        — 'FEMALE'|'MALE'|'TRANS'|… (gates clickability)
 *   stashId       — StashDB / FansDB performer UUID
 *   libraryRowId  — favourite_entities.id when known
 *   tpdbId        — ThePornDB performer id (used by the popup
 *                   endpoint to scrape the right TPDB profile when
 *                   the click came from a TPDB-sourced scene)
 */
window.performerLinkAttrs = function (name, opts = {}) {
  if (!name) return '';
  const record = opts.record || {};
  if (record.is_performer_site || record.is_parent === false || record.site_id ||
      /(?:\/|%2f)performer_site(?:\/|%2f)/i.test(String(record.image || record.thumbnail || ''))) return '';
  if (opts.gender && !window.performerLinkAllowed(opts.gender)) return '';
  const parts = ['data-performer-link'];
  parts.push(`data-name="${esc(name)}"`);
  if (opts.fansdbId)     parts.push(`data-fansdb-id="${esc(opts.fansdbId)}"`);
  if (opts.javstashId)   parts.push(`data-javstash-id="${esc(opts.javstashId)}"`);
  if (opts.stashId)      parts.push(`data-stash-id="${esc(opts.stashId)}"`);
  if (opts.libraryRowId) parts.push(`data-library-row-id="${esc(opts.libraryRowId)}"`);
  if (opts.tpdbId)       parts.push(`data-tpdb-id="${esc(opts.tpdbId)}"`);
  return parts.join(' ');
};

function performerCsvHtml(csv) {
  if (csv == null) return '';
  const s = String(csv).trim();
  if (!s) return '';
  // CSV has no per-name gender info — gate happens at object-level
  // renderers (renderPerformerList). CSV stays universally clickable.
  return s.split(',').map(n => n.trim()).filter(Boolean).map(n =>
    `<span data-perf-name="${esc(n)}" data-performer-link data-name="${esc(n)}" class="perf-name-link">${esc(n)}</span>`
  ).join(', ');
}

/* ── Search-query word-match highlighting ────────────────────────
 * Used by the Scene Search modal on /queue and /downloads to colour
 * matching words in result-row titles + performer-name CSV. Stop
 * words ("the", "and", "of"...) are dropped so common connectors
 * don't paint the whole row.
 *
 * Match: whole-word, case-insensitive, alphanumerics + apostrophes
 *        only (punctuation ignored).
 * CSS:   `.qs-match` (defined per-page; subtle accent tint + weight bump).
 */
const _QS_STOP_WORDS = new Set([
  'the','and','or','of','a','an','in','on','at','to','for','by','with',
  'from','as','is','be','this','that','it','its','vol','volume','part',
  'parts','scene','scenes','feat','featuring','presents','xxx','vs',
]);
function _qsBuildHighlightSet(...sources) {
  const out = new Set();
  for (const s of sources) {
    if (!s) continue;
    String(s).toLowerCase().split(/[^a-z0-9]+/).filter(Boolean).forEach(w => {
      if (w.length >= 2 && !_QS_STOP_WORDS.has(w)) out.add(w);
    });
  }
  return out;
}
function _qsHighlight(text, words) {
  if (text == null) return '';
  const s = String(text);
  if (!words || !words.size) return esc(s);
  // Walk alternating word / non-word chunks so punctuation is preserved
  // AND escaped, while word matches get wrapped in `.qs-match`.
  const re = /([A-Za-z0-9']+)|([^A-Za-z0-9']+)/g;
  let out = '';
  let m;
  while ((m = re.exec(s)) !== null) {
    if (m[1]) {
      const lc = m[1].toLowerCase();
      if (words.has(lc)) out += `<span class="qs-match">${esc(m[1])}</span>`;
      else out += esc(m[1]);
    } else if (m[2]) {
      out += esc(m[2]);
    }
  }
  return out;
}
/* Mirror of `performerCsvHtml` that runs each name through
 * `_qsHighlight` so matched words colour inside the link spans. Same
 * data attributes so the bio-popover delegate keeps working. */
function _qsPerformerCsvHtml(csv, words) {
  if (csv == null) return '';
  const s = String(csv).trim();
  if (!s) return '';
  return s.split(',').map(n => n.trim()).filter(Boolean).map(n =>
    `<span data-perf-name="${esc(n)}" data-performer-link data-name="${esc(n)}" class="perf-name-link">${_qsHighlight(n, words)}</span>`
  ).join(', ');
}

/* ── Library-phrase highlighting ─────────────────────────────────
 * Page surfaces that show raw filenames or release titles with no
 * per-row metadata (RSS feed tiles, Prowlarr search rows, download
 * client rows, /scenes feed cards) lean on the library's own
 * vocabulary to decide which words deserve `.qs-match`.
 *
 * Originally we tokenised every name + alias into individual words,
 * but multi-word entities ("Hard Anal", "Mia Khalifa") leaked common
 * English fragments — "hard", "her", "case", "off" — that then
 * painted random words across unrelated titles.
 *
 * Phrase matching fixes that: each library entity contributes ONE
 * phrase. A multi-word phrase only paints when ALL its words appear
 * consecutively (separated by any non-alphanumeric run, so spacing /
 * punctuation variations still match). Single-word entities still
 * paint as a whole word.
 *
 * Cache shape:
 *   window._libraryPhrasesLc   — array of {regex} — one regex per name/alias
 *   window._libraryStudioNamesLc — Set of folder names (filter helper)
 *   window._libraryTokensLc    — kept for backwards compat, populated
 *                                with single-word entity tokens only */
window._libraryStudioNamesLc = window._libraryStudioNamesLc || new Set();
window._libraryPhrasesLc     = window._libraryPhrasesLc     || [];
window._libraryTokensLc      = window._libraryTokensLc      || new Set();
// Lookup table from a normalised phrase key (lowercase, single-spaced)
// to the entity entry that produced it: {kind, name, rowId}. Used by
// _libraryHighlight to decide whether the matched span should carry
// data-performer-link, data-studio-link, or stay plain (vices).
// Aliases share the entry of their primary; the key is whatever was
// ingested, so an alias hit lands on the same canonical row.
window._libraryEntryByKey    = window._libraryEntryByKey    || new Map();
// Raw lowercased name lookup for non-Latin scripts (Japanese kanji,
// Cyrillic, etc.) that the token-based regex highlighter can't match.
// Stores both folder_name and any alias verbatim (whitespace-collapsed,
// lowercased) → entity entry. Lets callers ask "is this exact star
// name in my library?" without going through tokenization, which would
// strip every non-[a-z0-9] character to empty.
window._libraryEntryByName   = window._libraryEntryByName   || new Map();

const _LIB_RE_ESC = /[.*+?^${}()|[\]\\]/g;
function _libEscRe(s) { return String(s).replace(_LIB_RE_ESC, '\\$&'); }

let _libraryTokensInflight = null;
// Result cache. The library token set (performer / studio / vice
// names + aliases) only changes when the user manually adds/removes
// a favourite — fetching the full /api/favourites payload (which can
// be 2-5 MB and runs filesystem stats per row) on every page tab
// switch was the single biggest tax on /downloads sub-tab transitions
// and /news refresh. 10-minute TTL is a pragmatic balance: name
// highlighting catches up within minutes of a favourite being added
// elsewhere, and callers that know they mutated favourites can
// force-bust via `_refreshLibraryTokens(true)` or the exported
// `window._invalidateLibraryTokens()` helper.
let _libraryTokensFetchedAt = 0;
const _LIB_TOKENS_TTL_MS = 10 * 60 * 1000;
function _invalidateLibraryTokens() { _libraryTokensFetchedAt = 0; }
window._invalidateLibraryTokens = _invalidateLibraryTokens;
function _refreshLibraryTokens(force) {
  if (_libraryTokensInflight) return _libraryTokensInflight;
  // Cache hit — caller gets an already-resolved promise, no fetch
  // fires. Window globals (`_libraryStudioNamesLc`, `_libraryTokensLc`,
  // `_libraryPhrasesLc`, `_libraryEntryByKey`) stay populated from
  // the previous run.
  if (!force
      && _libraryTokensFetchedAt > 0
      && Date.now() - _libraryTokensFetchedAt < _LIB_TOKENS_TTL_MS
      && window._libraryEntryByKey) {
    return Promise.resolve();
  }
  _libraryTokensInflight = (async () => {
    try {
      // Only the studio/performer/vice ingesters run below, so skip
      // fetching movies+jav rows — halves the payload for pages that
      // just need the highlight-token cache (/news, /downloads, /scenes).
      const r = await fetch('/api/favourites?kinds=studio,performer,vice', { credentials: 'same-origin' });
      const d = await r.json();
      const studioSet = new Set();
      const singleTokens = new Set();
      const phraseEntries = []; // [{tokens: [...], len: N, kind, name, rowId}]
      const phraseSeen = new Set();
      const entryByKey = new Map();
      const entryByName = new Map();

      const ingest = (raw, isAlias, entityKind, primaryName, rowId) => {
        if (!raw) return;
        const trimmed = String(raw).trim();
        if (!trimmed) return;
        // Raw whitespace-collapsed lowercased name — works for any
        // script (Japanese, Cyrillic, etc.) where the [a-z0-9]
        // tokenizer below produces nothing. Lets the scene-popup star
        // row check membership without depending on phrase regex
        // assembly. Stored unconditionally for performers so
        // `_libraryHasPerformerName` covers JP names too.
        const rawKey = trimmed.toLowerCase().replace(/\s+/g, ' ');
        if (entityKind === 'performer' && rawKey && !entryByName.has(rawKey)) {
          entryByName.set(rawKey, {
            kind: 'performer',
            name: primaryName || trimmed,
            rowId: rowId || null,
          });
        }
        const tokens = trimmed.toLowerCase()
          .split(/[^a-z0-9]+/)
          .filter(Boolean);
        if (!tokens.length) return;
        // Single-word aliases like "Violet" or "Daisy" are common
        // English / first-name fragments that paint unrelated titles
        // (a performer aliased "Violet" would match every release
        // mentioning the colour). Drop them — only the primary name
        // gets to be a single-word matcher.
        if (isAlias && tokens.length === 1) return;
        // Skip phrases that are entirely stop words ("the", "of", …) —
        // they'd paint absolutely everything.
        if (tokens.every(t => _QS_STOP_WORDS.has(t))) return;
        const key = tokens.join(' ');
        if (phraseSeen.has(key)) return;
        phraseSeen.add(key);
        if (tokens.length === 1) {
          // Drop single tokens that are stop words OR shorter than 2
          // chars — same filter as `_qsBuildHighlightSet` so the
          // fall-through token set stays high-signal.
          const t = tokens[0];
          if (t.length < 2 || _QS_STOP_WORDS.has(t)) return;
          singleTokens.add(t);
        }
        phraseEntries.push({ tokens, len: trimmed.length });
        // Aliases keep the entity's primary name + row id so the popup
        // resolves to the canonical row even when the green text was
        // an alias hit ("Mia" → main entry "Mia Khalifa").
        entryByKey.set(key, {
          kind: entityKind,
          name: primaryName || trimmed,
          rowId: rowId || null,
        });
      };

      for (const s of (d.studios || [])) {
        const nm = String(s.folder_name || '').trim();
        const dn = String(s.display_name || s.name || '').trim();
        const primary = dn || nm;
        const rid = s.id || s.row_id || null;
        if (nm) studioSet.add(nm.toLowerCase());
        if (dn) studioSet.add(dn.toLowerCase());
        ingest(nm, false, 'studio', primary, rid);
        ingest(dn, false, 'studio', primary, rid);
        for (const a of (s.aliases || [])) ingest(a, true, 'studio', primary, rid);
      }
      for (const p of (d.performers || [])) {
        const primary = String(p.name || '').trim();
        const rid = p.id || p.row_id || null;
        ingest(p.name, false, 'performer', primary, rid);
        for (const a of (p.aliases || [])) ingest(a, true, 'performer', primary, rid);
      }
      for (const v of (d.vices || [])) {
        const primary = String(v.name || '').trim();
        const rid = v.id || v.row_id || null;
        ingest(v.name, false, 'vice', primary, rid);
        for (const a of (v.aliases || [])) ingest(a, true, 'vice', primary, rid);
      }

      // Sort longest-first so the combined regex matches longer
      // phrases preferentially (regex alternation is left-to-right).
      phraseEntries.sort((a, b) => b.len - a.len);

      window._libraryStudioNamesLc = studioSet;
      window._libraryTokensLc = singleTokens;
      window._libraryPhrasesLc = phraseEntries;
      window._libraryEntryByKey = entryByKey;
      window._libraryEntryByName = entryByName;
      _libraryTokensFetchedAt = Date.now();
    } catch (_) { /* keep stale cache */ }
    finally { _libraryTokensInflight = null; }
  })();
  return _libraryTokensInflight;
}

/* Build (and cache) a single combined regex that matches any library
 * phrase. Re-built whenever `_libraryPhrasesLc` is replaced. The
 * `[^A-Za-z0-9']+` separator between tokens lets us match across
 * punctuation / hyphenation variants — e.g. phrase "Mia Khalifa"
 * still hits "mia-khalifa" or "Mia.Khalifa". */
let _libraryRegexCache = { phrases: null, regex: null };
function _libraryCombinedRegex() {
  const phrases = window._libraryPhrasesLc;
  if (_libraryRegexCache.phrases === phrases && _libraryRegexCache.regex !== null) {
    return _libraryRegexCache.regex;
  }
  if (!phrases || !phrases.length) {
    _libraryRegexCache = { phrases, regex: null };
    return null;
  }
  const parts = phrases.map(p => p.tokens.map(_libEscRe).join("[^A-Za-z0-9']+"));
  const re = new RegExp("\\b(?:" + parts.join('|') + ")\\b", 'gi');
  _libraryRegexCache = { phrases, regex: re };
  return re;
}

/* Resolve a library match back to its source entry. The combined regex
 * matches across `[^A-Za-z0-9']+` separators (so "mia.khalifa" hits
 * the "mia khalifa" phrase), so we tokenise the matched text the same
 * way the cache was tokenised and look up the canonical key. Returns
 * null when no entry is found (regex matched but cache was rebuilt
 * mid-render, etc.) — caller falls back to a plain `.qs-match` span. */
function _libraryEntryForMatch(matchedText) {
  const map = window._libraryEntryByKey;
  if (!map || !map.size) return null;
  const tokens = String(matchedText || '').toLowerCase().split(/[^a-z0-9]+/).filter(Boolean);
  if (!tokens.length) return null;
  return map.get(tokens.join(' ')) || null;
}

/**
 * "Is this exact star name in my library?" — works for Latin and
 * non-Latin scripts. Returns the matching library entry
 * ({kind, name, rowId}) or null. Falls through the tokenized lookup
 * when that yields nothing (Japanese, Cyrillic, …) by hitting the
 * raw-name map populated by ``ingest`` in `_loadLibraryTokens`.
 */
window.libraryEntryForPerformerName = function (name) {
  const s = String(name || '').trim();
  if (!s) return null;
  const tokenized = _libraryEntryForMatch(s);
  if (tokenized && tokenized.kind === 'performer') return tokenized;
  const byName = window._libraryEntryByName;
  if (byName && byName.size) {
    const key = s.toLowerCase().replace(/\s+/g, ' ');
    return byName.get(key) || null;
  }
  return null;
};

/* Build the highlight span for a single match. Performer entries get
 * `data-performer-link` so the global delegated handler in
 * performer-popup.js opens the universal popup; studio entries get
 * `data-studio-link` for studio-popup.js. Vices and unknown matches
 * stay as plain `.qs-match` so they paint green but don't trap clicks
 * on the surrounding text — vices have no popup yet. */
function _libraryMatchSpan(matchedText) {
  const entry = _libraryEntryForMatch(matchedText);
  const safe = esc(matchedText);
  if (!entry) return `<span class="qs-match">${safe}</span>`;
  const ridAttr = entry.rowId ? ` data-library-row-id="${entry.rowId}"` : '';
  if (entry.kind === 'performer') {
    return `<span data-performer-link data-name="${esc(entry.name)}"${ridAttr} class="qs-match qs-match--perf">${safe}</span>`;
  }
  if (entry.kind === 'studio') {
    return `<span data-studio-link data-name="${esc(entry.name)}"${ridAttr} class="qs-match qs-match--studio">${safe}</span>`;
  }
  return `<span class="qs-match">${safe}</span>`;
}

// Release-only vice highlighting. Match configured tag names, never provider IDs.
let _releaseViceRegex = null;
let _releaseViceLoad = null;
let _releaseViceChecked = 0;
function _buildReleaseViceRegex(vices) {
  const phrases = new Set();
  for (const vice of Array.isArray(vices) ? vices : []) {
    for (const tag of Array.isArray(vice.tags) ? vice.tags : []) {
      const name = String(typeof tag === 'string' ? tag : tag?.name || '').trim();
      if (name) phrases.add(name.toLocaleLowerCase());
    }
  }
  const escape = value => value.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  const alternatives = [...phrases].sort((a,b)=>b.length-a.length).map(name =>
    name.split(/[\s._-]+/u).filter(Boolean).map(escape).join('[\\s._-]+')).filter(Boolean);
  return alternatives.length ? new RegExp('(?<![\\p{L}\\p{N}])(?:' + alternatives.join('|') + ')(?![\\p{L}\\p{N}])', 'giu') : null;
}
function _loadReleaseViceTags() {
  if (_releaseViceLoad || Date.now() - _releaseViceChecked < 60000) return;
  _releaseViceChecked = Date.now();
  _releaseViceLoad = fetch('/api/vices', {signal:AbortSignal.timeout(10000)})
    .then(response => { if (!response.ok) throw Error('Vice tags unavailable'); return response.json(); })
    .then(data => {
      _releaseViceRegex = _buildReleaseViceRegex(data.vices);
      document.querySelectorAll('.ts-prowlarr-title,.rss-tile-title,.dl-pr-title').forEach(node => {
        node.innerHTML = _releaseTitleHighlight(node.textContent,
          node.matches('.ts-prowlarr-title') ? esc : _libraryHighlight);
      });
    })
    .catch(() => { /* Optional decoration must not hold up search results. */ })
    .finally(() => { _releaseViceLoad = null; });
}
function _releaseTitleHighlight(text, renderPlain = _libraryHighlight) {
  _loadReleaseViceTags();
  const value = String(text ?? '');
  if (!_releaseViceRegex) return renderPlain(value);
  _releaseViceRegex.lastIndex = 0;
  let html = '', cursor = 0, match;
  while ((match = _releaseViceRegex.exec(value)) !== null) {
    html += renderPlain(value.slice(cursor, match.index));
    html += '<span class="release-vice-tag" style="color:#ff6b1a">' + esc(match[0]) + '</span>';
    cursor = match.index + match[0].length;
  }
  return html + renderPlain(value.slice(cursor));
}

function _libraryHighlight(text) {
  if (text == null) return '';
  const s = String(text);
  if (!s) return '';
  const re = _libraryCombinedRegex();
  if (!re) return esc(s);
  re.lastIndex = 0;
  let out = '';
  let cursor = 0;
  let m;
  while ((m = re.exec(s)) !== null) {
    if (m.index > cursor) out += esc(s.slice(cursor, m.index));
    out += _libraryMatchSpan(m[0]);
    cursor = m.index + m[0].length;
    if (m[0].length === 0) re.lastIndex++; // safety against zero-width
  }
  if (cursor < s.length) out += esc(s.slice(cursor));
  return out;
}

function _studioIfInLibrary(name) {
  const s = String(name || '').trim();
  if (!s) return '';
  return window._libraryStudioNamesLc.has(s.toLowerCase()) ? s : '';
}

/* Combined highlight: library phrases take priority (multi-word
 * matches paint first), then `_qsHighlight` runs per-row tokens on
 * whatever gaps the phrase pass left untouched. Used by surfaces
 * that have BOTH per-row metadata to highlight (this scene's
 * performers / studio) AND want to surface other library entities
 * mentioned in the title. */
function _libraryAndTokenHighlight(text, extraTokens) {
  if (text == null) return '';
  const s = String(text);
  if (!s) return '';
  const tokenize = (chunk) => (extraTokens && extraTokens.size && typeof _qsHighlight === 'function')
    ? _qsHighlight(chunk, extraTokens)
    : esc(chunk);
  const re = _libraryCombinedRegex();
  if (!re) return tokenize(s);
  re.lastIndex = 0;
  let out = '';
  let cursor = 0;
  let m;
  while ((m = re.exec(s)) !== null) {
    if (m.index > cursor) out += tokenize(s.slice(cursor, m.index));
    out += _libraryMatchSpan(m[0]);
    cursor = m.index + m[0].length;
    if (m[0].length === 0) re.lastIndex++;
  }
  if (cursor < s.length) out += tokenize(s.slice(cursor));
  return out;
}

/**
 * Render a performer-name list with gender badges appended after each
 * name. Accepts either an array of `{name, gender}` objects (preferred,
 * via the backend's `display_performers` field) or an array of plain
 * strings (the legacy `hover_performers`/comma-split fallback, where
 * gender is unknown so no badge is drawn).
 */
function renderPerformerList(list, sep) {
  const _sep = sep == null ? ', ' : sep;
  if (!Array.isArray(list) || !list.length) return '';
  return list.map(function (p) {
    if (p && typeof p === 'object') {
      const name = String(p.name || '').trim();
      if (!name) return '';
      const attrs = window.performerLinkAttrs(name, {
        gender:        p.gender,
        stashId:       p.id || p.stash_id,
        libraryRowId:  p.row_id || p.library_row_id,
      });
      const cls = attrs ? ' class="perf-name-link"' : '';
      return `<span${attrs ? ' ' + attrs : ''}${cls}>${esc(name)}</span>` + genderBadge(p.gender);
    }
    const name = String(p || '').trim();
    if (!name) return '';
    return `<span data-performer-link data-name="${esc(name)}" class="perf-name-link">${esc(name)}</span>`;
  }).filter(Boolean).join(_sep);
}

/** Preserve the six-character LED strip, including its blank leading cells. */
function padSkyCounter(value) {
  const text = value == null ? '' : String(value).replace(/[,\s]/g, '');
  return text.padStart(6, ' ');
}

// Normalize counter updates and fit them to a stable six-digit capacity.

(function initSkyCounterAutopad() {
  if (typeof document === 'undefined') return;

  /* Cache of the last successful fit per element so repeat calls with
   * unchanged parent-width + text are O(1). Without this, every time
   * a panel re-renders (e.g. perfApplyFilter updating tbody, or the
   * perfUpdateSummary batch touching 9 tiles back-to-back) we'd re-do
   * the 18-iter binary-search on each counter and layout-thrash the
   * page into a visible hang. */
  const fitState = new WeakMap();

  /* Pending-fit set + rAF scheduler. Rapid-fire fit triggers (a burst
   * of textContent writes from perfUpdateSummary, a panel opening
   * that fires ResizeObserver on every child card, etc.) coalesce
   * into a single fit per animation frame per element. */
  const pending = new Set();
  let rafHandle = 0;
  function flushPending() {
    rafHandle = 0;
    const batch = Array.from(pending);
    pending.clear();
    for (const el of batch) fitSkyCounterNow(el);
  }
  function scheduleFit(el) {
    if (!el) return;
    pending.add(el);
    if (!rafHandle) rafHandle = requestAnimationFrame(flushPending);
  }

  /**
   * Fit the 6-char strip to the parent tile's width via a single
   * linear-scale measurement. LEDBDREV is monospaced, so scrollWidth
   * scales linearly with font-size — measure once at a reference
   * size, compute the target from the ratio. This is critical for
   * performance: the previous binary-search approach forced 18
   * synchronous layouts per fit (write fontSize → read scrollWidth,
   * repeat), which compounded into multi-second hangs when a burst of
   * updates hit 9+ counters at once (e.g. perfUpdateSummary on
   * /health). One measurement + one write = 2 layouts per fit.
   */
  const REF_FONT_SIZE = 40;   // px probe value — arbitrary, cancels out
  //: Six-glyph probe string for worst-case width measurement. LEDBDREV
  //: renders the space character narrower than a digit (no tabular-nums
  //: guarantee for whitespace), so measuring the padded placeholder
  //: "     0" yields a tiny scrollWidth and blows the computed font-size
  //: up to the 160px clamp — visibly overflowing neighbouring tiles on
  //: first load. A string of six zeros measures the maximum width the
  //: tile ever needs to accommodate and keeps the fit stable regardless
  //: of current value.
  const FIT_PROBE = '000000';
  function fitSkyCounterNow(el) {
    const parent = el && el.parentElement;
    if (!parent) return;
    const style = getComputedStyle(el);
    const limit = el.clientWidth - parseFloat(style.paddingLeft || 0)
      - parseFloat(style.paddingRight || 0) - 4; // Fit inside the counter's content box.
    if (limit <= 0) return;
    /* Belt-and-braces: re-pad to 6 chars before measuring. A race between
     * `setText(...)` writing an unpadded digit and the MutationObserver
     * microtask padding it can catch the ResizeObserver measuring a
     * single-glyph scrollWidth, which scales the font-size to 6× target
     * (and clamps to the 160px ceiling — the giant digit the user sees
     * on tab switch). Padding here keeps the baseline stable regardless
     * of which observer fires first. */
    const rawContent = el.textContent || '';
    const padded = padSkyCounter(rawContent);
    if (rawContent !== padded) el.textContent = padded;
    /* Cache hit: same parent width = nothing to re-measure. We key on
     * available width and probe — the six-digit fit is content-independent
     * (any 6-glyph value fits the same target size), so no need to
     * re-measure on every textContent change. */
    // Range rectangles include CSS zoom; clientWidth and font-size do not.
    // Convert glyph measurements back to layout pixels before fitting.
    const renderedScale = el.offsetWidth ? el.getBoundingClientRect().width / el.offsetWidth : 1;
    const cached = fitState.get(el);
    const probe = padded.length > FIT_PROBE.length ? padded : FIT_PROBE;
    if (cached && cached.limit === limit && cached.probe === probe && cached.renderedScale === renderedScale) {
      if (cached.fontSize) el.style.fontSize = cached.fontSize;
      return;
    }
    /* Measure against the 6-zero probe rather than the live content:
     * the live content may contain spaces (narrow glyph in LEDBDREV)
     * which measure narrower than their digit-replacement counterparts.
     * Swap text temporarily, measure, restore. For values that
     * already exceed 6 chars (rare — `padSkyCounter` returns longer
     * strings as-is), fit to the real string so it doesn't overflow. */
    el.style.fontSize = REF_FONT_SIZE + 'px';
    const restore = el.textContent;
    if (restore !== probe) el.textContent = probe;
    // Measure glyphs alone: scrollWidth also includes the box and its padding.
    const range = document.createRange();
    range.selectNodeContents(el);
    const refWidth = range.getBoundingClientRect().width / renderedScale;
    const refSize = parseFloat(getComputedStyle(el).fontSize);
    if (restore !== probe) el.textContent = restore;
    if (!refWidth) return;
    // 0.98 leaves a sliver of sub-pixel headroom so kerning/rounding
    // quirks don't push the last glyph off the edge. Ceiling of 72px
    // matches (and slightly exceeds) the CSS fallback clamp of 48px —
    // tighter than the old 160px so that a miscomputed refWidth (e.g.
    // measured with the fallback font before LEDBDREV has loaded)
    // caps at a sane "slightly too small" size instead of 3x-oversize
    // digits bleeding across neighbouring stat tiles.
    const target = Math.max(1, Math.min(72, (limit / refWidth) * refSize * 0.98));
    const finalSize = target.toFixed(1) + 'px';
    el.style.fontSize = finalSize;
    fitState.set(el, { limit, probe, renderedScale, fontSize: finalSize });
  }

  // Public entry point — always goes through the rAF scheduler.
  function fitSkyCounter(el) { scheduleFit(el); }

  function padIfSky(el) {
    if (!el || !el.classList || !el.classList.contains('sky-counter')) return;
    const cur = el.textContent || '';
    const padded = padSkyCounter(cur);
    if (cur !== padded) el.textContent = padded;
    scheduleFit(el);
  }

  function init() {
    // Per-element observation — a document-wide subtree observer would
    // fire on every unrelated innerHTML change (queue rows, activity
    // log, etc.) which wastes cycles on busy pages.
    const obs = new MutationObserver(muts => {
      for (const m of muts) {
        if (m.type === 'characterData') {
          padIfSky(m.target.parentElement);
        } else if (m.type === 'childList') {
          padIfSky(m.target);
        }
      }
    });
    // Refit on tile resize — window resize / responsive layout changes.
    // IMPORTANT: only refit when the WIDTH changed. The fit itself grows
    // the sky-counter's height (bigger font-size → taller strip) which
    // propagates to the parent card's height — without a width guard we
    // loop forever (fit → taller → RO fires → fit → …), which locks the
    // page.
    const lastWidth = new WeakMap();
    const ro = (typeof ResizeObserver !== 'undefined')
      ? new ResizeObserver(entries => {
          for (const e of entries) {
            const w = Math.round(e.contentRect.width);
            if (lastWidth.get(e.target) === w) continue;
            lastWidth.set(e.target, w);
            const child = e.target.querySelector('.sky-counter');
            if (child) scheduleFit(child);
          }
        })
      : null;
    document.querySelectorAll('.sky-counter').forEach(el => {
      padIfSky(el);
      obs.observe(el, { childList: true, characterData: true, subtree: true });
      if (ro && el.parentElement) ro.observe(el.parentElement);
    });
    // LED font load can change glyph metrics after first paint — refit
    // every counter (cache-busted) when fonts finish loading so the
    // display matches the real rendered width.
    if (document.fonts && document.fonts.ready) {
      document.fonts.ready.then(() => {
        document.querySelectorAll('.sky-counter').forEach(el => {
          fitState.delete(el);     // font metrics changed → bust cache
          scheduleFit(el);
        });
      });
    }
  }
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();

// Consistent fetch wrapper with error handling
async function apiFetch(url, options = {}) {
  const res = await fetch(url, options);
  if (!res.ok) {
    const text = await res.text().catch(() => '');
    throw new Error(`${res.status} ${res.statusText}: ${text}`);
  }
  return res.json();
}

// Polling helper. Skips ticks while the tab is hidden so background tabs
// don't keep hitting the API; the next visible tick picks up where it
// left off.
function poll(fn, intervalMs, shouldStop) {
  const timer = setInterval(async () => {
    if (document.visibilityState !== 'visible') return;
    try {
      const result = await fn();
      if (shouldStop(result)) clearInterval(timer);
    } catch (e) {
      console.error('poll error', e);
    }
  }, intervalMs);
  return timer;
}

/**
 * Duotone mode toggle — per-page setting.
 *
 * Each of /library, /downloads and /scenes (Your Feed only; Spotlight is
 * always its own thing) remembers its own preference independently in
 * localStorage so the three pages don't stomp on each other.
 *
 *   data-duotone-inverted="0" (default)  — duotone appears in whatever state
 *                                          the page's base CSS specifies.
 *   data-duotone-inverted="1"            — each page's CSS flips the duotone
 *                                          so the rest / hover states swap.
 *
 * Storage keys:
 *   duotone_inverted_library     — /library palette toggle
 *   duotone_inverted_downloads   — /downloads palette toggle
 *   duotone_inverted_scenes      — /scenes "Your feed" palette toggle
 */
function _duotonePageKey() {
  var p = '';
  try { p = (window.location && window.location.pathname) || ''; } catch (e) { p = ''; }
  if (p.indexOf('/library') === 0) return 'duotone_inverted_library';
  if (p.indexOf('/downloads') === 0 || p.indexOf('/index') === 0 || p.indexOf('/queue') === 0) {
    return 'duotone_inverted_downloads';
  }
  if (p.indexOf('/discover') === 0) return 'duotone_inverted_scenes';
  // Any other page: leave the attribute cleared and skip persistence.
  return null;
}
function _getDuotoneInverted() {
  var key = _duotonePageKey();
  if (!key) return false;
  try { return localStorage.getItem(key) === '1'; } catch (e) { return false; }
}
function _applyDuotoneAttr() {
  if (!_duotonePageKey()) {
    document.documentElement.removeAttribute('data-duotone-inverted');
    return;
  }
  var v = _getDuotoneInverted() ? '1' : '0';
  document.documentElement.setAttribute('data-duotone-inverted', v);
  // Sync any palette buttons on the page so their active-state pips match.
  document.querySelectorAll('[data-duotone-toggle]').forEach(function (btn) {
    btn.classList.toggle('is-active', v === '1');
    btn.setAttribute('aria-pressed', v === '1' ? 'true' : 'false');
  });
}
function initDuotoneMode() {
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', _applyDuotoneAttr);
  } else {
    _applyDuotoneAttr();
  }
}
function toggleDuotoneMode() {
  var key = _duotonePageKey();
  if (!key) return;
  var next = !_getDuotoneInverted();
  try { localStorage.setItem(key, next ? '1' : '0'); } catch (e) {}
  _applyDuotoneAttr();
}
// Apply immediately so CSS `html[data-duotone-inverted]` rules match before
// first paint. Re-apply on DOMContentLoaded so any [data-duotone-toggle]
// buttons rendered later in the body get their active-state class synced.
(function () {
  try { _applyDuotoneAttr(); } catch (e) {}
  if (typeof document !== 'undefined' && document.addEventListener) {
    document.addEventListener('DOMContentLoaded', function () {
      try { _applyDuotoneAttr(); } catch (e) {}
    });
  }
})();

/**
 * Auto-levels + white-balance a poster image for duotone or clean display.
 *
 * Reads pixel data from a downsampled offscreen canvas, computes a percentile
 * histogram for black/white points, and writes CSS custom properties on the
 * element (--auto-b, --auto-c, --auto-h, --auto-b-hover, --auto-c-hover). The
 * host CSS is expected to reference these in its own `filter:` chain, e.g.:
 *
 *   .poster img {
 *     filter: brightness(var(--auto-b, 1.06))
 *             contrast(var(--auto-c, 1.12))
 *             hue-rotate(var(--auto-h, 0deg))
 *             grayscale(1) contrast(1.12);
 *   }
 *
 * Runs per-image so every tile gets correction tailored to its own source.
 *
 * CORS: canvas reads require the image to be served with an appropriate
 * Access-Control-Allow-Origin header AND the <img> to carry
 * crossorigin="anonymous". If the canvas becomes tainted, getImageData throws
 * and we silently fall back to the CSS fallback values in the var() calls.
 */
function autoLevelPosterImage(img) {
  if (!img || !img.naturalWidth) return;
  try {
    // Downsample to ~48px wide for cheap sampling (~1500 pixels).
    var targetW = 48;
    var w = Math.min(targetW, img.naturalWidth);
    var h = Math.max(1, Math.round(img.naturalHeight * (w / img.naturalWidth)));
    var canvas = document.createElement('canvas');
    canvas.width = w; canvas.height = h;
    var ctx = canvas.getContext('2d', { willReadFrequently: true });
    if (!ctx) return;
    ctx.drawImage(img, 0, 0, w, h);
    var data;
    try { data = ctx.getImageData(0, 0, w, h).data; }
    catch (e) { return; } // tainted canvas — CORS fail
    var count = 0, rSum = 0, gSum = 0, bSum = 0;
    // Luminance histogram in 32 buckets for percentile picking.
    var BUCKETS = 32;
    var hist = new Uint32Array(BUCKETS);
    for (var i = 0; i < data.length; i += 4) {
      var r = data[i], g = data[i+1], b = data[i+2];
      rSum += r; gSum += g; bSum += b; count++;
      var lum = 0.299 * r + 0.587 * g + 0.114 * b;
      var bucket = Math.min(BUCKETS - 1, (lum * BUCKETS / 256) | 0);
      hist[bucket]++;
    }
    if (count === 0) return;
    // Percentile black/white points so blown highlights / crushed shadows
    // don't skew the whole correction.
    var pLow = count * 0.02;
    var pHigh = count * 0.98;
    var running = 0, blackBucket = 0, whiteBucket = BUCKETS - 1;
    for (var b1 = 0; b1 < BUCKETS; b1++) {
      running += hist[b1];
      if (running >= pLow) { blackBucket = b1; break; }
    }
    running = 0;
    for (var b2 = BUCKETS - 1; b2 >= 0; b2--) {
      running += hist[b2];
      if (running >= count - pHigh) { whiteBucket = b2; break; }
    }
    var blackL = (blackBucket * 256) / BUCKETS;
    var whiteL = ((whiteBucket + 1) * 256) / BUCKETS;
    var range = Math.max(32, whiteL - blackL); // guard flat images

    // Approximate linear stretch with CSS contrast()+brightness().
    //   CSS output = ((px * m) - 128) * k + 128  where k=contrast, m=brightness
    //   Target: black→0, white→255
    var k = 255 / range;
    var m = (128 - (255 * blackL) / range + 128 * (k - 1)) / (128 * k);
    var contrastVal = Math.max(0.85, Math.min(1.45, k));
    var brightVal   = Math.max(0.85, Math.min(1.25, m));

    // White balance from per-channel means vs luminance mean.
    var rMean = rSum / count, gMean = gSum / count, bMean = bSum / count;
    var lumMean = 0.299 * rMean + 0.587 * gMean + 0.114 * bMean || 1;
    var warmBias = (rMean - bMean) / lumMean;   // + warm, − cool
    var hueShift = Math.max(-12, Math.min(12, -warmBias * 10));

    img.style.setProperty('--auto-b',       brightVal.toFixed(3));
    img.style.setProperty('--auto-c',       contrastVal.toFixed(3));
    img.style.setProperty('--auto-h',       hueShift.toFixed(1) + 'deg');
    img.style.setProperty('--auto-b-hover', (brightVal * 0.98).toFixed(3));
    img.style.setProperty('--auto-c-hover', (contrastVal * 0.95).toFixed(3));
  } catch (e) { /* leave CSS defaults in place */ }
}


// ── Auto-lock on session expiry ──────────────────────────
// The session is a sliding idle window — once it times out, every
// subsequent authenticated fetch returns 401 and the page stops
// working. Previously the user had to refresh manually to be shown
// the login form; this interceptor catches the first 401 and sends
// the browser to /login with a return-URL so the page reloads on
// its own the moment the session goes cold.
//
// Guards:
//  • Already on /login — never redirect (prevents bounce loops when
//    the login form itself returns 401 on bad password).
//  • Single-shot — `_tsAuthRedirecting` flag blocks duplicate nav
//    when multiple concurrent fetches all return 401 at once.
//  • Same-origin only — cross-origin 401s (e.g. an external CDN we
//    fetched an image through) aren't auth errors for this app.
(function () {
  if (!window.fetch || window._tsAuthWrapped) return;
  window._tsAuthWrapped = true;
  const _origFetch = window.fetch.bind(window);
  window._tsAuthRedirecting = false;

  function _sameOrigin(url) {
    try {
      if (!url) return true;
      if (typeof url === 'string') {
        if (url.startsWith('/')) return true;
        const u = new URL(url, window.location.href);
        return u.origin === window.location.origin;
      }
      if (url.url) return _sameOrigin(url.url);
    } catch (_) {}
    return false;
  }

  // One indicator covers the initial page load and overlapping local requests.
  // Delay it so cached responses never flash the sidebar.
  let pending = 0;
  let shimmerTimer;
  function beginLoading() {
    if (++pending === 1) {
      shimmerTimer = setTimeout(() => {
        document.documentElement.classList.add('ts-sidebar-loading');
      }, 200);
    }
  }
  function endLoading() {
    if (--pending === 0) {
      clearTimeout(shimmerTimer);
      document.documentElement.classList.remove('ts-sidebar-loading');
    }
  }
  if (document.readyState !== 'complete') {
    beginLoading();
    window.addEventListener('load', endLoading, { once: true });
  }

  window.fetch = function (resource, init) {
    const request = _origFetch(resource, init);
    const local = _sameOrigin(resource);
    if (local) beginLoading();
    return request.then(function (res) {
      if (
        res.status === 401 &&
        !window._tsAuthRedirecting &&
        !window.location.pathname.startsWith('/login') &&
        _sameOrigin(resource)
      ) {
        window._tsAuthRedirecting = true;
        // login.html reads `?next=<url>` and hops there after a
        // successful login — match that param name so the user lands
        // back on the page they were using.
        const nextUrl = encodeURIComponent(window.location.pathname + window.location.search + window.location.hash);
        // Let any in-flight .then() handlers finish before we nuke
        // the document — a 0ms timeout yields to the microtask queue.
        setTimeout(function () { window.location.replace('/login?next=' + nextUrl); }, 0);
      }
      return res;
    }).finally(() => {
      if (local) endLoading();
    });
  };
})();

// ── Country → ISO alpha-2 (lowercase) lookup for the round flag chip
//    rendered next to performer names across the app (/discover detail
//    panel, /library bio popup). Covers ISO codes (passed through),
//    canonical country names, and common demonyms / aliases that
//    StashDB and TPDB sometimes return instead of the proper noun.
//    Anything unmatched falls through silently — no flag is rendered
//    rather than a broken image. Exposed on `window` so any page that
//    loads ts-utils.js can use it. ──
window.COUNTRY_FLAG_LOOKUP = (function () {
  const M = {};
  const add = (code, name, ...aliases) => {
    const c = code.toLowerCase();
    M[c] = { code: c, name };
    M[name.toLowerCase()] = { code: c, name };
    for (const a of aliases) M[a.toLowerCase()] = { code: c, name };
  };
  add('us', 'United States', 'usa', 'u.s.', 'u.s.a.', 'united states of america', 'american', 'america');
  add('gb', 'United Kingdom', 'uk', 'u.k.', 'great britain', 'england', 'britain', 'scotland', 'wales', 'northern ireland', 'british', 'english', 'scottish', 'welsh');
  add('ca', 'Canada', 'canadian');
  add('au', 'Australia', 'aus', 'australian');
  add('de', 'Germany', 'deutschland', 'german');
  add('cz', 'Czech Republic', 'czechia', 'czech', 'czech rep', 'czech rep.');
  add('fr', 'France', 'french');
  add('es', 'Spain', 'spanish', 'españa');
  add('br', 'Brazil', 'brasil', 'brazilian');
  add('jp', 'Japan', 'japanese');
  add('kr', 'South Korea', 'korea', 'korean', 'republic of korea');
  add('hu', 'Hungary', 'hungarian');
  add('ro', 'Romania', 'romanian');
  add('pl', 'Poland', 'polish');
  add('nl', 'Netherlands', 'the netherlands', 'holland', 'dutch');
  add('it', 'Italy', 'italian');
  add('ru', 'Russia', 'russian federation', 'russian');
  add('ua', 'Ukraine', 'ukrainian');
  add('ie', 'Ireland', 'irish');
  add('mx', 'Mexico', 'mexican');
  add('ar', 'Argentina', 'argentinian', 'argentine');
  add('co', 'Colombia', 'colombian');
  add('cl', 'Chile', 'chilean');
  add('ve', 'Venezuela', 'venezuelan');
  add('cu', 'Cuba', 'cuban');
  add('pe', 'Peru', 'peruvian');
  add('do', 'Dominican Republic', 'dominican');
  add('pr', 'Puerto Rico', 'puerto rican');
  add('za', 'South Africa', 'south african');
  add('ng', 'Nigeria', 'nigerian');
  add('ke', 'Kenya', 'kenyan');
  add('eg', 'Egypt', 'egyptian');
  add('ma', 'Morocco', 'moroccan');
  add('tr', 'Turkey', 'turkish', 'türkiye');
  add('gr', 'Greece', 'greek');
  add('pt', 'Portugal', 'portuguese');
  add('be', 'Belgium', 'belgian');
  add('ch', 'Switzerland', 'swiss');
  add('at', 'Austria', 'austrian');
  add('se', 'Sweden', 'swedish');
  add('no', 'Norway', 'norwegian');
  add('dk', 'Denmark', 'danish');
  add('fi', 'Finland', 'finnish');
  add('is', 'Iceland', 'icelandic');
  add('ee', 'Estonia', 'estonian');
  add('lv', 'Latvia', 'latvian');
  add('lt', 'Lithuania', 'lithuanian');
  add('sk', 'Slovakia', 'slovak', 'slovakian');
  add('si', 'Slovenia', 'slovenian', 'slovene');
  add('hr', 'Croatia', 'croatian');
  add('rs', 'Serbia', 'serbian');
  add('ba', 'Bosnia and Herzegovina', 'bosnia', 'bosnian');
  add('bg', 'Bulgaria', 'bulgarian');
  add('mk', 'North Macedonia', 'macedonia', 'macedonian');
  add('al', 'Albania', 'albanian');
  add('md', 'Moldova', 'moldovan');
  add('by', 'Belarus', 'belarusian');
  add('cn', 'China', 'chinese');
  add('tw', 'Taiwan', 'taiwanese');
  add('hk', 'Hong Kong');
  add('th', 'Thailand', 'thai');
  add('vn', 'Vietnam', 'vietnamese');
  add('ph', 'Philippines', 'filipino', 'filipina');
  add('id', 'Indonesia', 'indonesian');
  add('my', 'Malaysia', 'malaysian');
  add('sg', 'Singapore', 'singaporean');
  add('in', 'India', 'indian');
  add('pk', 'Pakistan', 'pakistani');
  add('bd', 'Bangladesh', 'bangladeshi');
  add('lk', 'Sri Lanka', 'sri lankan');
  add('np', 'Nepal', 'nepali', 'nepalese');
  add('il', 'Israel', 'israeli');
  add('lb', 'Lebanon', 'lebanese');
  add('sy', 'Syria', 'syrian');
  add('jo', 'Jordan', 'jordanian');
  add('ae', 'United Arab Emirates', 'uae', 'emirati');
  add('sa', 'Saudi Arabia', 'saudi', 'saudi arabian');
  add('ir', 'Iran', 'iranian', 'persian');
  add('iq', 'Iraq', 'iraqi');
  add('nz', 'New Zealand', 'kiwi', 'new zealander');
  add('lu', 'Luxembourg');
  add('mt', 'Malta', 'maltese');
  add('cy', 'Cyprus', 'cypriot');
  add('ge', 'Georgia', 'georgian');
  add('am', 'Armenia', 'armenian');
  add('az', 'Azerbaijan', 'azerbaijani');
  add('kz', 'Kazakhstan', 'kazakh');
  add('uz', 'Uzbekistan', 'uzbek');
  return M;
})();

window.countryFlagHtml = function (raw, extraClass) {
  if (!raw) return '';
  const key = String(raw).trim().toLowerCase();
  if (!key) return '';
  const cls = 'detail-flag' + (extraClass ? ' ' + extraClass : '');
  const m = window.COUNTRY_FLAG_LOOKUP[key];
  if (m) {
    return `<img class="${cls}" src="/static/flags/${m.code}.svg" alt="${m.name}" title="${m.name}" onerror="this.remove()">`;
  }
  if (key.length === 2 && /^[a-z]{2}$/.test(key)) {
    return `<img class="${cls}" src="/static/flags/${key}.svg" alt="${key.toUpperCase()}" title="${key.toUpperCase()}" onerror="this.remove()">`;
  }
  return '';
};

/* ─────────────────────────────────────────────────────────────────
 * Shared Prowlarr-search popup
 * ─────────────────────────────────────────────────────────────────
 * Single in-browser popup that any page can summon to run a Prowlarr
 * search for a known title (scene or movie) and grab a release. The
 * popup auto-injects its own DOM on first use so callers don't need
 * to drop overlay markup into every page template.
 *
 * Usage:
 *   window.openProwlarrSearchPopup({
 *     title: 'Tiny Tit Teens 13',
 *     kind:  'movie' | 'scene',          // optional, defaults to scene
 *     studio:    'Lethal Hardcore',      // optional, used for fallback query
 *     performers: 'Jane Doe, Mary Sue',  // optional, used for fallback query
 *     thumb_url: '/static/img/x.jpg',    // optional
 *   })
 */
(function () {
  if (window.openProwlarrSearchPopup) return; // already wired by another include

  const _esc = (s) => String(s ?? '')
    .replace(/&/g, '&amp;').replace(/</g, '&lt;').replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;').replace(/'/g, '&#39;');

  let _searchToken = 0;
  let _activeReleases = [];
  let _activeKind = 'scene';
  const DOWNLOAD_KINDS = ['scene', 'movie', 'jav', 'vice'];
  let _highlightedIdx = -1;
  // Normalised release titles already present in the download client queue
  // or source-folder queue; used to badge "QUEUED" rows so the user
  // doesn't double-grab. Built once per popup open.
  let _queuedTitlesNorm = new Set();

  // Persist last-used kind across invocations. Callers that pass an
  // explicit `kind` still win, but the toggle in the header writes back
  // to localStorage so the popup reopens on whichever the user picked.
  const KIND_STORAGE_KEY = 'tsProwlarrKindLast';
  function _readStoredKind() {
    try {
      const v = localStorage.getItem(KIND_STORAGE_KEY);
      return DOWNLOAD_KINDS.includes(v) ? v : null;
    } catch (_) { return null; }
  }
  function _writeStoredKind(kind) {
    try { localStorage.setItem(KIND_STORAGE_KEY, DOWNLOAD_KINDS.includes(kind) ? kind : 'scene'); } catch (_) {}
  }
  // Normalise a release title for cross-source comparison: lowercase,
  // strip extension, replace dot/underscore separators with spaces,
  // collapse repeats. Identical normalisation runs on both the Prowlarr
  // result and any active queue item.
  function _normReleaseTitle(s) {
    return String(s || '')
      .toLowerCase()
      .replace(/\.(nzb|torrent|magnet|mkv|mp4|avi|wmv|mov|m4v|webm|flv)$/i, '')
      .replace(/[._]+/g, ' ')
      .replace(/\s+/g, ' ')
      .trim();
  }

  /** Strip quality tokens so duplicate indexers collapse to one row per scene. */
  function _normReleaseTitleAggressive(s) {
    return String(s || '').toLowerCase()
      .replace(/[\[\(].*?[\]\)]/g, '')
      .replace(/\b(720p|1080p|2160p|4k|uhd|sd|480p|hdtv|webrip|web-dl|webdl|web|bdrip|brrip|bluray|x264|x265|h264|h265|hevc|aac|mp3|xvid|divx|imageset|imgset)\b/gi, '')
      .replace(/[\W_]+/g, ' ')
      .trim();
  }

  /** Token set for queue/release dedupe. Splits on non-alphanumerics so
   *  bracket-mashed titles ("[OF]WHAT") yield clean tokens. Drops
   *  single-letter noise but keeps 2-char tokens like "of" and "vr". */
  function _titleTokens(s) {
    const out = new Set();
    String(s || '').toLowerCase().split(/[^a-z0-9]+/).forEach((t) => {
      if (t.length >= 2) out.add(t);
    });
    return out;
  }

  /** Match a Prowlarr release against the active queue/download set.
   *  Exact normalised match wins outright. Otherwise we require a high
   *  Jaccard token overlap (≥0.8) AND at least 4 shared tokens — naked
   *  substring containment lit up every megapack when a studio folder
   *  named after the studio was sitting in the source queue. */
  function _isQueuedTitle(norm) {
    if (!norm) return false;
    if (_queuedTitlesNorm.has(norm)) return true;
    const relTokens = _titleTokens(norm);
    if (relTokens.size < 4) return false;
    for (const q of _queuedTitlesNorm) {
      if (!q) continue;
      const qTokens = _titleTokens(q);
      if (qTokens.size < 4) continue;
      let inter = 0;
      const smaller = qTokens.size <= relTokens.size ? qTokens : relTokens;
      const larger = smaller === qTokens ? relTokens : qTokens;
      for (const t of smaller) if (larger.has(t)) inter++;
      if (inter < 4) continue;
      const union = qTokens.size + relTokens.size - inter;
      if (union && inter / union >= 0.8) return true;
    }
    return false;
  }

  function _dedupeProwlarrReleases(releases, aggressive) {
    const normFn = aggressive ? _normReleaseTitleAggressive : _normReleaseTitle;
    const seen = new Set();
    const unique = [];
    for (const rel of releases || []) {
      const norm = normFn(rel.title);
      if (!norm || seen.has(norm)) continue;
      seen.add(norm);
      unique.push(rel);
    }
    return unique;
  }

  /** Shared with row meta pills and the keyword / quality filter bar.
   *  ``img`` (when present) is a static badge in /static/logos/ — the
   *  row meta and the filter bar both render the image instead of a
   *  text pill. Patterns without ``img`` (e.g. IMG for imagesets)
   *  fall back to the legacy text pill so non-video markers still
   *  show something. Order matters: VR/3D/8K listed before the
   *  resolution patterns so a "4K VR" title is tagged as VR + 4K
   *  (both pills emit) without one regex shadowing the other. */
  const PROWLARR_QUALITY_PATTERNS = [
    { rx: /\bvr\b/i,                            cls: 'ts-q-vr',     label: 'VR',     img: '/static/logos/vr.webp'        },
    { rx: /\b3d\b/i,                            cls: 'ts-q-3d',     label: '3D',     img: '/static/logos/3d.webp'        },
    { rx: /\buncen(sored)?\b/i,                 cls: 'ts-q-unc',    label: 'UNCENSORED', img: '/static/logos/uncensored.webp' },
    { rx: /\b(bluray|blu[-_ ]?ray|bdrip|brrip|bd[-_ ]?rip)\b/i, cls: 'ts-q-bluray', label: 'BLU-RAY', img: '/static/logos/bluray.webp' },
    { rx: /\b(dvd|dvdrip|dvd[-_ ]?rip)\b/i,     cls: 'ts-q-dvd',    label: 'DVD',    img: '/static/logos/dvd.webp'       },
    { rx: /\b(4320p|8k)\b/i,                    cls: 'ts-q-8k',     label: '8K',     img: '/static/logos/8k.webp'        },
    { rx: /\b(2160p|4k|uhd)\b/i,                cls: 'ts-q-4k',     label: '4K',     img: '/static/logos/4k.webp'        },
    { rx: /\b1080p\b/i,                         cls: 'ts-q-1080',   label: '1080P',  img: '/static/logos/1080.webp'      },
    { rx: /\b720p\b/i,                          cls: 'ts-q-720',    label: '720P',   img: '/static/logos/720.webp'       },
    { rx: /\b480p\b/i,                          cls: 'ts-q-480',    label: '480P',   img: '/static/logos/480.webp'       },
    { rx: /\b(sd|xvid)\b/i,                     cls: 'ts-q-sd',     label: 'SD',     img: '/static/logos/sd.webp'        },
    { rx: /\b(imageset|image[-_ ]?set|imgset|jpg|jpeg|pics?|photos?)\b/i, cls: 'ts-q-img', label: 'IMG', img: '/static/logos/img.webp' },
    { rx: /\b(par2?|rar|zip|7z|tar|tgz|gz|bz2|tbz)\b/i, cls: 'ts-q-archive', label: 'ARCHIVE', img: '/static/logos/archive.webp' },
  ];

  /** Bar + filter matching aliases the row pattern set now that
   *  uncensored has its own badge image and renders as a normal row badge. */
  const PROWLARR_BAR_RX_PATTERNS = PROWLARR_QUALITY_PATTERNS;

  /** Shared image-badge renderer for any Prowlarr surface (the main
   *  overlay row, embedded mounts, the legacy performer-tile popup).
   *  Returns a string of ``<img>`` tags — one per matched pattern that
   *  has a badge image — with no surrounding pill. ``variant`` picks
   *  the size class: ``row`` (~16px tall) for inline meta lines,
   *  ``filter`` (~20px tall) for filter strips. */
  window._tsProwlarrQualityBadges = function (title, variant) {
    const t = title || '';
    const seen = new Set();
    const out = [];
    const sizeCls = variant === 'filter' ? 'ts-prowlarr-q-img--filter' : 'ts-prowlarr-q-img--row';
    //: Bake the height directly into each <img>'s style attribute —
    //: same 24px for both variants so the filter strip and the row
    //: meta line stay locked in lock-step regardless of CSS cache
    //: state or specificity drift.
    const heightStyle = 'height:24px;width:auto;vertical-align:middle;display:inline-block';
    for (const p of PROWLARR_QUALITY_PATTERNS) {
      if (!p.img) continue;
      if (seen.has(p.cls)) continue;
      if (p.rx.test(t)) {
        seen.add(p.cls);
        out.push(`<img src="${p.img}" alt="${_esc(p.label)}" title="${_esc(p.label)}" class="ts-prowlarr-q-img ${sizeCls} ${p.cls}" style="${heightStyle}" onerror="this.style.display='none'" loading="lazy">`);
      }
    }
    return out.join('');
  };

  function _prowlarrBarPatternByLabel(lab) {
    return PROWLARR_BAR_RX_PATTERNS.find((p) => p.label === lab) || null;
  }

  let _prowlarrAllReleases = [];
  /** ``null`` = show all; else ``{ kind:'qual', pattern, label }``. */
  let _prowlarrFilterSpec = null;
  let _prowlarrChipOpts = null;
  let _prowlarrResultToken = 0;
  let _prowlarrPaintGen = 0;

  /** Which resolution / uncensored tags appear in the result set (for the filter strip). */
  function _prowlarrBuildQualFilterChips(allReleases) {
    const qualChips = [];
    for (const p of PROWLARR_BAR_RX_PATTERNS) {
      let c = 0;
      for (const rel of allReleases) {
        if (p.rx.test(rel.title || '')) c++;
      }
      if (c) qualChips.push({ kind: 'qual', pattern: p, label: p.label, count: c });
    }
    return qualChips;
  }

  function _prowlarrRowMatchesFilter(rel, spec) {
    if (!spec) return true;
    const tit = rel.title || '';
    if (spec.kind === 'qual') return spec.pattern.rx.test(tit);
    return true;
  }

  function _prowlarrHtmlFilterBar(chips, total, spec) {
    const allOn = !spec;
    const parts = [
      `<button type="button" class="ts-prowlarr-filter-all${allOn ? ' is-active' : ''}" data-filter-all="1" title="Show all releases">All <span class="ts-prowlarr-filter-count">(${total})</span></button>`,
    ];
    for (const ch of chips) {
      if (ch.kind !== 'qual') continue;
      const on = spec && spec.kind === 'qual' && spec.label === ch.label;
      const active = on ? ' is-active' : '';
      if (ch.pattern.img) {
        //: Image-only filter button — no pill background or text. The
        //: ``is-active`` outline still indicates the current selection
        //: (CSS handles it via .ts-prowlarr-filter-pill--img.is-active).
        parts.push(
          `<button type="button" class="ts-prowlarr-filter-pill ts-prowlarr-filter-pill--img${active}" data-filter-qual="${_esc(ch.label)}" title="Show ${_esc(ch.label)} releases only" style="padding:0;border:1px solid transparent;background:transparent;height:24px;line-height:0"><img src="${ch.pattern.img}" alt="${_esc(ch.label)}" class="ts-prowlarr-q-img ts-prowlarr-q-img--filter ${ch.pattern.cls}" style="height:24px;width:auto;display:block" onerror="this.style.display='none'" loading="lazy"></button>`,
        );
      } else {
        const cls = ch.pattern.cls;
        parts.push(
          `<button type="button" class="ts-prowlarr-q ${cls} ts-prowlarr-filter-pill${active}" data-filter-qual="${_esc(ch.label)}" title="Show ${_esc(ch.label)} releases only">${_esc(ch.label)}</button>`,
        );
      }
    }
    return `<div class="ts-prowlarr-filter-bar-inner" role="toolbar" aria-label="Filter by resolution">${parts.join('')}</div>`;
  }

  function _setHighlightedIdxIn(resultsEl, idx, scroll, ctx) {
    ctx.setHighlight(idx);
    if (!resultsEl) return;
    const rows = resultsEl.querySelectorAll('.ts-prowlarr-row');
    rows.forEach((r) => r.classList.remove('is-highlighted'));
    const target = resultsEl.querySelector(`.ts-prowlarr-row[data-row-idx="${idx}"]`);
    if (target) {
      target.classList.add('is-highlighted');
      if (scroll) target.scrollIntoView({ block: 'nearest', behavior: 'smooth' });
    }
  }

  function _repaintQueuedBadgesIn(resultsEl, activeList) {
    if (!resultsEl || !activeList || !activeList.length) return;
    const isInQueue = (relTitle) => _isQueuedTitle(_normReleaseTitle(relTitle));
    resultsEl.querySelectorAll('.ts-prowlarr-row').forEach((row) => {
      const idx = parseInt(row.dataset.rowIdx, 10);
      const rel = activeList[idx];
      if (!rel) return;
      const queued = isInQueue(rel.title);
      row.classList.toggle('is-in-queue', queued);
      const grab = row.querySelector('.ts-prowlarr-grab');
      const meta = row.querySelector('.ts-prowlarr-meta');
      if (grab) {
        grab.disabled = !!queued;
        grab.title = queued ? 'Already in queue' : 'Send to download client';
        grab.innerHTML = queued ? '<i class="fa-solid fa-check"></i>' : '<i class="fa-solid fa-download"></i>';
      }
      if (meta) {
        const existing = meta.querySelector('.ts-prowlarr-queued-pill');
        if (queued && !existing) {
          meta.insertAdjacentHTML('beforeend', '<span class="ts-prowlarr-queued-pill" title="A release with this name is already in your active queue or download client"><i class="fa-solid fa-check"></i> Queued</span>');
        } else if (!queued && existing) {
          existing.remove();
        }
      }
    });
  }

  function _prowlarrPaintResultTable(statusEl, filtersEl, resultsEl, ctx, myToken) {
    const fe = filtersEl || document.getElementById('tsProwlarrPopupFilters');
    const all = ctx.all;
    let filterSpec = ctx.getFilterSpec();
    if (filterSpec && filterSpec.kind === 'kw') {
      filterSpec = null;
      ctx.setFilterSpec(null);
    }
    const chips = _prowlarrBuildQualFilterChips(all);
    const filtered = all.filter((rel) => _prowlarrRowMatchesFilter(rel, filterSpec));
    ctx.setActive(filtered);

    const n = filtered.length;
    const nAll = all.length;
    if (filterSpec) {
      statusEl.innerHTML = `<span class="ts-prowlarr-result-count"><strong>${n}</strong> of <strong>${nAll}</strong> release${nAll === 1 ? '' : 's'} (filtered)</span>`;
    } else {
      statusEl.innerHTML = `<span class="ts-prowlarr-result-count"><strong>${n}</strong> release${n === 1 ? '' : 's'} found</span>`;
    }

    const performerHost = fe?.closest('.pp-films-prowlarr-embed');
    const keywordTools = performerHost?.querySelector('.pp-release-tools');
    const keywordInput = keywordTools?.querySelector('input');
    const restoreKeywordFocus = keywordInput && document.activeElement === keywordInput;
    if (keywordTools) performerHost.appendChild(keywordTools);
    if (!chips.length && !performerHost) {
      if (fe) {
        fe.innerHTML = '';
        fe.hidden = true;
      }
    } else if (fe) {
      fe.hidden = false;
      fe.innerHTML = _prowlarrHtmlFilterBar(chips, nAll, filterSpec);
    }
    performerHost?.dispatchEvent(new Event('prowlarr-results-painted'));
    if (restoreKeywordFocus) keywordInput.focus({preventScroll: true});

    if (!n) {
      resultsEl.innerHTML = '<div class="ts-prowlarr-popup-empty">No releases match this filter.</div>';
      ctx.setHighlight(-1);
      return;
    }

    const pg = ctx.bumpPaintGen();
    const buildQualityPills = (rTitle) => {
      const t = rTitle || '';
      const seen = new Set();
      const pills = [];
      for (const p of PROWLARR_QUALITY_PATTERNS) {
        if (seen.has(p.cls)) continue;
        if (p.rx.test(t)) {
          seen.add(p.cls);
          if (p.img) {
            //: Image-only marker — no pill background. Sized to match
            //: the row's uncensored.png badge for consistent rhythm.
            pills.push(`<img src="${p.img}" alt="${_esc(p.label)}" title="${_esc(p.label)}" class="ts-prowlarr-q-img ts-prowlarr-q-img--row ${p.cls}" style="height:24px;width:auto;vertical-align:middle" onerror="this.style.display='none'" loading="lazy">`);
          } else {
            pills.push(`<span class="ts-prowlarr-q ${p.cls}">${p.label}</span>`);
          }
        }
      }
      return pills.join('');
    };
    const isInQueue = (relTitle) => _isQueuedTitle(_normReleaseTitle(relTitle));

    const _earlyNames = new Set();
    for (const rel of filtered) {
      const performers = ((rel.match && rel.match.performers) || []).filter(Boolean).slice(0, 3);
      for (const nm of performers) {
        const t = (nm || '').trim();
        if (t) _earlyNames.add(t);
      }
    }
    const _headshotPromise = _earlyNames.size
      ? fetch('/api/performers/headshots-by-name?names=' + encodeURIComponent([..._earlyNames].join(',')), { credentials: 'same-origin' })
          .then((r) => r.json())
          .catch(() => null)
      : Promise.resolve(null);

    resultsEl.innerHTML = filtered.map((rel, i) => {
      const isTor = rel.type === 'torrent';
      const agePart = rel.age != null ? Math.round(rel.age / 24) + 'd' : '';
      const seedPart = isTor && rel.seeders != null ? rel.seeders + ' seed' : '';
      const sizeMb = rel.size_mb || (rel.size ? rel.size / 1024 / 1024 : 0);
      const sizeLabel = sizeMb >= 1024
        ? (sizeMb / 1024).toFixed(2) + ' GB'
        : Math.round(sizeMb) + ' MB';
      const meta = [agePart, seedPart, sizeLabel].filter(Boolean).join(' · ');
      const indexer = (rel.indexer || rel.tracker || '').toString();
      const typeLabel = isTor ? 'Torrent' : 'NZB';
      const typeLogo = `<img class="ts-prowlarr-typelogo" src="/static/logos/${isTor ? 'torrent' : 'nzb'}.webp" alt="${typeLabel}" title="${typeLabel}" onerror="this.style.display='none'">`;
      const m = rel.match || {};
      const studio = (m.studio || '').trim();
      const studioLogo = studio
        ? `<img class="ts-prowlarr-studiologo" src="/api/studio-logo?name=${encodeURIComponent(studio)}&q=${encodeURIComponent(rel.title || '')}" alt="${_esc(studio)}" title="${_esc(studio)}" onerror="this.style.display='none'" loading="lazy">`
        : '';
      const performers = (m.performers || []).filter(Boolean).slice(0, 3);
      const headshotSlot = performers.length
        ? `<span class="ts-prowlarr-headshots" data-perf-names="${_esc(performers.join('|'))}"></span>`
        : '';
      const qualityPills = buildQualityPills(rel.title || '');
      const queued = isInQueue(rel.title);
      const queuedClass = queued ? ' is-in-queue' : '';
      const queuedPill = queued ? '<span class="ts-prowlarr-queued-pill" title="A release with this name is already in your active queue or download client"><i class="fa-solid fa-check"></i> Queued</span>' : '';
      const grabBtn = queued
        ? `<button type="button" class="ts-prowlarr-grab ${isTor ? 'is-torrent' : 'is-nzb'}" data-release-idx="${i}" title="Already in queue" disabled><i class="fa-solid fa-check"></i></button>`
        : `<button type="button" class="ts-prowlarr-grab ${isTor ? 'is-torrent' : 'is-nzb'}" data-release-idx="${i}" title="Send to download client"><i class="fa-solid fa-download"></i></button>`;
      return `<div class="ts-prowlarr-row${queuedClass}" data-row-idx="${i}">
          <div class="ts-prowlarr-cell">${studioLogo}</div>
          <div class="ts-prowlarr-cell-name">
            <div class="ts-prowlarr-title" title="${_esc(rel.title || '')}">${_releaseTitleHighlight(rel.title || 'Untitled', _esc)}</div>
            <div class="ts-prowlarr-meta"><span>${_esc(meta)}</span>${qualityPills}${queuedPill}</div>
          </div>
          <div class="ts-prowlarr-cell ts-prowlarr-cell-headshots">${headshotSlot}</div>
          <div class="ts-prowlarr-cell ts-prowlarr-cell-badges">
            <span class="ts-prowlarr-typerow">${typeLogo}</span>
            <span class="ts-prowlarr-indexer" title="${_esc(indexer)}">${_esc(indexer)}</span>
          </div>
          <div class="ts-prowlarr-cell">${grabBtn}</div>
        </div>`;
    }).join('');

    const firstFreeIdx = filtered.findIndex((rel) => !isInQueue(rel.title));
    if (firstFreeIdx >= 0) _setHighlightedIdxIn(resultsEl, firstFreeIdx, false, ctx);
    else ctx.setHighlight(-1);

    const slots = Array.from(resultsEl.querySelectorAll('.ts-prowlarr-headshots[data-perf-names]'));
    if (slots.length && _earlyNames.size) {
      _headshotPromise.then((d) => {
        if (myToken !== ctx.getSearchToken() || pg !== ctx.getPaintGen() || !d) return;
        const lookup = {};
        (d.performers || []).forEach((p) => {
          if (p && p.name) lookup[p.name.toLowerCase()] = p.headshot_url || null;
        });
        slots.forEach((slot) => {
          const names = (slot.dataset.perfNames || '').split('|').map((n) => n.trim()).filter(Boolean);
          const imgs = [];
          for (const n of names) {
            const url = lookup[n.toLowerCase()];
            if (url) {
              imgs.push(`<span class="ts-prowlarr-headshot" title="${_esc(n)}"><img src="${_esc(url)}" alt="${_esc(n)}" onerror="this.parentElement.style.display='none'" loading="lazy"></span>`);
              if (imgs.length >= 3) break;
            }
          }
          slot.innerHTML = imgs.reverse().join('');
        });
      });
    }
    _repaintQueuedBadgesIn(resultsEl, ctx.getActive());
  }

  function _popupCtx() {
    return {
      get all() { return _prowlarrAllReleases; },
      getFilterSpec: () => _prowlarrFilterSpec,
      setFilterSpec: (v) => { _prowlarrFilterSpec = v; },
      getActive: () => _activeReleases,
      setActive: (v) => { _activeReleases = v; },
      getHighlight: () => _highlightedIdx,
      setHighlight: (v) => { _highlightedIdx = v; },
      getSearchToken: () => _searchToken,
      getPaintGen: () => _prowlarrPaintGen,
      bumpPaintGen: () => ++_prowlarrPaintGen,
      getKind: () => _activeKind,
    };
  }

  function ensureMarkup() {
    let div = document.getElementById('tsProwlarrPopup');
    // Force a rebuild when the popup pre-dates the split-pane (info pane)
    // layout. The popup never persists in-flight state across opens, so
    // tearing it down and re-injecting is safe.
    if (div && !document.getElementById('tsProwlarrPopupInfo')) {
      div.remove();
      div = null;
    }
    if (div) {
      if (!document.getElementById('tsProwlarrPopupFilters')) {
        const status = document.getElementById('tsProwlarrPopupStatus');
        const results = document.getElementById('tsProwlarrPopupResults');
        if (status && results && status.parentNode) {
          const fe = document.createElement('div');
          fe.id = 'tsProwlarrPopupFilters';
          fe.className = 'ts-prowlarr-popup-filters ts-prowlarr-filter-bar';
          fe.hidden = true;
          status.parentNode.insertBefore(fe, results);
        }
      }
      if (!div.dataset.tsProwlarrFilterNavV2) {
        div.dataset.tsProwlarrFilterNavV2 = '1';
        div.addEventListener('click', (ev) => {
          const chip = ev.target.closest('[data-filter-all],[data-filter-qual]');
          if (!chip || !div.contains(chip)) return;
          ev.preventDefault();
          ev.stopPropagation();
          if (!div.classList.contains('open')) return;
          if (chip.hasAttribute('data-filter-all')) {
            _prowlarrFilterSpec = null;
          } else if (chip.hasAttribute('data-filter-qual')) {
            const lab = chip.getAttribute('data-filter-qual') || '';
            const pat = _prowlarrBarPatternByLabel(lab);
            _prowlarrFilterSpec = pat ? { kind: 'qual', pattern: pat, label: lab } : null;
          }
          const statusEl = document.getElementById('tsProwlarrPopupStatus');
          const filtersEl = document.getElementById('tsProwlarrPopupFilters');
          const resultsEl = document.getElementById('tsProwlarrPopupResults');
          if (!statusEl || !filtersEl || !resultsEl || !_prowlarrChipOpts) return;
          _prowlarrPaintResultTable(statusEl, filtersEl, resultsEl, _popupCtx(), _prowlarrResultToken);
        });
      }
      return;
    }
    div = document.createElement('div');
    div.id = 'tsProwlarrPopup';
    div.className = 'ts-prowlarr-popup-overlay';
    div.innerHTML = `
      <div class="ts-prowlarr-popup-shell" role="dialog" aria-modal="true" aria-label="Prowlarr search">
        <button type="button" class="ts-prowlarr-popup-close" aria-label="Close" title="Close">&times;</button>
        <div class="ts-prowlarr-popup-header" id="tsProwlarrPopupHeader"></div>
        <div class="ts-prowlarr-popup-body">
          <aside class="ts-prowlarr-popup-info" id="tsProwlarrPopupInfo" aria-label="Scene info" hidden></aside>
          <div class="ts-prowlarr-popup-right">
            <div class="ts-prowlarr-popup-status" id="tsProwlarrPopupStatus"></div>
            <div class="ts-prowlarr-popup-filters ts-prowlarr-filter-bar" id="tsProwlarrPopupFilters" hidden></div>
            <div class="ts-prowlarr-popup-results" id="tsProwlarrPopupResults"></div>
          </div>
        </div>
      </div>`;
    document.body.appendChild(div);
    div.addEventListener('click', (ev) => { if (ev.target === div) closePopup(); });
    div.addEventListener('click', (ev) => {
      const chip = ev.target.closest('[data-filter-all],[data-filter-qual]');
      if (!chip || !div.contains(chip)) return;
      ev.preventDefault();
      ev.stopPropagation();
      if (!div.classList.contains('open')) return;
      if (chip.hasAttribute('data-filter-all')) {
        _prowlarrFilterSpec = null;
      } else if (chip.hasAttribute('data-filter-qual')) {
        const lab = chip.getAttribute('data-filter-qual') || '';
        const pat = _prowlarrBarPatternByLabel(lab);
        _prowlarrFilterSpec = pat ? { kind: 'qual', pattern: pat, label: lab } : null;
      }
      const statusEl = document.getElementById('tsProwlarrPopupStatus');
      const filtersEl = document.getElementById('tsProwlarrPopupFilters');
      const resultsEl = document.getElementById('tsProwlarrPopupResults');
      if (!statusEl || !filtersEl || !resultsEl || !_prowlarrChipOpts) return;
      _prowlarrPaintResultTable(statusEl, filtersEl, resultsEl, _popupCtx(), _prowlarrResultToken);
    });
    div.dataset.tsProwlarrFilterNavV2 = '1';
    div.querySelector('.ts-prowlarr-popup-close').addEventListener('click', closePopup);
    div.querySelector('.ts-prowlarr-popup-results').addEventListener('click', onGrabClick);
    // Hover should follow the keyboard caret so cursor & keyboard agree
    // on which row would fire on Enter.
    div.querySelector('.ts-prowlarr-popup-results').addEventListener('mouseover', (ev) => {
      const row = ev.target.closest('.ts-prowlarr-row');
      if (!row) return;
      const idx = parseInt(row.dataset.rowIdx, 10);
      if (Number.isFinite(idx)) _setHighlightedIdxIn(ev.currentTarget, idx, false, _popupCtx());
    });
  }

  // Keyboard nav: Esc closes, ↑/↓ moves the highlight, Enter triggers
  // grab on the highlighted row. Only active when the popup is open.
  // Capture on ``window`` so we run before per-page ``document`` Escape
  // handlers (e.g. /downloads search overlay) and we stop propagation
  // so one Escape does not close stacked UI behind this dialog.
  function _onPopupKeydown(ev) {
    const overlay = document.getElementById('tsProwlarrPopup');
    if (!overlay || !overlay.classList.contains('open')) return;
    if (ev.key === 'Escape') {
      closePopup();
      ev.preventDefault();
      ev.stopPropagation();
      ev.stopImmediatePropagation();
      return;
    }
    const popupResults = document.getElementById('tsProwlarrPopupResults');
    const pctx = _popupCtx();
    if (!_activeReleases.length || !popupResults) return;
    if (ev.key === 'ArrowDown') {
      ev.preventDefault();
      ev.stopPropagation();
      ev.stopImmediatePropagation();
      const hi = pctx.getHighlight();
      _setHighlightedIdxIn(popupResults, Math.min(_activeReleases.length - 1, (hi < 0 ? -1 : hi) + 1), true, pctx);
    } else if (ev.key === 'ArrowUp') {
      ev.preventDefault();
      ev.stopPropagation();
      ev.stopImmediatePropagation();
      const hi = pctx.getHighlight();
      _setHighlightedIdxIn(popupResults, Math.max(0, (hi <= 0 ? 1 : hi) - 1), true, pctx);
    } else if (ev.key === 'Enter' && pctx.getHighlight() >= 0) {
      const row = popupResults.querySelector(`.ts-prowlarr-row[data-row-idx="${pctx.getHighlight()}"]`);
      if (!row) return;
      const btn = row.querySelector('.ts-prowlarr-grab');
      if (!btn || btn.disabled) return;
      ev.preventDefault();
      ev.stopPropagation();
      ev.stopImmediatePropagation();
      btn.click();
    }
  }

  window.addEventListener('keydown', _onPopupKeydown, true);

  // Pull active titles from both the download-client queues and the
  // source-folder waiting list, normalise them, and stash them in the
  // shared lookup set. Best-effort — failures fall through silently and
  // simply mean rows render without queued badges.
  async function _refreshQueuedTitles() {
    const fetches = [
      fetch('/api/downloads', { credentials: 'same-origin' })
        .then((r) => r.ok ? r.json() : null)
        .catch(() => null),
      fetch('/api/queue', { credentials: 'same-origin' })
        .then((r) => r.ok ? r.json() : null)
        .catch(() => null),
    ];
    const [dl, q] = await Promise.all(fetches);
    const set = new Set();
    if (dl && Array.isArray(dl.items)) {
      dl.items.forEach((it) => {
        const norm = _normReleaseTitle(it && (it.display_name || it.name));
        if (norm) set.add(norm);
      });
    }
    if (q && Array.isArray(q.files)) {
      q.files.forEach((f) => {
        const norm = _normReleaseTitle(f && (f.display_name || f.filename));
        if (norm) set.add(norm);
      });
    }
    _queuedTitlesNorm = set;
    const popupResults = document.getElementById('tsProwlarrPopupResults');
    if (popupResults && _activeReleases.length) {
      _repaintQueuedBadgesIn(popupResults, _activeReleases);
    }
    if (_embedHost) {
      const embedResults = _embedHost.querySelector('.ts-prowlarr-embed-results');
      if (embedResults && _embedActiveReleases.length) {
        _repaintQueuedBadgesIn(embedResults, _embedActiveReleases);
      }
    }
  }

  function closePopup() {
    window.tsCancelModalLoads?.('tsProwlarrPopup');
    const o = document.getElementById('tsProwlarrPopup');
    if (o) o.classList.remove('open');
    _searchToken++; // invalidate any in-flight search
    _prowlarrAllReleases = [];
    _prowlarrFilterSpec = null;
    _prowlarrChipOpts = null;
    const fe = document.getElementById('tsProwlarrPopupFilters');
    if (fe) {
      fe.innerHTML = '';
      fe.hidden = true;
    }
  }
  window.closeProwlarrSearchPopup = closePopup;

  async function onGrabClick(ev) {
    const btn = ev.target.closest('.ts-prowlarr-grab');
    if (!btn) return;
    ev.preventDefault();
    ev.stopPropagation();
    const idx = parseInt(btn.dataset.releaseIdx, 10);
    const result = _activeReleases[idx];
    if (!result) return;
    btn.disabled = true;
    btn.classList.remove('is-sent');
    btn.innerHTML = '<span class="loader loader--btn" role="status" aria-label="Loading"></span>';
    try {
      const isTor = result.type === 'torrent';
      const downloadUrl = isTor && result.magnet ? result.magnet : (result.download_url || '');
      const r = await fetch('/api/prowlarr/grab', {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          guid: result.guid,
          indexer_id: result.indexer_id,
          type: result.type,
          download_url: downloadUrl,
          // Title is critical — the backend stamps `[ts-XXXXXXXX]`
          // into it for tracking, and the download client uses it
          // as the job/filename. Without this the client falls back
          // to the bare GUID (e.g. "2a1048ae5e4eb554c5b8c2fb2ab2814c")
          // as the name. Some preloaded RSS rows ship only the
          // `clean_title` (grouped-primary fields) so we cascade
          // through the available title-shaped fields.
          title: result.title || result.clean_title || result.name || '',
          kind: _activeKind,
        }),
      });
      const d = await r.json();
      if (d && d.ok) {
        btn.classList.add('is-sent');
        btn.innerHTML = '<i class="fa-solid fa-check"></i>';
      } else {
        btn.disabled = false;
        btn.innerHTML = '<i class="fa-solid fa-download"></i>';
        alert((d && d.error) || 'Could not send to download client');
      }
    } catch (e) {
      btn.disabled = false;
      btn.innerHTML = '<i class="fa-solid fa-download"></i>';
      alert(e.message || 'Failed');
    }
  }

  // ── Embedded Prowlarr list (performer popup tab, etc.) ─────────────
  let _embedHost = null;
  let _embedController = null;
  let _embedToken = 0;
  let _embedAllReleases = [];
  let _embedFilterSpec = null;
  let _embedActiveReleases = [];
  let _embedKind = 'scene';
  let _embedHighlightedIdx = -1;
  let _embedPaintGen = 0;

  function _releaseKeywordMatches(title, query) {
    const words = value => String(value || '').normalize('NFKD')
      .replace(/\p{M}/gu, '').toLowerCase()
      .replace(/[’']/g, '').match(/[\p{L}\p{N}]+/gu) || [];
    const terms = words(query);
    if (!terms.length) return true;
    const titleWords = words(title);
    // AND across terms, independent of release punctuation and word order.
    // Prefixes allow "1080" → "1080p", without "anal" matching "canal".
    return terms.every(term => titleWords.some(word => word.startsWith(term)));
  }

  function _embedCtx() {
    return {
      get all() {
        const keyword = (_embedHost?.dataset.viceKeyword || '').trim();
        return keyword ? _embedAllReleases.filter(rel => _releaseKeywordMatches(rel.title, keyword)) : _embedAllReleases;
      },
      getFilterSpec: () => _embedFilterSpec,
      setFilterSpec: (v) => { _embedFilterSpec = v; },
      getActive: () => _embedActiveReleases,
      setActive: (v) => { _embedActiveReleases = v; },
      getHighlight: () => _embedHighlightedIdx,
      setHighlight: (v) => { _embedHighlightedIdx = v; },
      getSearchToken: () => _embedToken,
      getPaintGen: () => _embedPaintGen,
      bumpPaintGen: () => ++_embedPaintGen,
      getKind: () => _embedKind,
    };
  }

  function _wireEmbedHost(hostEl) {
    if (!hostEl || hostEl.dataset.tsProwlarrEmbedWired) return;
    hostEl.dataset.tsProwlarrEmbedWired = '1';
    hostEl.addEventListener('click', (ev) => {
      const chip = ev.target.closest('[data-filter-all],[data-filter-qual]');
      if (chip && hostEl.contains(chip)) {
        ev.preventDefault();
        ev.stopPropagation();
        if (chip.hasAttribute('data-filter-all')) {
          _embedFilterSpec = null;
        } else if (chip.hasAttribute('data-filter-qual')) {
          const lab = chip.getAttribute('data-filter-qual') || '';
          const pat = _prowlarrBarPatternByLabel(lab);
          _embedFilterSpec = pat ? { kind: 'qual', pattern: pat, label: lab } : null;
        }
        const statusEl = hostEl.querySelector('.ts-prowlarr-embed-status');
        const filtersEl = hostEl.querySelector('.ts-prowlarr-embed-filters');
        const resultsEl = hostEl.querySelector('.ts-prowlarr-embed-results');
        if (statusEl && filtersEl && resultsEl) {
          _prowlarrPaintResultTable(statusEl, filtersEl, resultsEl, _embedCtx(), _embedToken);
        }
        return;
      }
      const grab = ev.target.closest('.ts-prowlarr-grab');
      if (grab && hostEl.contains(grab)) _onEmbedGrabClick(ev);
    });
    const resultsEl = hostEl.querySelector('.ts-prowlarr-embed-results');
    if (resultsEl) {
      resultsEl.addEventListener('mouseover', (ev) => {
        const row = ev.target.closest('.ts-prowlarr-row');
        if (!row) return;
        const idx = parseInt(row.dataset.rowIdx, 10);
        if (Number.isFinite(idx)) _setHighlightedIdxIn(ev.currentTarget, idx, false, _embedCtx());
      });
    }
  }

  async function _onEmbedGrabClick(ev) {
    const btn = ev.target.closest('.ts-prowlarr-grab');
    if (!btn) return;
    ev.preventDefault();
    ev.stopPropagation();
    const idx = parseInt(btn.dataset.releaseIdx, 10);
    const result = _embedActiveReleases[idx];
    if (!result) return;
    btn.disabled = true;
    btn.classList.remove('is-sent');
    btn.innerHTML = '<span class="loader loader--btn" role="status" aria-label="Loading"></span>';
    try {
      const isTor = result.type === 'torrent';
      const downloadUrl = isTor && result.magnet ? result.magnet : (result.download_url || '');
      const r = await fetch('/api/prowlarr/grab', {
        method: 'POST',
        credentials: 'same-origin',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({
          guid: result.guid,
          indexer_id: result.indexer_id,
          type: result.type,
          download_url: downloadUrl,
          title: result.title || result.clean_title || result.name || '',
          kind: (['movie', 'jav', 'vice'].includes(_embedKind) ? _embedKind : 'scene'),
        }),
      });
      const d = await r.json();
      if (d && d.ok) {
        btn.classList.add('is-sent');
        btn.innerHTML = '<i class="fa-solid fa-check"></i>';
      } else {
        btn.disabled = false;
        btn.innerHTML = '<i class="fa-solid fa-download"></i>';
        if (typeof window.toast === 'function') {
          window.toast((d && d.error) || 'Could not send to download client', { kind: 'error' });
        } else {
          alert((d && d.error) || 'Could not send to download client');
        }
      }
    } catch (e) {
      btn.disabled = false;
      btn.innerHTML = '<i class="fa-solid fa-download"></i>';
      if (typeof window.toast === 'function') {
        window.toast(e.message || 'Failed', { kind: 'error' });
      } else {
        alert(e.message || 'Failed');
      }
    }
  }

  /** Compose the list of ``q=`` strings to fan out to Prowlarr for a
   * given caller. Callers with a known performer name pass it as
   * ``o.performer`` — for multi-word names we push a phrase-quoted
   * variant ("Sarah Jane") so indexers that honour phrase search return
   * only releases where those tokens sit together, not "Sarah Smith"
   * false-positives. An unquoted title query always accompanies the
   * quoted one so indexers that reject or strip quotes still get a
   * shot at matching. Backend dedupes by guid across queries.
   */
  function _composeProwlarrQueries(o, title) {
    const queries = [];
    const perf = (o.performer || '').trim();
    const perfStr = (o.performers || '').trim();
    const studio = (o.studio || '').trim();
    if (!o.kind || o.kind === 'scene') {
      const names = _prowlarrPerformerList(o).slice(0, 4);
      if (names.length) {
        for (const name of names) {
          queries.push(`${name} ${title}`.trim());
          if (studio) queries.push(`${name} ${studio}`);
        }
        return [...new Set(queries)];
      }
    }
    const perfHasSpace = perf && /\s/.test(perf);
    const titleLower = title.toLowerCase();
    const perfLower = perf.toLowerCase();
    if (perf && perfHasSpace) {
      const quoted = `"${perf}"`;
      if (titleLower === perfLower) {
        queries.push(quoted);
      } else {
        queries.push(`${quoted} ${title}`);
      }
    }
    queries.push(title);
    if (o.dotVariant && /\s/.test(title)) {
      queries.push(title.replace(/\s+/g, '.'));
    }
    if (perfStr && studio) {
      const perfSQuoted = /\s/.test(perfStr) ? `"${perfStr}"` : perfStr;
      const studioQ = `${perfSQuoted} ${studio}`.trim();
      if (studioQ.toLowerCase() !== title.toLowerCase()) queries.push(studioQ);
    }
    return queries;
  }

  /** Split an opts.performers CSV / opts.performer single into a
   * de-duped list of trimmed names. */
  function _prowlarrPerformerList(o) {
    const raw = [];
    if (o && typeof o.performer === 'string' && o.performer.trim()) {
      raw.push(o.performer);
    }
    if (o && Array.isArray(o.performerList)) {
      o.performerList.forEach((n) => raw.push(n));
    }
    if (o && typeof o.performers === 'string' && o.performers.trim()) {
      o.performers.split(',').forEach((n) => raw.push(n));
    }
    const out = [];
    const seen = new Set();
    raw.forEach((n) => {
      const s = String(n || '').trim();
      if (!s) return;
      const k = s.toLowerCase();
      if (seen.has(k)) return;
      seen.add(k);
      out.push(s);
    });
    return out;
  }

  /** Append the strict-scene params to a URLSearchParams when the
   * caller has enough scene context (title + at least one performer +
   * either studio or the title itself). The backend then runs a
   * whole-phrase filter: keeps a release only when (title-in-order
   * AND some performer) OR (some performer AND studio), so releases
   * that only share a common word with the performer stop leaking
   * through (``SCARLET.SKIES`` no longer passes a ``Scarlet`` search
   * for scene ``SCARLET 03``). Callers can opt out explicitly with
   * ``strictScene: false``. */
  function _appendStrictSceneParams(params, o, title) {
    if (!o || o.strictScene === false) return;
    if (o.kind && o.kind !== 'scene') return;
    const perfs = _prowlarrPerformerList(o);
    if (!perfs.length) return;
    const studio = (o.studio || '').trim();
    const sceneTitle = (title || '').trim();
    if (!sceneTitle && !studio) return;
    if (sceneTitle) params.append('strict_scene_title', sceneTitle);
    if (studio) params.append('strict_studio', studio);
    perfs.forEach((p) => params.append('strict_performer', p));
  }

  window.tsSceneProwlarrParams = function (opts) {
    const title = (opts.title || '').trim();
    const params = new URLSearchParams();
    _composeProwlarrQueries(opts, title).forEach(query => params.append('q', query));
    params.append('strict_match', '1');
    _appendStrictSceneParams(params, opts, title);
    return params;
  };

  window.unmountEmbeddedProwlarrSearch = function (hostEl) {
    if (hostEl && _embedHost && _embedHost !== hostEl) return;
    if (_embedController) _embedController.abort();
    _embedController = null;
    _embedHost = null;
    _embedToken++;
    _embedAllReleases = [];
    _embedFilterSpec = null;
    _embedActiveReleases = [];
    _embedHighlightedIdx = -1;
  };

  function _mergeSearchPages(previous, current) {
    const seen = new Set();
    return [...(previous || []), ...(current || [])].filter(item => {
      const key = item.guid || item.download_url || item.magnet || item.title;
      if (seen.has(key)) return false;
      seen.add(key); return true;
    }).sort((a,b) => (a.type === 'torrent') - (b.type === 'torrent')
      || (Number(b.published_ts) || 0) - (Number(a.published_ts) || 0));
  }
  function _showSearchContinuation(status, data, next) {
    if (!data.partial) return;
    const note = document.createElement('span');
    note.textContent = ' — Partial results. ';
    note.title = (data.warnings || []).join('\n');
    status.appendChild(note);
    if (data.continuation) {
      const button = document.createElement('button');
      button.type = 'button'; button.className = 'btn-secondary';
      button.textContent = 'Continue search';
      button.onclick = () => { button.disabled = true; next(); };
      status.appendChild(button);
    }
  }

  window.filterEmbeddedProwlarrKeyword = function (hostEl, keyword) {
    if (!hostEl) return;
    hostEl.dataset.viceKeyword = String(keyword || '').trim();
    if (_embedHost !== hostEl) return;
    _prowlarrPaintResultTable(hostEl.querySelector('.ts-prowlarr-embed-status'),
      hostEl.querySelector('.ts-prowlarr-embed-filters'), hostEl.querySelector('.ts-prowlarr-embed-results'), _embedCtx(), _embedToken);
  };

  window.mountEmbeddedProwlarrSearch = async function (hostEl, opts) {
    if (!hostEl) return;
    const o = opts || {};
    const title = (o.title || '').trim();
    if (!title) return;
    window.unmountEmbeddedProwlarrSearch(_embedHost);
    const controller = new AbortController();
    _embedController = controller;
    _embedHost = hostEl;
    _embedKind = (['movie', 'scene', 'jav', 'vice'].includes(o.kind)) ? o.kind : 'scene';
    _embedFilterSpec = null;
    _embedHighlightedIdx = -1;
    _queuedTitlesNorm = new Set();
    _wireEmbedHost(hostEl);

    const statusEl = hostEl.querySelector('.ts-prowlarr-embed-status');
    const filtersEl = hostEl.querySelector('.ts-prowlarr-embed-filters');
    const resultsEl = hostEl.querySelector('.ts-prowlarr-embed-results');
    if (!statusEl || !resultsEl) return;

    if (filtersEl) {
      filtersEl.innerHTML = '';
      filtersEl.hidden = true;
    }
    statusEl.textContent = '';
    resultsEl.innerHTML = '<div class="ts-prowlarr-popup-empty"><span class="loader" role="status" aria-label="Searching Prowlarr"></span></div>';
    _refreshQueuedTitles().catch(() => {});

    const myToken = ++_embedToken;
    try {
      let d;
      if (Array.isArray(o.preloadedResults) && o.preloadedResults.length) {
        d = { results: o.preloadedResults };
      } else {
        const params = new URLSearchParams(o.searchUrl ? new URL(o.searchUrl, location.href).search : '');
        if (!o.searchUrl) _composeProwlarrQueries(o, title).forEach((q) => params.append('q', q));
        if (!o.searchUrl && o.requirePerformer && (o.performer || '').trim()) {
          params.append('require_performer', o.performer.trim());
        }
        if (!o.searchUrl && o.strictMatch !== false) params.append('strict_match', '1');
        if (!o.searchUrl) _appendStrictSceneParams(params, o, title);
        if (o.continuation) params.set('cursor', JSON.stringify(o.continuation));
        const r = await fetch('/api/prowlarr/search?' + params.toString(), { credentials: 'same-origin', signal: AbortSignal.any([controller.signal, AbortSignal.timeout(30000)]) });
        d = await r.json();
        if (!r.ok) throw new Error(d.error || d.detail || 'Prowlarr request failed (HTTP ' + r.status + ')');
      }
      if (myToken !== _embedToken || _embedHost !== hostEl) return;
      if (d && !d.error) d.results = _mergeSearchPages(o.previousResults, d.results);
      if (d && d.error) throw new Error(d.error);
      let releases = ((d && d.results) || []).slice();
      const totalRaw = releases.length;
      if (o.dedupe !== false) {
        const aggressive = o.dedupe !== 'norm';
        releases = _dedupeProwlarrReleases(releases, aggressive);
      }
      _embedAllReleases = releases;
      if (!_embedAllReleases.length) {
        _embedActiveReleases = [];
        if (filtersEl) {
          filtersEl.innerHTML = '';
          filtersEl.hidden = true;
        }
        statusEl.innerHTML = '<strong>0</strong> releases found';
        resultsEl.innerHTML = '<div class="ts-prowlarr-popup-empty">No releases matched this title on your configured indexers.</div>';
        _showSearchContinuation(statusEl, d, () => window.mountEmbeddedProwlarrSearch(hostEl, {...o, preloadedResults:null, continuation:d.continuation, previousResults:d.results}));
        return;
      }
      _prowlarrPaintResultTable(statusEl, filtersEl, resultsEl, _embedCtx(), myToken);
      if (totalRaw > releases.length && o.dedupe !== false && !hostEl.dataset.viceKeyword) {
        statusEl.innerHTML = `<strong>${releases.length}</strong> unique release${releases.length === 1 ? '' : 's'} <span class="ts-prowlarr-embed-status-dim">(${totalRaw} before dedupe)</span>`;
      }
      _showSearchContinuation(statusEl, d, () => window.mountEmbeddedProwlarrSearch(hostEl, {...o, preloadedResults:null, continuation:d.continuation, previousResults:d.results}));
    } catch (e) {
      if (myToken !== _embedToken || _embedHost !== hostEl) return;
      statusEl.textContent = '';
      if (!controller.signal.aborted) window.toast?.(
        e.name === 'TimeoutError' ? 'Prowlarr search timed out. Click to retry.' : 'Prowlarr: ' + (e.message || e) + '. Click to retry.',
        {kind: 'error', timeout: 60000, action: {label: 'Retry', callback: () => {
          if (hostEl.isConnected) window.mountEmbeddedProwlarrSearch(hostEl, o);
        }}});
      resultsEl.innerHTML = '';
      if (filtersEl) {
        filtersEl.innerHTML = '';
        filtersEl.hidden = true;
      }
    }
  };

  // ─── Scene-info left pane ──────────────────────────────────────────
  // Renders a /scenes-style poster + plot/meta/perfs/tags using the
  // shared `.scene-card` / `.movie-card` CSS already in app-shell.css.
  // Loads in parallel with the Prowlarr search — never blocks results.
  let _infoToken = 0;

  function _humanDuration(secs) {
    const s = Math.max(0, parseInt(secs, 10) || 0);
    if (!s) return '';
    const h = Math.floor(s / 3600);
    const m = Math.floor((s % 3600) / 60);
    if (h > 0) return m ? `${h}h ${m}m` : `${h}h`;
    if (m > 0) return `${m}m`;
    return `${s}s`;
  }

  function _paintInfoPaneSkeleton(host, opts) {
    if (!host) return;
    host.hidden = false;
    const portrait = (opts.kind === 'movie' || opts.kind === 'jav' || opts.source === 'javstash' || opts.source === 'tmdb');
    host.innerHTML = `
      <div class="ts-prowlarr-info">
        <div class="ts-prowlarr-info-skeleton ts-prowlarr-info-skeleton-poster${portrait ? ' is-portrait' : ''}"></div>
        <div class="ts-prowlarr-info-skeleton ts-prowlarr-info-skeleton-line" style="width:78%"></div>
        <div class="ts-prowlarr-info-skeleton ts-prowlarr-info-skeleton-line" style="width:55%"></div>
        <div class="ts-prowlarr-info-skeleton ts-prowlarr-info-skeleton-line" style="width:92%;height:48px"></div>
      </div>`;
  }

  function _paintInfoPaneData(host, info) {
    if (!host) return;
    if (!info || !info.ok) {
      host.innerHTML = `<div class="ts-prowlarr-info"><div class="ts-prowlarr-info-error">Scene info unavailable.</div></div>`;
      return;
    }
    const kind = info.kind || 'scene';
    const isJav = kind === 'jav';
    const isMovie = kind === 'movie';
    const poster = info.poster || '';
    const backdrop = info.backdrop || '';

    // Poster — mirror the /scenes card markup so the existing
    // VHS/sleeve overlays + cover-split logic apply automatically.
    let posterHtml;
    if (isJav && backdrop && backdrop !== poster) {
      posterHtml = `
        <div class="movie-card">
          <div class="img-load img-load--jav-duo" data-jav-slot-ready="0">
            <div class="jav-duo-slot jav-duo-slot--back">
              <img class="movie-poster" src="${_esc(backdrop)}" alt="" loading="lazy" onload="this.closest('.img-load')?.classList.add('ready');typeof tsApplyMovieCoverSplit==='function'&&tsApplyMovieCoverSplit(this,'back')">
            </div>
            <div class="jav-duo-slot jav-duo-slot--front">
              <img class="movie-poster" src="${_esc(poster)}" alt="" loading="lazy" onload="this.closest('.img-load')?.classList.add('ready');typeof tsApplyMovieCoverSplit==='function'&&tsApplyMovieCoverSplit(this,'front')">
            </div>
            <div class="duo-tint" aria-hidden="true"></div>
          </div>
        </div>`;
    } else if (isMovie || isJav) {
      posterHtml = `
        <div class="movie-card">
          <div class="img-load">
            <img class="movie-poster" src="${_esc(poster || '/static/img/poster.webp')}" alt="" loading="lazy" onload="this.closest('.img-load')?.classList.add('ready');typeof tsApplyMovieCoverSplit==='function'&&tsApplyMovieCoverSplit(this,'solo')" onerror="this.src='/static/img/poster.webp'">
            <div class="duo-tint" aria-hidden="true"></div>
          </div>
        </div>`;
    } else {
      posterHtml = `
        <div class="scene-card">
          <div class="img-load">
            <img class="scene-thumb" src="${_esc(poster || '/static/img/missing.webp')}" alt="" loading="lazy" onload="this.closest('.img-load')?.classList.add('ready')" onerror="this.src='/static/img/missing.webp';this.closest('.img-load')?.classList.add('ready')">
            <div class="duo-tint" aria-hidden="true"></div>
          </div>
        </div>`;
    }

    const studio = info.studio || {};
    const studioLogo = studio.logo_url || '';
    const studioName = studio.name || '';
    const studioHtml = (studioLogo || studioName)
      ? `<div class="ts-prowlarr-info-studio">${
          studioLogo
            ? `<img src="${_esc(studioLogo)}" alt="${_esc(studioName)}" onerror="this.style.display='none'">`
            : ''
        }${studioName ? `<span class="ts-prowlarr-info-studio-name">${_esc(studioName)}</span>` : ''}</div>`
      : '';

    const dateBit = (info.release_date || '').slice(0, 10);
    const durBit = _humanDuration(info.duration);
    const metaBits = [dateBit, durBit].filter(Boolean);
    const metaHtml = metaBits.length
      ? `<div class="ts-prowlarr-info-meta">${metaBits.map(t => `<span>${_esc(t)}</span>`).join('')}</div>`
      : '';

    const plot = (info.plot || '').trim();
    const plotHtml = plot ? `<p class="ts-prowlarr-info-plot">${_esc(plot)}</p>` : '';

    const perfs = Array.isArray(info.performers) ? info.performers : [];
    const perfHtml = perfs.length
      ? `<div class="ts-prowlarr-info-perfs">${perfs.map(p => {
          const nm = (p && p.name) || '';
          if (!nm) return '';
          const initial = nm.charAt(0).toUpperCase() || '?';
          const headHtml = (p && p.image)
            ? `<img src="${_esc(p.image)}" alt="" loading="lazy" referrerpolicy="no-referrer" onerror="this.replaceWith(Object.assign(document.createElement('span'),{className:'ts-prowlarr-info-perf-initial',textContent:'${_esc(initial)}'}))">`
            : `<span class="ts-prowlarr-info-perf-initial">${_esc(initial)}</span>`;
          return `<div class="ts-prowlarr-info-perf">${headHtml}<span class="ts-prowlarr-info-perf-name">${_esc(nm)}</span></div>`;
        }).filter(Boolean).join('')}</div>`
      : '';

    const tags = Array.isArray(info.tags) ? info.tags : [];
    const tagHtml = tags.length
      ? `<div class="ts-prowlarr-info-tags">${tags.map(t => `<span class="ts-prowlarr-info-tag">${_esc(t)}</span>`).join('')}</div>`
      : '';

    host.innerHTML = `
      <div class="ts-prowlarr-info ts-prowlarr-info--${_esc(kind)}">
        <div class="ts-prowlarr-info-poster">${posterHtml}</div>
        ${info.title ? `<h3 class="ts-prowlarr-info-title">${_esc(info.title)}</h3>` : ''}
        ${studioHtml}
        ${metaHtml}
        ${plotHtml}
        ${perfHtml}
        ${tagHtml}
      </div>`;
  }

  async function _loadInfoPane(host, opts) {
    const myToken = ++_infoToken;
    try {
      const params = new URLSearchParams({
        source: opts.source,
        id: opts.ext_id,
        kind: opts.kind || 'scene',
      });
      const r = await window.tsModalFetch('tsProwlarrPopup', '/api/scene-info?' + params.toString(), { credentials: 'same-origin' });
      const d = await r.json();
      if (myToken !== _infoToken) return;
      _paintInfoPaneData(host, d);
    } catch (e) { if (e?.name === 'AbortError') return;
      if (myToken !== _infoToken) return;
      _paintInfoPaneData(host, { ok: false, error: String(e && e.message || e) });
    }
  }

  window.openProwlarrSearchPopup = async function (opts) {
    ensureMarkup();
    const o = opts || {};
    const title = (o.title || '').trim();
    if (!title) return;
    // Resolve the active kind: explicit opts.kind wins, else stored
    // preference, else fallback to scene. Whatever resolves becomes the
    // initial state of the in-popup toggle.
    const explicitKind = DOWNLOAD_KINDS.includes(o.kind) ? o.kind : null;
    _activeKind = explicitKind || _readStoredKind() || 'scene';
    _highlightedIdx = -1;
    _queuedTitlesNorm = new Set();
    const overlay = document.getElementById('tsProwlarrPopup');
    const headerEl = document.getElementById('tsProwlarrPopupHeader');
    const statusEl = document.getElementById('tsProwlarrPopupStatus');
    const resultsEl = document.getElementById('tsProwlarrPopupResults');
    const filtersEl = document.getElementById('tsProwlarrPopupFilters');
    if (filtersEl) {
      filtersEl.innerHTML = '';
      filtersEl.hidden = true;
    }
    headerEl.innerHTML = `
      <span class="ts-prowlarr-popup-title">PROWLARR: ${_esc(title)}</span>
      <div class="ts-prowlarr-kind-toggle" role="group" aria-label="Download category">
        <button type="button" data-kind="scene" class="${_activeKind === 'scene' ? 'is-active' : ''}">Scene</button>
        <button type="button" data-kind="movie" class="${_activeKind === 'movie' ? 'is-active' : ''}">Movie</button>
        <button type="button" data-kind="jav" class="${_activeKind === 'jav' ? 'is-active' : ''}">JAV</button>
        <button type="button" data-kind="vice" class="${_activeKind === 'vice' ? 'is-active' : ''}">Vice</button>
      </div>`;
    headerEl.querySelectorAll('.ts-prowlarr-kind-toggle button').forEach((btn) => {
      btn.setAttribute('aria-pressed', String(btn.dataset.kind === _activeKind));
      btn.addEventListener('click', () => {
        _activeKind = btn.dataset.kind;
        _writeStoredKind(_activeKind);
        headerEl.querySelectorAll('.ts-prowlarr-kind-toggle button').forEach((b) => {
          b.classList.toggle('is-active', b.dataset.kind === _activeKind);
          b.setAttribute('aria-pressed', String(b.dataset.kind === _activeKind));
        });
      });
    });
    statusEl.textContent = 'Searching Prowlarr…';
    resultsEl.innerHTML = '<div class="ts-prowlarr-popup-empty">Please wait…</div>';
    overlay.classList.add('open');
    // Scene-info left pane — fire-and-forget. Only shown when the caller
    // passed a `{source, ext_id}` pair (the caller side has scene
    // identity). For typed-search / vice / name-only invocations the
    // pane stays hidden and the popup keeps its single-column layout.
    const infoEl = document.getElementById('tsProwlarrPopupInfo');
    if (infoEl) {
      const infoSource = (o.source || '').toLowerCase().trim();
      const infoExtId = (o.ext_id || '').trim();
      if (infoSource && infoExtId) {
        _paintInfoPaneSkeleton(infoEl, { kind: o.kind, source: infoSource });
        _loadInfoPane(infoEl, { source: infoSource, ext_id: infoExtId, kind: o.kind || 'scene' });
      } else {
        infoEl.hidden = true;
        infoEl.innerHTML = '';
      }
    }
    // Kick off active-queue lookup in parallel — we don't block search
    // results on it, but it usually arrives first and we re-paint badges
    // as soon as it lands. Pulls from both /api/downloads (download
    // client queues) and /api/queue (source-folder waiting room) so any
    // release name the user already has in flight gets badged.
    _refreshQueuedTitles().catch(() => {});
    const myToken = ++_searchToken;
    try {
      let d;
      // Pre-loaded path: when the caller already has matched releases
      // (e.g. an RSS-feed tile click on /downloads — the backend's
      // RSS aggregator runs the matching pass during feed fetch, so
      // by the time the tile renders we already know which releases
      // the user can grab), skip the live Prowlarr query and render
      // them directly. Indexer search tokenises `q=` on whitespace
      // and requires every token to hit, so long descriptive RSS
      // titles routinely returned "0 releases found" even though a
      // perfectly matching release was sitting on the tile already.
      if (Array.isArray(o.preloadedResults) && o.preloadedResults.length) {
        d = { results: o.preloadedResults };
      } else {
        // Query composition (unquoted-title fallback, dot-variant,
        // quoted-performer, perf+studio combo) lives in the shared
        // `_composeProwlarrQueries` helper so this call and the embedded
        // popup path stay in sync.
        const params = new URLSearchParams(o.searchUrl ? new URL(o.searchUrl, location.href).search : '');
        if (!o.searchUrl) _composeProwlarrQueries(o, title).forEach((q) => params.append('q', q));
        if (!o.searchUrl && o.requirePerformer && (o.performer || '').trim()) {
          params.append('require_performer', o.performer.trim());
        }
        if (!o.searchUrl && o.strictMatch !== false) params.append('strict_match', '1');
        if (!o.searchUrl) _appendStrictSceneParams(params, o, title);
        if (o.continuation) params.set('cursor', JSON.stringify(o.continuation));
        const r = await window.tsModalFetch('tsProwlarrPopup', '/api/prowlarr/search?' + params.toString(), { credentials: 'same-origin' });
        d = await r.json();
      }
      if (myToken !== _searchToken) return;
      if (d && !d.error) d.results = _mergeSearchPages(o.previousResults, d.results);
      if (d && d.error) {
        statusEl.textContent = d.error;
        resultsEl.innerHTML = '';
        if (filtersEl) {
          filtersEl.innerHTML = '';
          filtersEl.hidden = true;
        }
        return;
      }
      const releases = (d && d.results) || [];
      _prowlarrAllReleases = releases.slice();
      _prowlarrFilterSpec = null;
      _prowlarrChipOpts = Object.assign({}, o, {
        title,
        studio: (o.studio || '').trim(),
        performers: (o.performers || '').trim(),
        performer: (o.performer || '').trim(),
      });
      _prowlarrResultToken = myToken;
      if (!_prowlarrAllReleases.length) {
        _activeReleases = [];
        if (filtersEl) {
          filtersEl.innerHTML = '';
          filtersEl.hidden = true;
        }
        statusEl.innerHTML = '<strong>0</strong> releases found';
        resultsEl.innerHTML = '<div class="ts-prowlarr-popup-empty">No releases matched this title on your configured indexers.</div>';
        _showSearchContinuation(statusEl, d, () => window.openProwlarrSearchPopup({...o, preloadedResults:null, continuation:d.continuation, previousResults:d.results}));
        return;
      }
      _prowlarrPaintResultTable(statusEl, filtersEl, resultsEl, _popupCtx(), myToken);
      _showSearchContinuation(statusEl, d, () => window.openProwlarrSearchPopup({...o, preloadedResults:null, continuation:d.continuation, previousResults:d.results}));
    } catch (e) { if (e?.name === 'AbortError') return;
      if (myToken !== _searchToken) return;
      statusEl.textContent = 'Search error: ' + (e.message || e);
      resultsEl.innerHTML = '';
      const fe = document.getElementById('tsProwlarrPopupFilters');
      if (fe) {
        fe.innerHTML = '';
        fe.hidden = true;
      }
    }
  };
})();

// ── Global toast → header activity banner ───────────────────────
// Routes to TsActivity.pushAlert (icon dot, message on hover, click
// to dismiss). Queues until activity-banner.js loads if needed.
//
// Usage:
//   toast('Filed.');
//   toast('Filing failed', { kind: 'error' });
//   toast('Network error', { kind: 'error', action: { label: 'Retry', callback: doRetry } });
(function () {
  var _pendingToasts = [];

  function flushPendingToasts() {
    if (!window.TsActivity || typeof window.TsActivity.pushAlert !== 'function') return;
    while (_pendingToasts.length) {
      var item = _pendingToasts.shift();
      window.TsActivity.pushAlert(item.message, item.opts);
    }
  }

  function toast(message, opts) {
    if (!message) return null;
    opts = opts || {};
    if (window.TsActivity && typeof window.TsActivity.pushAlert === 'function') {
      return window.TsActivity.pushAlert(message, opts);
    }
    _pendingToasts.push({ message: message, opts: opts });
    if (_pendingToasts.length > 32) _pendingToasts.shift();
    if (typeof console !== 'undefined' && console.warn) {
      console.warn('[toast]', message);
    }
    return null;
  }

  window.toast = toast;
  window.__tsFlushPendingToasts = flushPendingToasts;
  document.addEventListener('DOMContentLoaded', flushPendingToasts);
})();

/** Wide combined front+back cover art: crop portrait slots with object-position (right = front, left = back). */
(function () {
  var SPLIT_CLASS_FRONT = 'movie-poster--split-front';
  var SPLIT_CLASS_BACK = 'movie-poster--split-back';
  var DEFAULT_MIN_ASPECT = 1.34;
  var FORCED_MIN_ASPECT = 1.05;

  function clearSplitClasses(el) {
    if (!el || !el.classList) return;
    el.classList.remove(SPLIT_CLASS_FRONT, SPLIT_CLASS_BACK);
  }

  /**
   * @param {HTMLImageElement} img
   * @param {'front'|'back'|'solo'} side — solo = single slot (prefer right crop when wide)
   * @param {{ force?: boolean }} [opts] — force=true when API marks combined spread (lower aspect threshold)
   */
  function tsApplyMovieCoverSplit(img, side, opts) {
    if (!img || !img.naturalWidth || !img.naturalHeight) return;
    opts = opts || {};
    var w = img.naturalWidth;
    var h = img.naturalHeight;
    var force = !!opts.force || img.getAttribute('data-force-split') === '1';
    var minA = force ? FORCED_MIN_ASPECT : DEFAULT_MIN_ASPECT;
    if ((w / h) < minA) {
      clearSplitClasses(img);
      return;
    }
    clearSplitClasses(img);
    if (side === 'back') {
      img.classList.add(SPLIT_CLASS_BACK);
    } else {
      img.classList.add(SPLIT_CLASS_FRONT);
    }
  }
  window.tsApplyMovieCoverSplit = tsApplyMovieCoverSplit;
})();

/** Local PNGs for the movie/JAV detail popup (cassette frame, paper overlay, sticker).
 *  Loads one file per idle slice so feed posters and API calls aren't starved.
 *  opts.immediate — start the queue now (e.g. hover / popup open), still low priority.
 *  opts.defer — when true (default), wait for requestIdleCallback before the first file. */
window.tsPreloadMovieDetailChrome = (function () {
  var urls = [
    '/static/img/vhs.webp',
    '/static/img/vhsoverlay.webp',
    '/static/img/sticker.webp',
  ];
  var queued = false;
  var pumping = false;
  var index = 0;

  function scheduleNext() {
    if (index >= urls.length) return;
    if (pumping) return;
    pumping = true;
    var run = function () {
      pumping = false;
      if (index >= urls.length) return;
      var src = urls[index++];
      var img = new Image();
      if ('fetchPriority' in HTMLImageElement.prototype) {
        try { img.fetchPriority = 'low'; } catch (_) {}
      }
      img.decoding = 'async';
      var done = function () {
        if (typeof requestIdleCallback === 'function') {
          requestIdleCallback(function () { scheduleNext(); }, { timeout: 10000 });
        } else {
          setTimeout(scheduleNext, 80);
        }
      };
      img.onload = done;
      img.onerror = done;
      img.src = src;
    };
    if (typeof requestIdleCallback === 'function') {
      requestIdleCallback(run, { timeout: 10000 });
    } else {
      setTimeout(run, 80);
    }
  }

  return function tsPreloadMovieDetailChrome(opts) {
    opts = opts || {};
    if (opts.immediate) {
      if (!queued) {
        queued = true;
        index = 0;
      }
      scheduleNext();
      return;
    }
    if (queued && !opts.force) return;
    queued = true;
    index = 0;
    var delay = typeof opts.delay === 'number' ? opts.delay : 0;
    var run = function () { scheduleNext(); };
    if (delay > 0) {
      setTimeout(run, delay);
      return;
    }
    if (typeof requestIdleCallback === 'function') {
      requestIdleCallback(run, { timeout: opts.timeout || 12000 });
    } else {
      setTimeout(run, 4000);
    }
  };
})();

/* Debounced-input dispatcher — coalesces rapid keystrokes on filter
 * boxes so the table/grid doesn't full-render on every character.
 *
 *   <input oninput="tsDebouncedInput('favFilter', render, 100)">
 *
 * Each (key, fn) pair keeps its own timer. ms defaults to 100, which
 * matches "feels instant" perception while skipping ~95% of the
 * intermediate renders during a typed query. */
window.tsDebouncedInput = (function () {
  var timers = new Map();
  return function (key, fn, ms) {
    if (typeof ms !== 'number') ms = 100;
    var prev = timers.get(key);
    if (prev) clearTimeout(prev);
    timers.set(key, setTimeout(function () { timers.delete(key); fn(); }, ms));
  };
})();

/* Glass-style confirm dialog. Drop-in replacement for window.confirm()
 * that returns a Promise<boolean>. Matches the rest of the modal
 * chrome so destructive actions don't fall back to the browser's
 * native dialog (which doesn't honour the dark theme).
 *
 *   const ok = await tsConfirm('Delete this row?');
 *   if (ok) doDelete();
 *
 * Options:
 *   {
 *     title:   'Confirm'           // header text
 *     confirm: 'Confirm'           // OK button label
 *     cancel:  'Cancel'            // cancel button label
 *     destructive: true            // styles confirm as red/danger
 *   }
 */
window.tsConfirm = function (message, opts) {
  opts = opts || {};
  return new Promise(function (resolve) {
    var ESC = function (s) {
      return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
        return ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]);
      });
    };
    var overlay = document.createElement('div');
    overlay.className = 'modal-overlay open ts-confirm-overlay';
    overlay.style.cssText = 'position:fixed;inset:0;display:flex;align-items:center;justify-content:center;padding:24px;z-index:1900';
    var destructive = !!opts.destructive;
    var confirmBg = destructive
      ? 'rgba(239,68,68,0.32)' : 'rgba(var(--brand-purple-rgb),0.4)';
    var confirmBorder = destructive
      ? 'rgba(239,68,68,0.7)' : 'rgba(var(--brand-purple-rgb),0.65)';
    var confirmColor = destructive ? '#fca5a5' : 'var(--accent)';
    overlay.innerHTML =
      '<div class="modal-box ts-confirm-box" style="max-width:480px">' +
        '<h3 style="margin:0 0 12px 0;font-family:var(--font-display,var(--mono));font-size:var(--text-section)">' +
          ESC(opts.title || 'Confirm') +
        '</h3>' +
        '<div class="ts-confirm-msg" style="font-size:var(--text-body);line-height:1.5;color:var(--text);margin-bottom:18px;white-space:pre-wrap">' +
          ESC(message) +
        '</div>' +
        '<div class="ts-link-modal-foot">' +
          '<button type="button" class="ts-confirm-cancel" ' +
            'style="background:transparent;border:1px solid rgba(255,255,255,0.15);' +
            'color:var(--dim);padding:8px 16px;border-radius:6px;font-size:var(--text-body);' +
            'font-family:var(--mono);cursor:pointer;text-transform:uppercase;' +
            'letter-spacing:0.04em">' +
            ESC(opts.cancel || 'Cancel') +
          '</button>' +
          '<button type="button" class="ts-confirm-ok' + (destructive ? ' is-danger' : '') + '" ' +
            'style="background:' + confirmBg + ';border:1px solid ' + confirmBorder +
            ';color:' + confirmColor + ';padding:8px 16px;border-radius:6px;' +
            'font-size:var(--text-body);font-family:var(--mono);cursor:pointer;' +
            'text-transform:uppercase;letter-spacing:0.04em">' +
            ESC(opts.confirm || 'Confirm') +
          '</button>' +
        '</div>' +
      '</div>';
    function done(ok) {
      try { overlay.remove(); } catch (_) {}
      document.removeEventListener('keydown', onKey);
      resolve(!!ok);
    }
    function onKey(e) {
      if (e.key === 'Escape') { e.preventDefault(); done(false); }
      else if (e.key === 'Enter') { e.preventDefault(); done(true); }
    }
    document.body.appendChild(overlay);
    overlay.addEventListener('click', function (e) {
      if (e.target === overlay) done(false);
    });
    overlay.querySelector('.ts-confirm-cancel').addEventListener('click', function () { done(false); });
    overlay.querySelector('.ts-confirm-ok').addEventListener('click', function () { done(true); });
    document.addEventListener('keydown', onKey);
    // Focus the OK button so Enter confirms by default (matches
    // native confirm() muscle memory).
    setTimeout(function () {
      var ok = overlay.querySelector('.ts-confirm-ok');
      if (ok && typeof ok.focus === 'function') ok.focus();
    }, 0);
  });
};

/* ── Shared Wanted-list helpers ──────────────────────────────────────
 * Used to be scoped to scenes-common.js (loaded only on /scenes); now
 * lives in ts-utils.js so every page that renders scene/movie tiles
 * (studio popup, performer popup, movie popup, …) can drop a hover
 * "watch" eye onto each tile without duplicating state.
 *
 * Surface:
 *   window.tsWantedKeys           — Set of "${kind}:${source}:${id}"
 *   window.tsWantedKey(k, s, id)  — normalise to that key shape
 *   window.tsLoadWantedKeys()     — populate from /api/wanted/keys (once)
 *   window.tsDeriveWantedAttrs(scene, defaultKind)
 *   window.tsBuildWantedBtnHtml(scene, defaultKind)
 *
 * One document-level click handler debounces concurrent toggles per key
 * and optimistically flips state for every matching button on the page.
 */
(function () {
  if (window._tsWantedInit) return;
  window._tsWantedInit = true;

  window.tsWantedKeys = new Set();
  window.tsWantedKey = function (kind, source, externalId) {
    return (
      (kind || 'scene').toLowerCase() + ':' +
      (source || '').toLowerCase() + ':' +
      (externalId || '')
    );
  };

  var _wantedLoaded = false;
  var _wantedLoadPromise = null;
  window.tsLoadWantedKeys = function (force) {
    if (_wantedLoaded && !force) return Promise.resolve();
    if (_wantedLoadPromise && !force) return _wantedLoadPromise;
    _wantedLoadPromise = fetch('/api/wanted/keys')
      .then(function (r) { return r.json(); })
      .then(function (d) {
        (d && d.keys || []).forEach(function (k) {
          window.tsWantedKeys.add(window.tsWantedKey(k.kind, k.source, k.external_id));
        });
        _wantedLoaded = true;
      })
      .catch(function () {});
    return _wantedLoadPromise;
  };

  /** Pull kind/source/externalId out of a scene-like row. Returns null
   * when we can't resolve an external_id — caller should skip rendering
   * the button in that case (toggling without an id is meaningless). */
  window.tsDeriveWantedAttrs = function (scene, defaultKind) {
    if (!scene) return null;
    var rawSrc = String(scene.source || '').toLowerCase();
    var norm = rawSrc.indexOf('search_') === 0 ? rawSrc.slice(7) : rawSrc;
    var source = norm.indexOf('tpdb') !== -1 ? 'tpdb'
      : norm === 'stashdb' ? 'stashdb'
      : norm === 'fansdb' ? 'fansdb'
      : norm === 'javstash' ? 'javstash'
      : 'tpdb';
    var externalId = (
      source === 'stashdb'  ? (scene.stash_id    || scene.id || '') :
      source === 'fansdb'   ? (scene.fansdb_id   || scene.id || '') :
      source === 'javstash' ? (scene.javstash_id || scene.id || '') :
                              (scene.tpdb_id     || scene.id || '')
    );
    if (!externalId) return null;
    var kind = defaultKind || 'scene';
    return { kind: kind, source: source, externalId: String(externalId) };
  };

  window.tsBuildWantedBtnHtml = function (scene, defaultKind) {
    var attrs = window.tsDeriveWantedAttrs(scene, defaultKind);
    if (!attrs) return '';
    var wkey = window.tsWantedKey(attrs.kind, attrs.source, attrs.externalId);
    var on = window.tsWantedKeys.has(wkey);
    var title = on ? 'In your Wanted list — click to remove' : 'Add to Wanted';
    return '<button class="scene-wanted-btn' + (on ? ' is-wanted' : '') +
      '" data-wanted-kind="' + esc(attrs.kind) +
      '" data-wanted-source="' + esc(attrs.source) +
      '" data-wanted-id="' + esc(attrs.externalId) +
      '" title="' + esc(title) +
      '" aria-pressed="' + (on ? 'true' : 'false') +
      '" onclick="event.stopPropagation()"><i class="fa-solid fa-eye"></i></button>';
  };

  /** One document-level click handler — runs on every page that loads
   * ts-utils.js. Scenes-common.js no longer registers its own. */
  var _inflightWanted = new Set();
  document.addEventListener('click', function (e) {
    var btn = e.target && e.target.closest && e.target.closest('.scene-wanted-btn');
    if (!btn) return;
    e.preventDefault();
    e.stopPropagation();
    var kind = btn.getAttribute('data-wanted-kind') || 'scene';
    var source = btn.getAttribute('data-wanted-source') || 'tpdb';
    var externalId = btn.getAttribute('data-wanted-id') || '';
    if (!externalId) return;
    var wkey = window.tsWantedKey(kind, source, externalId);
    if (_inflightWanted.has(wkey)) return;
    _inflightWanted.add(wkey);

    var card = btn.closest('.scene-card, .movie-card');
    var grid = window._sceneGridItems;
    var idx = card ? parseInt(card.getAttribute('data-scene-i') || '-1', 10) : -1;
    var scene = (!isNaN(idx) && idx >= 0 && grid && grid[idx]) ? grid[idx] : null;
    var titleFromCard = card
      ? (card.querySelector('.scene-title')?.textContent
         || card.querySelector('.movie-title')?.textContent
         || '')
      : '';
    var thumbFromCard = card
      ? (card.querySelector('.scene-thumb')?.src
         || card.querySelector('.movie-poster')?.src
         || '')
      : '';
    var payload = {
      kind: kind, source: source, external_id: externalId,
      title:       (scene && scene.title)       || titleFromCard,
      studio:      (scene && scene.studio)      || '',
      date:        (scene && scene.date)        || '',
      performers:  (scene && scene.performer)   || '',
      thumb:       (scene && scene.thumb)       || thumbFromCard,
      description: (scene && scene.description) || '',
      tags:        (scene && Array.isArray(scene.tags)) ? scene.tags : [],
      duration:    (scene && scene.duration)    || 0,
    };

    var wasOn = window.tsWantedKeys.has(wkey);
    var applyState = function (on) {
      if (on) window.tsWantedKeys.add(wkey); else window.tsWantedKeys.delete(wkey);
      document.querySelectorAll('.scene-wanted-btn[data-wanted-id="' + CSS.escape(externalId) + '"]').forEach(function (b) {
        b.classList.toggle('is-wanted', !!on);
        b.setAttribute('aria-pressed', on ? 'true' : 'false');
        b.setAttribute('title', on ? 'In your Wanted list — click to remove' : 'Add to Wanted');
      });
    };
    applyState(!wasOn);

    fetch('/api/wanted/toggle', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
    })
      .then(function (r) { return r.json(); })
      .then(function (d) {
        if (d && typeof d.wanted === 'boolean') applyState(d.wanted);
      })
      .catch(function () { applyState(wasOn); })
      .finally(function () { _inflightWanted.delete(wkey); });
  });
})();

// ──────────────────────────────────────────────────────────────────
// Entity permalink helpers (Radarr-style URLs)
//
//   window.tsEntityHref({kind, libraryRowId, stashId, tpdbId,
//     fansdbId, javstashId, name, source})   → "/performer/42" etc.
//   window.tsGotoEntity(opts)                → navigate to that URL
//
// One helper per entity keeps every callsite terse and consistent —
// no hand-rolled URL strings scattered through the app.
// ──────────────────────────────────────────────────────────────────
(function () {
  'use strict';
  function tsEntityHref(opts) {
    if (!opts || typeof opts !== 'object') return '';
    const kind = String(opts.kind || '').toLowerCase();
    if (!kind) return '';
    if (kind === 'movie') {
      const id = opts.tpdbId || opts.tmdbId || opts.stashId || opts.id;
      return id ? '/movie/' + encodeURIComponent(String(id)) : '';
    }
    if (kind !== 'performer' && kind !== 'studio') return '';
    const base = '/' + kind;
    if (opts.libraryRowId != null && opts.libraryRowId !== '' && !isNaN(Number(opts.libraryRowId))) {
      return base + '/' + Number(opts.libraryRowId);
    }
    const qs = new URLSearchParams();
    if (opts.stashId)    qs.set('stash', String(opts.stashId));
    if (opts.tpdbId)     qs.set('tpdb', String(opts.tpdbId));
    if (opts.fansdbId)   qs.set('fansdb', String(opts.fansdbId));
    if (opts.javstashId) qs.set('javstash', String(opts.javstashId));
    if (opts.source)     qs.set('source', String(opts.source));
    if (opts.name)       qs.set('name', String(opts.name));
    const s = qs.toString();
    return s ? (base + '?' + s) : '';
  }
  function tsGotoEntity(opts) {
    const href = tsEntityHref(opts);
    if (href) window.location.href = href;
    return !!href;
  }
  window.tsEntityHref = tsEntityHref;
  window.tsGotoEntity = tsGotoEntity;
})();

// ── Shared phash popover ────────────────────────────────────────────
// Used by /queue and /health to reveal the 16-char hex phash of a
// file with a Copy button. Triggered from a button whose
// ``data-phash`` attribute carries the value. Positioned next to the
// button; closes on click-outside, Esc, scroll, or resize. Falls
// back to selecting the text when navigator.clipboard is unavailable
// (insecure context / old browser).
(function () {
  let _el = null;
  let _closer = null;
  function _close() {
    if (_el && _el.parentElement) _el.parentElement.removeChild(_el);
    _el = null;
    if (_closer) {
      document.removeEventListener('mousedown', _closer, true);
      document.removeEventListener('keydown', _closer, true);
      window.removeEventListener('scroll', _closer, true);
      window.removeEventListener('resize', _closer, true);
      _closer = null;
    }
  }
  function tsShowPhashPopup(ev, btn, searchNearby = false) {
    if (ev && typeof ev.stopPropagation === 'function') ev.stopPropagation();
    if (ev && typeof ev.preventDefault === 'function') ev.preventDefault();
    _close();
    if (!btn) return;
    const phash = (btn.getAttribute('data-phash') || '').trim();
    if (!phash) return;
    const label = (btn.getAttribute('data-phash-label') || 'phash').trim();
    const pop = document.createElement('div');
    pop.className = 'ts-phash-pop';
    pop.setAttribute('role', 'dialog');
    pop.setAttribute('aria-label', 'Perceptual hash');
    pop.innerHTML =
      '<div class="ts-phash-pop-label">' + esc(label) + '</div>' +
      '<div class="ts-phash-pop-value">' + esc(phash) + '</div>' +
      '<div class="ts-phash-pop-actions">' +
        '<button type="button" class="ts-phash-pop-copy" title="Copy to clipboard"><i class="fa-solid fa-copy"></i> Copy</button>' +
        '<button type="button" class="ts-phash-pop-close" title="Close" aria-label="Close">×</button>' +
      '</div>';
    document.body.appendChild(pop);
    _el = pop;
    if (searchNearby) {
      const results = document.createElement('section');
      results.className = 'ts-phash-results';
      results.setAttribute('aria-live', 'polite');
      results.textContent = 'Searching cached fingerprints…';
      pop.appendChild(results);
      const query = new URLSearchParams({phash, filename:btn.dataset.filename || ''});
      fetch('/api/queue/phash-matches?' + query).then(async response => {
        if (!response.ok) throw new Error();
        const data = await response.json();
        if (_el !== pop) return;
        results.textContent = data.matches.length
          ? 'Closest cached fingerprints'
          : 'No cached matches within ' + data.max_bits + ' bits.';
        for (const hit of data.matches) {
          const row = document.createElement('div');
          const sites = {stashdb:'https://stashdb.org', fansdb:'https://fansdb.cc', tpdb:'https://theporndb.net', javstash:'https://javstash.org'};
          const site = Object.hasOwn(sites, hit.source) && sites[hit.source];
          const label = document.createElement(site ? 'a' : 'span');
          label.textContent = hit.source + ' · ' + hit.label;
          label.title = hit.identity;
          if (site) {
            label.href = site + '/scenes/' + encodeURIComponent(hit.identity);
            label.target = '_blank';
            label.rel = 'noopener noreferrer';
          }
          const score = document.createElement('small');
          score.textContent = hit.bits === 0 ? 'Exact fingerprint' : hit.bits + ' of 64 bits differ';
          row.append(label, score);
          results.appendChild(row);
        }
      }).catch(() => { if (_el === pop) results.textContent = 'Fingerprint search unavailable.'; });
    }
    const r = btn.getBoundingClientRect();
    const popH = pop.offsetHeight || 96;
    const popW = pop.offsetWidth  || 240;
    let top = r.bottom + 6;
    if (top + popH > window.innerHeight - 6) top = Math.max(6, r.top - popH - 6);
    let left = r.left + (r.width / 2) - (popW / 2);
    left = Math.max(6, Math.min(left, window.innerWidth - popW - 6));
    pop.style.top  = Math.round(top + window.scrollY) + 'px';
    pop.style.left = Math.round(left + window.scrollX) + 'px';
    const copyBtn = pop.querySelector('.ts-phash-pop-copy');
    if (copyBtn) copyBtn.addEventListener('click', async () => {
      try {
        await navigator.clipboard.writeText(phash);
        copyBtn.innerHTML = '<i class="fa-solid fa-check"></i> Copied';
        setTimeout(() => { if (copyBtn.isConnected) copyBtn.innerHTML = '<i class="fa-solid fa-copy"></i> Copy'; }, 1400);
      } catch {
        const range = document.createRange();
        const val = pop.querySelector('.ts-phash-pop-value');
        if (val) { range.selectNodeContents(val); window.getSelection().removeAllRanges(); window.getSelection().addRange(range); }
      }
    });
    const closeBtn = pop.querySelector('.ts-phash-pop-close');
    if (closeBtn) closeBtn.addEventListener('click', _close);
    _closer = (e) => {
      if (e && e.type === 'keydown' && e.key !== 'Escape') return;
      if (e && (e.type === 'mousedown' || e.type === 'scroll') && e.target instanceof Node && pop.contains(e.target)) return;
      _close();
    };
    setTimeout(() => {
      document.addEventListener('mousedown', _closer, true);
      document.addEventListener('keydown', _closer, true);
      window.addEventListener('scroll', _closer, true);
      window.addEventListener('resize', _closer, true);
    }, 0);
  }
  window.tsShowPhashPopup = tsShowPhashPopup;
})();

// Carry successful library edits across entity pages, tabs and back navigation.
(() => {
  const key = 'ts:library-change';
  for (const type of ['library-row-added', 'library-row-updated', 'lib-entity-changed']) {
    document.addEventListener(type, event => {
      if (typeof window._invalidateLibraryTokens === 'function') window._invalidateLibraryTokens();
      if (event.detail && event.detail.remote) return;
      const detail = event.detail || {};
      const change = {kind: detail.kind, action:detail.action,
        rowId: ['merge','group-add','ungroup'].includes(detail.action) ? null : (detail.rowId || detail.id),
        ts: Date.now(), type, changeId: Date.now().toString(36) + Math.random().toString(36).slice(2)};
      let previous = [];
      try {
        const saved = JSON.parse(localStorage.getItem(key) || "null");
        previous = saved ? (saved.changes || [saved]) : [];
      } catch (_) {}
      change.changes = [...previous.slice(-63), {...change}];
      try { sessionStorage.setItem('ts:library-invalidated', JSON.stringify(change)); } catch (_) {}
      try { localStorage.setItem(key, JSON.stringify(change)); } catch (_) {}
    });
  }
  window.addEventListener('storage', event => {
    if (event.key !== key || !event.newValue) return;
    try {
      const change = JSON.parse(event.newValue);
      document.dispatchEvent(new CustomEvent(change.type, {
        detail: {...change, id: change.rowId, remote: true}
      }));
    } catch (_) {}
  });
})();


// Notify cached consumers once per library revision, including BFCache return.
window.tsOnLibraryChange = function (callback) {
  let marker = null, timer = null;
  try { marker = localStorage.getItem('ts:library-change'); } catch (_) {}
  const schedule = () => {
    clearTimeout(timer);
    timer = setTimeout(() => Promise.resolve(callback()).catch(console.error), 50);
  };
  const check = () => {
    let next;
    try { next = localStorage.getItem('ts:library-change'); } catch (_) { return; }
    if (next && next !== marker) { marker = next; schedule(); }
  };
  for (const type of ['library-row-added','library-row-updated','lib-entity-changed']) {
    document.addEventListener(type, () => {
      try { marker = localStorage.getItem('ts:library-change'); } catch (_) {}
      schedule();
    });
  }
  window.addEventListener('focus', check);
  window.addEventListener('pageshow', check);
  document.addEventListener('visibilitychange', () => { if (!document.hidden) check(); });
};


// Legacy search views expose partial results through the shared continuation UI.
window.tsOfferSearchContinuation = function (data, url) {
  if (!data || !data.partial || !data.continuation) return;
  document.getElementById('tsPartialSearchNotice')?.remove();
  const note = document.createElement('div');
  note.id = 'tsPartialSearchNotice'; note.setAttribute('role','status');
  note.style.cssText = 'position:fixed;bottom:20px;right:20px;z-index:3000;background:var(--panel,#202426);padding:16px;border-radius:10px;box-shadow:0 4px 20px #0008';
  note.append('Search returned partial results. ');
  const button = document.createElement('button');
  button.type='button';button.className='btn-secondary';button.textContent='Continue search';
  button.onclick=() => {
    note.remove();
    window.openProwlarrSearchPopup({title:new URL(url,location.href).searchParams.get('q') || 'Search',
      searchUrl:url, continuation:data.continuation, previousResults:data.results || []});
  };
  note.appendChild(button);
  const close=document.createElement('button');close.type='button';close.className='btn-secondary';
  close.textContent='×';close.setAttribute('aria-label','Dismiss partial search notice');
  close.onclick=()=>note.remove();note.appendChild(close);document.body.appendChild(note);
};

// Shared profile filters apply only to the titles already loaded in that profile.
window.tsProfileOwnershipFilters = async function(host, scenes) {
  const grid = host.querySelector('.pp-scenes-grid'); if (!grid) return;
  const cards = [...grid.querySelectorAll('.scene-card')].filter(c => !c.classList.contains('scene-card--static'));
  const items = scenes.slice(0, cards.length).map(s => ({source:String(s.source || 'tpdb').toLowerCase().replace(/^search_/, ''),id:String(s.id || s._id || ''),title:s.title || '',date:s.date || s.release_date || '',studio:s.studio || ''}));
  const stateKey = 'ts:profile-titles:' + location.pathname + location.search + ':' + (host.id || 'titles');
  let saved = {}; try { saved = JSON.parse(sessionStorage.getItem(stateKey) || '{}'); } catch (_) {}
  const bar = document.createElement('div'); bar.style.cssText = 'display:flex;gap:8px;align-items:center;padding:8px 0;flex-wrap:wrap';
  const select = document.createElement('select'); select.className = 'field-input'; select.style.width = 'auto'; select.style.padding = '6px 12px'; select.setAttribute('aria-label','Filter loaded profile titles');
  for (const text of ['All loaded titles','Owned','Wanted','Available']) { const option = document.createElement('option'); option.value=text; option.textContent=text==='All loaded titles'?'All':text; select.appendChild(option); }
  const status = document.createElement('span'); status.style.color='var(--dim)'; status.textContent='Checking library…';
  bar.append(select,status);grid.before(bar);select.disabled=true;
  try {
    const r=await fetch('/api/library/scenes-in',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({items})});
    if(!r.ok) throw new Error('Library check unavailable');
    const data=await r.json(); if(!host.contains(grid)) return;
    select.disabled=false;
    const apply=()=>{
      let count=0;
      cards.forEach((card,i)=>{
        const owned=!!data.matches?.[`${items[i].source}:${items[i].id}`];
        const wanted=card.querySelector('.scene-wanted-btn')?.classList.contains('is-wanted');
        const show=select.value==='All loaded titles'||(select.value==='Owned'&&owned)||(select.value==='Wanted'&&wanted&&!owned)||(select.value==='Available'&&!owned&&!wanted);
        card.style.display=show?'':'none';if(show)count++;
      });
      grid.querySelectorAll('.scene-card--static').forEach(card=>card.style.display=select.value==='All loaded titles'?'':'none');
      status.textContent=`${count} of ${cards.length} loaded titles`;
    };
    if (['All loaded titles','Owned','Wanted','Available'].includes(saved.filter)) select.value=saved.filter;
    const save=()=>{try{sessionStorage.setItem(stateKey,JSON.stringify({filter:select.value,scroll:grid.scrollTop}));}catch(_){}};
    select.onchange=()=>{apply();save();};apply();
    grid.scrollTop=Number(saved.scroll)||0;grid.addEventListener('scroll',save,{passive:true});
    grid.addEventListener('click',()=>setTimeout(apply,250));
  } catch(e) { status.textContent=e.message; }
};

// One optional, user-owned URL per library entry, independent of database IDs.
if (!customElements.get('ts-custom-link')) {
  customElements.define('ts-custom-link', class extends HTMLElement {
    connectedCallback() {
      this.rowId=Number(this.getAttribute('row-id'));
      if(!this.rowId)return;
      this.url='';this.render();
      this.onChange=event=>{if(event.detail.rowId===this.rowId){this.url=event.detail.url;this.render();}};
      window.addEventListener('ts-custom-link-changed',this.onChange);
      fetch('/api/favourites/custom-link?row_id='+this.rowId).then(async response=>{
        const data=await response.json();if(!response.ok)throw Error(data.detail||'Unable to load link');
        if(this.isConnected){this.url=data.url||'';this.render();}
      }).catch(error=>{this.error=error.message;this.render();});
    }
    disconnectedCallback(){window.removeEventListener('ts-custom-link-changed',this.onChange);}
    render(){
      this.replaceChildren();
      const wrapper=document.createElement('span');wrapper.className='custom-link-wrap';
      const link=document.createElement(this.url?'a':'button');
      link.className='pp-profile-pill '+(this.url?'is-linked':'is-missing');
      link.title=this.url?'Open custom link':'Add custom link';link.setAttribute('aria-label',link.title);
      link.innerHTML='<i class="fa-solid fa-link" aria-hidden="true"></i>';
      if(this.url){
        link.href=this.url;link.target='_blank';link.rel='noopener noreferrer';
        const favicon=document.createElement('img');
        favicon.className='custom-link-favicon';favicon.alt='';favicon.referrerPolicy='no-referrer';
        favicon.loading='lazy';favicon.hidden=true;
        favicon.onload=()=>{if(favicon.naturalWidth){link.querySelector('i')?.remove();favicon.hidden=false;}};
        favicon.onerror=()=>favicon.remove();
        favicon.src=new URL('/favicon.ico',this.url).href;
        link.appendChild(favicon);
      }
      else {link.type='button';link.onclick=event=>{event.stopPropagation();this.edit();};}
      wrapper.appendChild(link);
      if(this.url){const edit=document.createElement('button');edit.type='button';edit.className='custom-link-edit';edit.title='Edit custom link';edit.setAttribute('aria-label',edit.title);edit.innerHTML='<i class="fa-solid fa-pen" aria-hidden="true"></i>';edit.onclick=event=>{event.stopPropagation();this.edit();};wrapper.appendChild(edit);}
      this.appendChild(wrapper);
    }
    edit(){
      const dialog=document.createElement('dialog');dialog.className='custom-link-dialog';
      dialog.innerHTML='<form><header><strong>Custom link</strong><button type="button" data-close aria-label="Close">×</button></header><label>URL<input type="url" name="url" maxlength="2000" placeholder="https://…" aria-label="Custom URL"></label><p role="status"></p><footer><button type="button" data-clear title="Remove link" aria-label="Remove link"><i class="fa-solid fa-trash" aria-hidden="true"></i></button><button type="submit" title="Save link" aria-label="Save link"><i class="fa-solid fa-floppy-disk" aria-hidden="true"></i></button></footer></form>';
      dialog.querySelector('input').value=this.url;
      dialog.querySelector('[role=status]').textContent=this.error||'';
      dialog.querySelector('[data-close]').onclick=()=>dialog.close();
      dialog.querySelector('[data-clear]').onclick=()=>{dialog.querySelector('input').value='';dialog.querySelector('form').requestSubmit();};
      dialog.querySelector('form').onsubmit=async event=>{
        event.preventDefault();const url=dialog.querySelector('input').value.trim();
        const buttons=dialog.querySelectorAll('button');buttons.forEach(button=>button.disabled=true);
        try{
          const response=await fetch('/api/favourites/custom-link',{method:'PUT',headers:{'Content-Type':'application/json'},body:JSON.stringify({row_id:this.rowId,url})});
          const data=await response.json();if(!response.ok)throw Error(data.detail||'Unable to save link');
          window.dispatchEvent(new CustomEvent('ts-custom-link-changed',{detail:{rowId:this.rowId,url}}));dialog.close();
        }catch(error){dialog.querySelector('[role=status]').textContent=error.message;buttons.forEach(button=>button.disabled=false);}
      };
      dialog.addEventListener('close',()=>dialog.remove(),{once:true});document.body.appendChild(dialog);dialog.showModal();
    }
  });
}


// Local Stash IDs are resolved from linked database IDs, never from a name.
if (!customElements.get('ts-local-stash')) {
  customElements.define('ts-local-stash', class extends HTMLElement {
    async connectedCallback() {
      this.hidden = true;
      this.controller?.abort();
      const controller = this.controller = new AbortController();
      const timeout = setTimeout(() => controller.abort(), 60000);
      try {
        const rowId = this.getAttribute('row-id');
        const urls = rowId ? ['/api/stash/local-entity-from-favourite?row_id=' + encodeURIComponent(rowId)] :
          ['tpdb', 'stashdb', 'fansdb'].filter(source => this.getAttribute(source)).map(source =>
            '/api/stash/local-entity-url?' + new URLSearchParams({kind:this.getAttribute('kind'), source, external_id:this.getAttribute(source)}));
        for (const url of urls) {
          const response = await fetch(url, {signal:controller.signal});
          if (!response.ok) continue;
          const data = await response.json();
          if (!this.isConnected || controller.signal.aborted) return;
          if (!data.url) continue;
          const target = new URL(data.url);
          if (!['http:', 'https:'].includes(target.protocol)) return;
          const link = document.createElement('a');
          link.className = 'pp-profile-pill is-linked';
          link.href = target.href; link.target = '_blank'; link.rel = 'noopener noreferrer';
          link.title = 'Open in your Stash'; link.setAttribute('aria-label', link.title);
          const logo = document.createElement('img');
          logo.src = '/static/logos/stashapp.webp'; logo.alt = 'Your Stash'; logo.className = 'pp-src-logo';
          link.appendChild(logo); this.replaceChildren(link); this.hidden = false;
          return;
        }
      } catch (_) { /* Unconfigured or unavailable local Stash leaves no broken link. */ }
      finally { clearTimeout(timeout); }
    }
    disconnectedCallback() { this.controller?.abort(); }
  });
}

// Retry a failed TPDB CDN image through the bounded same-origin artwork cache.
// Capture precedes inline fallback handlers, so they run only if this retry fails.
document.addEventListener('error', event => {
  const img = event.target;
  if (!(img instanceof HTMLImageElement) || img.dataset.tpdbRetried) return;
  let url;
  try { url = new URL(img.currentSrc || img.src); } catch (_) { return; }
  if (url.protocol !== 'https:' || url.host !== 'cdn.theporndb.net' ||
      !/^\/(performer|scene|site)\//.test(url.pathname) || url.search || url.hash) return;
  event.stopImmediatePropagation();
  img.dataset.tpdbRetried = '1';
  img.removeAttribute('crossorigin');
  img.src = '/api/metadata/tpdb-image?url=' + encodeURIComponent(url.href);
}, true);

// One filing-mode control for library defaults and entity overrides.
(() => {
  if (typeof customElements === 'undefined' || customElements.get('ts-filing-mode')) return;
  const styles = document.createElement('style');
  styles.textContent = `ts-filing-mode{display:inline-flex;align-items:center;flex-shrink:0;gap:4px;vertical-align:middle}ts-filing-mode .filing-mode-group{display:inline-flex;gap:0;padding:3px;background:var(--sidebar-bg,#181a1b);border:1px solid #ffffff1f;border-radius:14px}ts-filing-mode button{width:var(--control-height,40px);min-width:var(--control-height,40px);height:var(--control-height,40px);padding:0;display:inline-flex;align-items:center;justify-content:center}ts-filing-mode .filing-mode-group button{height:calc(var(--control-height,40px) - 8px)!important;min-height:0!important;border:0!important;border-radius:10px!important;background:transparent!important;box-shadow:none!important;margin:0!important}ts-filing-mode .filing-mode-group button[aria-checked=true]{background:#008b8b33!important;color:var(--accent,#008b8b);box-shadow:inset 0 0 0 1px #008b8b88!important}ts-filing-mode .filing-mode-group button:focus-visible{outline:2px solid var(--accent,#008b8b);outline-offset:-2px}.filing-directory-row{display:flex;align-items:center;gap:12px}.filing-directory-row input{flex:1;min-width:0}.filing-mode-prompt{position:fixed;inset:0;margin:auto;max-width:440px;width:calc(100vw - 40px);height:fit-content;padding:24px;border:1px solid #454749;border-radius:16px;background:#181a1b;color:#eee}.filing-mode-prompt::backdrop{background:#0008}.filing-mode-prompt h3{margin:0 0 16px}.filing-mode-prompt p{line-height:1.5}.filing-mode-prompt footer{display:flex;flex-wrap:wrap;gap:8px;justify-content:flex-end}.filing-mode-prompt button{padding:10px 14px}`;
  document.head.append(styles);
  function chooseApply() {
    return new Promise(resolve => {
      const dialog = document.createElement('dialog');
      dialog.className = 'filing-mode-prompt';
      dialog.innerHTML = '<h3>Apply filing method</h3><p>Update all entries in this library, including overrides, or keep existing methods and apply this default to new entries only?</p><footer><button type="button" data-choice="cancel">Cancel</button><button type="button" data-choice="new">New entries only</button><button type="button" data-choice="all">All entries</button></footer>';
      const done = choice => { dialog.close(); dialog.remove(); resolve(choice); };
      dialog.addEventListener('cancel', e => { e.preventDefault(); done(null); });
      dialog.addEventListener('click', e => { const b = e.target.closest('[data-choice]'); if (b) done(b.dataset.choice === 'cancel' ? null : b.dataset.choice); });
      document.body.append(dialog); dialog.showModal();
    });
  }
  class FilingMode extends HTMLElement {
    connectedCallback() { this.load(); }
    async request(method='GET', body) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 15000);
      try {
        const scope = this.getAttribute('scope'), target = this.getAttribute('target');
        const response = await fetch('/api/filing-mode' + (method === 'GET' ? '?' + new URLSearchParams({scope,target}) : ''), {
          method, signal:controller.signal, headers:{'Content-Type':'application/json'},
          ...(body ? {body:JSON.stringify({scope,target,...body})} : {})
        });
        const data = await response.json();
        if (!response.ok) throw new Error(data.detail || 'Could not save filing method');
        return data;
      } finally { clearTimeout(timer); }
    }
    async load() {
      if (this.hasAttribute('local')) { this.value = {mode:this.getAttribute('mode') || 'auto',override:null}; this.render(); return; }
      this.innerHTML = '<span class="loader loader--message" role="status" aria-label="Loading filing method"></span>';
      try { this.value = await this.request(); if(this.isConnected) this.render(); }
      catch(e) { this.innerHTML = '<button type="button" title="Retry loading filing method" aria-label="Retry loading filing method"><i class="fa-solid fa-rotate" aria-hidden="true"></i></button>'; this.querySelector('button').onclick=()=>this.load(); }
    }
    render() {
      const library = this.getAttribute('scope') === 'library';
      const definitions = [['auto','brain','Auto: match databases, then use cleaned filename and file date'],['hash','code','Hash: match databases, then use pHash title and file date'],['matched','fingerprint','Matched: database matching']];
      const cycle = this.hasAttribute('cycle') && !library;
      if (cycle) {
        const index = definitions.findIndex(([mode]) => mode === this.value.mode);
        const [,icon,current] = definitions[index] || definitions[0];
        const [next,,label] = definitions[(index + 1) % definitions.length];
        const title = current + (this.value.override ? '' : ' (library default)') +
          '. Click for ' + label.split(':')[0] + '. Shift-click to use library default.';
        this.innerHTML = `<button type="button" data-mode="${next}" title="${title}" aria-label="${title}"><i class="fa-solid fa-${icon}" aria-hidden="true"></i></button>`;
      } else {
        this.innerHTML = '<span class="filing-mode-group" role="radiogroup" aria-label="Filing method">' + definitions.map(([mode,icon,title])=>`<button type="button" data-mode="${mode}" aria-label="${title}" title="${title}${!library && !this.value.override ? ' (library default)' : ''}" role="radio" aria-checked="${this.value.mode===mode}" tabindex="${this.value.mode===mode?0:-1}"><i class="fa-solid fa-${icon}" aria-hidden="true"></i></button>`).join('') + '</span>' + (!library && this.value.override ? '<button type="button" data-inherit title="Use library default" aria-label="Use library default"><i class="fa-solid fa-arrow-rotate-left" aria-hidden="true"></i></button>' : '');
        this.querySelector('.filing-mode-group').onkeydown = event => {
          const buttons = [...this.querySelectorAll('[data-mode]')];
          const index = buttons.indexOf(document.activeElement);
          if (index < 0 || !['ArrowLeft','ArrowRight','ArrowUp','ArrowDown','Home','End'].includes(event.key)) return;
          event.preventDefault();
          const next = event.key === 'Home' ? 0 : event.key === 'End' ? buttons.length-1 :
            (index + (['ArrowRight','ArrowDown'].includes(event.key) ? 1 : -1) + buttons.length) % buttons.length;
          buttons[next].focus();
          buttons[next].click();
        };
      }
      this.querySelectorAll('button').forEach(b=>b.onclick=async event=>{
        const mode = cycle && event.shiftKey ? null : b.dataset.mode || null;
        if (mode && mode === this.value.mode) return;
        if (this.hasAttribute('local')) {
          this.value = {mode,override:null}; this.render();
          this.querySelector(`[data-mode="${mode}"]`)?.focus();
          this.dispatchEvent(new CustomEvent('filing-mode-change',{detail:{mode},bubbles:true}));
          return;
        }
        const apply = library ? await chooseApply() : null;
        if(library && !apply) return;
        this.querySelectorAll('button').forEach(x=>x.disabled=true);
        try {
          this.value = await this.request('PUT',{mode,...(library?{apply}:{})});
          document.querySelectorAll('ts-filing-mode').forEach(el=>{if(el!==this)el.load();});
          window.toast?.('Filing method saved');
        } catch(e) { window.toast?.(e.message || 'Could not save filing method',{kind:'error'}); }
        if(this.isConnected) {
          this.render();
          if (cycle && document.activeElement === document.body) this.querySelector('button').focus({preventScroll:true});
        }
      });
    }
  }
  customElements.define('ts-filing-mode', FilingMode);
})();
