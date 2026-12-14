// Desktop reference: 2560 physical pixels at 110% display scaling.
(function () {
  const referenceWidth = 2560 / 1.1;
  function updateDesktopScale() {
    const root = document.documentElement;
    const desktop = window.matchMedia('(min-width: 901px)').matches;
    const scale = desktop ? window.innerWidth / referenceWidth : 1;
    root.style.zoom = desktop ? String(scale) : '';
    for (const unit of ['vh', 'dvh', 'svh', 'vw']) {
      if (desktop) root.style.setProperty('--ts-unit-' + unit, (1 / scale) + unit);
      else root.style.removeProperty('--ts-unit-' + unit);
    }
  }
  updateDesktopScale();
  window.addEventListener('resize', updateDesktopScale);
})();

(function () {
  var SPLASH_ID = "bootSplash";
  // Minimum on-screen time so the splash doesn't blink in/out when
  // health responds in tens of milliseconds. Bypassed entirely when
  // /api/health resolves within FAST_PATH_MS — in that case we dismiss
  // immediately because the user definitely doesn't need a splash to
  // mask a 30 ms wait.
  var MIN_VISIBLE_MS = 480;
  var FAST_PATH_MS = 100;
  var HEALTH_TIMEOUT_MS = 15000;
  var SESSION_KEY = "ts_boot_splash_shown";

  function ensureSplash() {
    if (document.getElementById(SPLASH_ID)) {
      return;
    }
    var el = document.createElement("div");
    el.id = SPLASH_ID;
    el.className = "boot-splash";
    el.setAttribute("aria-busy", "true");
    el.setAttribute("aria-live", "polite");
    el.setAttribute("aria-label", "Loading application");
    el.innerHTML =
      '<div class="boot-splash__inner">' +
      '<img class="boot-splash__logo" src="/static/img/logo.webp" alt="Top-Shelf" width="280" height="96">' +
      '<span class="loader" role="status" aria-label="Loading"></span>' +
      "</div>";
    document.body.insertBefore(el, document.body.firstChild);
  }

  function dismissSplash() {
    var el = document.getElementById(SPLASH_ID);
    if (!el) {
      return;
    }
    el.classList.add("boot-splash--hide");
    el.setAttribute("aria-busy", "false");
    setTimeout(function () {
      if (el.parentNode) {
        el.parentNode.removeChild(el);
      }
    }, 420);
  }

  function runBootSplash() {
    // Show the splash once per browser session. Every page navigation
    // after the first is instant — no overlay, no health gate, no fade.
    // sessionStorage clears on tab close so a fresh app open still gets
    // the splash. Health check is dropped entirely on subsequent navs:
    // if the server is down the next API call will surface the error
    // anyway; we don't need to block UI for a probe.
    try {
      if (sessionStorage.getItem(SESSION_KEY)) {
        return;
      }
      sessionStorage.setItem(SESSION_KEY, "1");
    } catch (_) {
      // sessionStorage disabled (private mode in some browsers): fall
      // through and show the splash every time rather than crashing.
    }
    ensureSplash();
    var t0 = Date.now();
    function finish() {
      var elapsed = Date.now() - t0;
      // Fast-path: health came back nearly instantly — the splash
      // would have been on-screen for less than a frame anyway, so
      // dismiss right now instead of holding for the cosmetic 480 ms.
      if (elapsed < FAST_PATH_MS) {
        dismissSplash();
        return;
      }
      var wait = Math.max(0, MIN_VISIBLE_MS - elapsed);
      setTimeout(dismissSplash, wait);
    }
    var req = fetch("/api/health", { method: "GET", cache: "no-store" });
    var timeout = new Promise(function (_, reject) {
      setTimeout(function () {
        reject(new Error("health timeout"));
      }, HEALTH_TIMEOUT_MS);
    });
    Promise.race([req, timeout]).then(finish, finish);
  }

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", runBootSplash);
  } else {
    runBootSplash();
  }
})();

// ---------------------------------------------------------------------------
// Session activity heartbeat
// ---------------------------------------------------------------------------
// The server-side session expires after N minutes of inactivity. "Activity"
// is real human input on the page (mouse / keyboard / touch), NOT background
// polling — otherwise a tab left open with queue/downloads pollers would
// keep an abandoned session alive indefinitely.
//
// Throttled to one POST per HEARTBEAT_THROTTLE_MS regardless of how many
// events fire. /login and /loading skip the heartbeat (no session yet).
// Open-access mode (no password set) still posts but the endpoint no-ops.
(function () {
  var path = window.location.pathname || "";
  if (path === "/login" || path === "/loading") return;

  var HEARTBEAT_THROTTLE_MS = 15 * 1000;
  var checkingSession = false;
  var expiryTimer = null;
  var knownExpiry = 0;
  function promptForPassword() {
    document.documentElement.style.visibility = 'hidden';
    window.location.replace('/login?next=' + encodeURIComponent(window.location.pathname + window.location.search));
  }
  function armExpiry(seconds) {
    clearTimeout(expiryTimer);
    knownExpiry = seconds > 0 ? Date.now() + seconds * 1000 : 0;
    if (knownExpiry) expiryTimer = setTimeout(checkSession, Math.min(seconds * 1000 + 100, 2147483647));
  }
  function checkSession() {
    if (checkingSession || document.visibilityState === 'hidden') return;
    checkingSession = true;
    fetch('/api/auth/status', {credentials: 'same-origin', cache: 'no-store', signal: AbortSignal.timeout(10000)})
      .then(async function (response) {
        if (response.status === 401) { promptForPassword(); return; }
        if (!response.ok) throw new Error('Session check failed');
        var state = await response.json();
        if (state.password_set && (!state.authenticated || state.remaining_seconds <= 0)) {
          promptForPassword(); return;
        }
        armExpiry(state.password_set ? state.remaining_seconds : 0);
      }).catch(function () {
        if (knownExpiry && Date.now() >= knownExpiry) promptForPassword();
      }).finally(function () { checkingSession = false; });
  }
  var sessionCheckTimer = setInterval(checkSession, 30000);
  window.addEventListener('pagehide', function () { clearInterval(sessionCheckTimer); clearTimeout(expiryTimer); });
  window.addEventListener('pageshow', function (event) {
    if (event.persisted) { clearInterval(sessionCheckTimer); sessionCheckTimer = setInterval(checkSession, 30000); }
    checkSession();
  });
  document.addEventListener('visibilitychange', checkSession);
  var lastSent = 0;
  var pending = false;

  function sendHeartbeat() {
    if (pending) return;
    var now = Date.now();
    if (now - lastSent < HEARTBEAT_THROTTLE_MS) return;
    pending = true;
    lastSent = now;
    fetch("/api/auth/heartbeat", {
      method: "POST",
      credentials: "same-origin",
      cache: "no-store",
      signal: AbortSignal.timeout(10000),
    }).then(async function (r) {
      // 401 = session already expired server-side. Bounce to /login so
      // the user isn't stuck on a stale page that fails every request.
      if (r && r.status === 401 && window.location.pathname !== "/login") {
        promptForPassword();
      } else if (r && r.ok) {
        var state = await r.json();
        armExpiry(state.remaining_seconds);
      }
    }).catch(function () {
      // Network blip — let the next event retry.
    }).finally(function () {
      pending = false;
    });
  }

  function onActivity() { sendHeartbeat(); }

  ["pointerdown", "pointermove", "keydown", "touchstart", "wheel"].forEach(function (evt) {
    document.addEventListener(evt, onActivity, { passive: true, capture: true });
  });

  // Page navigation counts as activity — fire once after load so a
  // session that's been idle but the user just opened a new tab gets
  // slid forward immediately rather than waiting for the first input.
  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", sendHeartbeat);
  } else {
    sendHeartbeat();
  }
})();

(function () {
  function normalizePath(path) {
    if (!path || path === "/") return "/";
    if (path === "/tv") return "/unmatched";
    if (path === "/queue") return "/unmatched";
    if (path === "/index") return "/releases";
    if (path === "/scenes") return "/discover";
    if (path === "/metadata") return "/discover";
    return path;
  }

  function getNavTarget(path) {
    const p = normalizePath(path);
    if (p === "/") return "/";
    if (p === "/discover") return "/discover";
    if (p === "/stars") return "/stars";
    if (p === "/movies") return "/movies";
    if (p === "/jav") return "/jav";
    if (p === "/studios") return "/studios";
    if (p === "/vices") return "/vices";
    if (p === "/library") return "/stars";
    if (p === "/unmatched") return "/unmatched";
    if (p === "/releases") return "/releases";
    if (p === "/downloads") return "/downloads";
    if (p === "/favourites") return "/favourites";
    if (p === "/library") return "/library";
    if (p === "/news") return "/news";
    if (p === "/insights") return "/insights";
    if (p === "/health") return "/health";
    if (p === "/history") return "/health";
    if (p === "/log") return "/log";
    if (p === "/settings") return "/settings";
    return "";
  }

  function markActiveNav() {
    const target = getNavTarget(window.location.pathname);
    const navLinks = document.querySelectorAll(".nav-links a[href]:not(.ts-dl-stats), .header-right a[href]:not(.ts-dl-stats)");
    navLinks.forEach(function (link) {
      const href = link.getAttribute("href");
      const btn = link.querySelector(".btn-secondary");
      if (!btn) return;
      btn.classList.toggle("active-nav", !!target && href === target);
    });
  }

  const NAV_COMPACT_MQ = "(max-width: 900px)";
  const NAV_SHORT_LABELS = {
    "Queue": "Unmatched",
    "Unmatched": "Unmatched",
  };

  function navShortLabel(title) {
    const t = String(title || "").trim();
    return NAV_SHORT_LABELS[t] || t;
  }

  function ensureNavButtonLabel(btn) {
    if (!btn || btn.querySelector(".ts-nav-label")) return;
    const title = (btn.getAttribute("title") || "").trim();
    if (!title) return;
    const span = document.createElement("span");
    span.className = "ts-nav-label";
    span.textContent = navShortLabel(title);
    btn.classList.add("ts-nav-btn--labeled");
    btn.appendChild(span);
  }

  function wireHeaderNavLabels() {
    const nav = getHeaderNav();
    if (!nav) return;
    nav.querySelectorAll(
      ".ts-header-nav-seg a[href] .btn-secondary, .ts-header-nav-dropdown-grid a[href] .btn-secondary",
    ).forEach(ensureNavButtonLabel);
  }

  function closeHeaderNavMenu(nav) {
    if (!nav) return;
    const menu = nav.querySelector(".ts-header-nav-menu");
    const toggle = nav.querySelector(".ts-header-nav-toggle");
    if (menu) menu.classList.remove("is-open");
    if (toggle) toggle.setAttribute("aria-expanded", "false");
  }

  function ensureHeaderNavMenu(nav) {
    if (!nav) return;
    let toggle = nav.querySelector(".ts-header-nav-toggle");
    if (!toggle) {
      toggle = document.createElement("button");
      toggle.type = "button";
      toggle.className = "btn-secondary ts-header-nav-toggle";
      toggle.setAttribute("aria-label", "Site navigation");
      toggle.setAttribute("aria-expanded", "false");
      toggle.setAttribute("aria-controls", "tsHeaderNavMenu");
      toggle.innerHTML = '<i class="fa-solid fa-bars" aria-hidden="true"></i>';
      nav.insertBefore(toggle, nav.firstChild);
    }
    let menu = nav.querySelector(".ts-header-nav-menu");
    if (!menu) {
      menu = document.createElement("div");
      menu.id = "tsHeaderNavMenu";
      menu.className = "ts-header-nav-menu";
      menu.setAttribute("role", "navigation");
      menu.setAttribute("aria-label", "Site navigation");
      const grid = document.createElement("div");
      grid.className = "ts-header-nav-dropdown-grid";
      menu.appendChild(grid);
      nav.appendChild(menu);
    }
    if (!nav.dataset.tsNavMenuBound) {
      nav.dataset.tsNavMenuBound = "1";
      toggle.addEventListener("click", function (ev) {
        ev.stopPropagation();
        const open = menu.classList.toggle("is-open");
        toggle.setAttribute("aria-expanded", open ? "true" : "false");
      });
      menu.addEventListener("click", function (ev) {
        if (ev.target.closest("a[href]")) closeHeaderNavMenu(nav);
      });
    }
  }

  function moveNavIntoMenu(nav) {
    const seg = nav.querySelector(".ts-header-nav-seg");
    const grid = nav.querySelector(".ts-header-nav-dropdown-grid");
    if (!seg || !grid) return;
    while (seg.firstChild) {
      grid.appendChild(seg.firstChild);
    }
    wireHeaderNavLabels();
  }

  /** Restore segmented strip from the compact overflow menu. */
  function unwrapHeaderNavMenu() {
    const nav = getHeaderNav();
    if (!nav) return;
    const menu = nav.querySelector(".ts-header-nav-menu");
    if (!menu) return;
    const grid = menu.querySelector(".ts-header-nav-dropdown-grid");
    const seg = nav.querySelector(".ts-header-nav-seg");
    const parent = seg || nav;
    if (grid) {
      while (grid.firstChild) {
        parent.appendChild(grid.firstChild);
      }
    }
    closeHeaderNavMenu(nav);
  }

  let _navLayoutMq = null;
  function syncHeaderNavLayout() {
    const nav = getHeaderNav();
    if (!nav) return;
    const compact = window.matchMedia(NAV_COMPACT_MQ).matches;
    if (compact) {
      ensureHeaderNavMenu(nav);
      const seg = nav.querySelector(".ts-header-nav-seg");
      if (seg && seg.querySelector("a[href], button.btn-secondary")) {
        moveNavIntoMenu(nav);
      }
    } else {
      unwrapHeaderNavMenu();
      wireHeaderNavLabels();
    }
    markActiveNav();
  }

  function bindHeaderNavLayoutListener() {
    if (_navLayoutMq) return;
    _navLayoutMq = window.matchMedia(NAV_COMPACT_MQ);
    _navLayoutMq.addEventListener("change", syncHeaderNavLayout);
    document.addEventListener("click", function (ev) {
      const nav = getHeaderNav();
      if (!nav || !nav.querySelector(".ts-header-nav-menu.is-open")) return;
      if (ev.target.closest(".ts-header-nav-toggle") || ev.target.closest(".ts-header-nav-menu")) return;
      closeHeaderNavMenu(nav);
    });
    document.addEventListener("keydown", function (ev) {
      if (ev.key !== "Escape") return;
      closeHeaderNavMenu(getHeaderNav());
    });
  }

  /** Right header: all nav icons in one gapless segmented strip. */
  function wireHeaderNavSeg() {
    const nav = getHeaderNav();
    if (!nav) return;
    let seg = nav.querySelector(".ts-header-nav-seg");
    if (!seg) {
      const kids = [];
      while (nav.firstChild) {
        kids.push(nav.firstChild);
        nav.removeChild(nav.firstChild);
      }
      if (!kids.length) return;
      seg = document.createElement("div");
      seg.className = "ts-seg ts-header-nav-seg";
      seg.setAttribute("role", "navigation");
      seg.setAttribute("aria-label", "Site navigation");
      kids.forEach(function (el) {
        seg.appendChild(el);
      });
      nav.appendChild(seg);
    }
    flattenDlNavCluster(seg);
    const logout = seg.querySelector('button.btn-secondary[title="Logout"]');
    if (logout) logout.style.marginLeft = "";
  }

  function flattenDlNavCluster(container) {
    if (!container) return;
    const cluster = container.querySelector(".ts-dl-nav-cluster");
    if (!cluster) return;
    while (cluster.firstChild) {
      container.insertBefore(cluster.firstChild, cluster);
    }
    cluster.remove();
  }

  function addPageClass() {
    const p = normalizePath(window.location.pathname).replace("/", "") || "queue";
    document.body.classList.add("page-" + p);
  }

  function getHeaderNav() {
    return document.querySelector(".nav-links") || document.querySelector(".header-right");
  }

  function dlDownloadsNavLink(nav) {
    const btn = nav.querySelector('a[href="/downloads"] button.btn-secondary');
    if (btn) return btn.closest("a");
    return nav.querySelector('a[href="/downloads"]:not(.ts-dl-stats)');
  }

  /* icon is a ts-nav-icon modifier (e.g. "queue", "index"); swap the
   * SVG by replacing /static/icons/<name>.svg, no code change. */
  function dlNavBtn(href, title, icon, attr) {
    const a = document.createElement("a");
    a.href = href;
    a.style.textDecoration = "none";
    a.setAttribute(attr, "1");
    const lab = navShortLabel(title);
    a.innerHTML =
      '<button type="button" class="btn-secondary ts-nav-btn--labeled" title="' + title + '" aria-label="' + title + '">' +
      '<i class="ts-nav-icon ts-nav-icon--' + icon + '"></i>' +
      '<span class="ts-nav-label">' + lab + "</span></button>";
    return a;
  }

  function headerNavSeg(nav) {
    return (nav && nav.querySelector(".ts-header-nav-seg")) || nav;
  }

  function ensureDlNavButtons(nav) {
    if (!nav) return;
    const parent = headerNavSeg(nav);
    if (!nav.querySelector("[data-ts-nav-queue]")) {
      parent.appendChild(dlNavBtn("/unmatched", "Unmatched", "queue", "data-ts-nav-queue"));
    }
    if (!nav.querySelector("[data-ts-nav-index]")) {
      parent.appendChild(dlNavBtn("/releases", "New Releases", "index", "data-ts-nav-index"));
    }
  }

  /* Some pages render the library / index nav buttons with the wrong
   * icon class (legacy templates, server-side renderers). Re-stamp
   * them with the ts-nav-icon variants so the custom SVGs land
   * regardless of what the markup shipped. */
  function patchHeaderNavIcons() {
    const nav = getHeaderNav();
    if (!nav) return;
    const library = nav.querySelector('a[href="/library"] .btn-secondary i');
    if (library) library.className = "ts-nav-icon ts-nav-icon--library";
    const index = nav.querySelector("[data-ts-nav-index] .btn-secondary i")
      || nav.querySelector('a[href="/releases"] .btn-secondary i')
      || nav.querySelector('a[href="/index"] .btn-secondary i');
    if (index) index.className = "ts-nav-icon ts-nav-icon--index";
  }

  function patchHeaderNavTitles() {
    const nav = getHeaderNav();
    if (!nav) return;
    // /downloads button keeps its HTML title ("Downloads"). The
    // /releases button gets normalised to "New Releases" so tooltip
    // and visible label read the same across pages.
    const index = nav.querySelector("[data-ts-nav-index] .btn-secondary")
      || nav.querySelector('a[href="/releases"] .btn-secondary')
      || nav.querySelector('a[href="/index"] .btn-secondary');
    if (index) index.setAttribute("title", "New Releases");
  }

  /** Icon-only nav buttons ship title="…" but historically no aria-label,
   * so screen readers get nothing (title is a hover advisory, not an
   * accessible name). Copy title → aria-label on every button that
   * doesn't already carry one; runs once per init and covers the
   * duplicated header nav markup across every page. */
  function patchHeaderNavAria() {
    const nav = getHeaderNav();
    if (!nav) return;
    nav.querySelectorAll("button[title]:not([aria-label])").forEach(function (btn) {
      const t = (btn.getAttribute("title") || "").trim();
      if (t) btn.setAttribute("aria-label", t);
    });
  }

  function headerNavLogoutBtn(parent) {
    if (!parent) return null;
    return parent.querySelector('button.btn-secondary[title="Logout"]');
  }

  /** Keep queue → downloads → index first; LCD pill just before logout.
   * HOME is not part of the sidebar — the TOP-SHELF logo up top is
   * the Home affordance instead. */
  function ensureHeaderNavOrder(nav) {
    if (!nav) return;
    ensureDlNavButtons(nav);
    const parent = headerNavSeg(nav);
    flattenDlNavCluster(parent);
    flattenDlNavCluster(nav);
    const queue = nav.querySelector("[data-ts-nav-queue]");
    const dl = dlDownloadsNavLink(nav);
    const index = nav.querySelector("[data-ts-nav-index]");
    [index, dl, queue].forEach(function (el) {
      if (el) parent.insertBefore(el, parent.firstChild);
    });
    const pill = nav.querySelector(".ts-dl-stats");
    if (pill) relocateDlStatsPill(pill);
  }

  function injectDlNav() {
    ensureHeaderNavOrder(getHeaderNav());
  }

  /** Download-stats LCD placement.
   *
   * Preferred home: the sidebar footer `.ts-sidebar__dlstats-slot`,
   * directly under the LOGOUT menu item (Radarr-style redesign moved
   * everything into the sidebar). Falls back to the legacy header
   * nav strip when a page still ships the old top-bar chrome. */
  function relocateDlStatsPill(pill) {
    if (!pill) return;
    const sideSlot = document.querySelector(".ts-sidebar__dlstats-slot");
    if (sideSlot) {
      if (pill.parentNode !== sideSlot) sideSlot.appendChild(pill);
      pill.classList.add("ts-dl-stats--sidebar");
      return;
    }
    const nav = getHeaderNav();
    if (!nav) return;
    const parent = nav.querySelector(".ts-header-nav-seg") || nav;
    const logout = headerNavLogoutBtn(parent);
    pill.classList.remove("ts-dl-stats--sidebar");
    if (logout) {
      if (pill.parentNode !== parent || pill.nextElementSibling !== logout) {
        parent.insertBefore(pill, logout);
      }
      return;
    }
    if (pill.parentNode !== nav) nav.appendChild(pill);
  }

  /** Logo stays in `.ts-header-left`; only the activity banner is centred. */
  function restoreLogoToLeft() {
    const left = document.querySelector(".ts-header-left");
    if (!left) return null;
    let logo = left.querySelector(".logo");
    if (!logo) {
      logo = document.querySelector(".ts-header-center-logo");
    }
    if (!logo) return null;
    logo.classList.remove("ts-header-center-logo");
    logo.style.transform = "";
    if (logo.parentNode !== left) {
      left.insertBefore(logo, left.firstChild);
    }
    const ver = document.getElementById("appVersion");
    if (ver) {
      ver.classList.remove("ts-header-center-version");
      ver.style.left = "";
      ver.style.top = "";
      ver.style.transform = "";
      if (ver.parentNode !== left) left.appendChild(ver);
    }
    const brandRow = document.querySelector(".ts-header-brand-row");
    if (brandRow && !brandRow.children.length) brandRow.remove();
    return logo;
  }

  function ensureHeaderCenter() {
    const banner = document.getElementById("tsActivityBanner");
    if (!banner || !banner.parentNode) return;
    restoreLogoToLeft();
    if (banner.parentNode.classList.contains("ts-header-center")) return;
    const center = document.createElement("div");
    center.className = "ts-header-center";
    banner.parentNode.insertBefore(center, banner);
    center.appendChild(banner);
  }

  function syncCenterLogoVisibility() {
    const banner = document.getElementById("tsActivityBanner");
    if (!banner) return;
    const hasContent = banner.children.length > 0
      || (banner.textContent && banner.textContent.trim().length > 0);
    document.body.classList.toggle("ts-header-has-activity", hasContent);
  }

  function watchBannerForLogoVisibility() {
    const banner = document.getElementById("tsActivityBanner");
    if (!banner || banner.__tsLogoObserver) return;
    const obs = new MutationObserver(syncCenterLogoVisibility);
    obs.observe(banner, { childList: true, subtree: true, characterData: true });
    banner.__tsLogoObserver = obs;
  }

  window.ensureHeaderNavOrder = ensureHeaderNavOrder;
  window.relocateDlStatsPill = relocateDlStatsPill;
  window.syncCenterLogoVisibility = syncCenterLogoVisibility;
  window.ensureCenteredLogo = ensureHeaderCenter;
  window.ensureHeaderCenter = ensureHeaderCenter;
  window.restoreLogoToLeft = restoreLogoToLeft;

  window.__tsInitHeaderNav = function () {
    addPageClass();
    patchHeaderNavTitles();
    patchHeaderNavIcons();
    patchHeaderNavAria();
    wireHeaderNavSeg();
    injectDlNav();
    patchHeaderNavAria();
    bindHeaderNavLayoutListener();
    syncHeaderNavLayout();
    ensureHeaderCenter();
    watchBannerForLogoVisibility();
    syncCenterLogoVisibility();
    // Sidebar must exist before we inject the DL-stats pill —
    // relocateDlStatsPill prefers .ts-sidebar__dlstats-slot when
    // present, but on sidebar-only pages that slot only exists
    // after buildSidebarFromHeaderNav has run.
    buildSidebarFromHeaderNav();
    if (typeof window.__tsInjectDlStats === "function") {
      window.__tsInjectDlStats();
    }
  };

  // ──────────────────────────────────────────────────────────────────
  // Radarr-style fixed left sidebar
  //
  // Reads the header nav that ``__tsInitHeaderNav`` already assembled
  // and mirrors each entry as a labeled row in a fixed left sidebar.
  // Page templates are untouched — the header keeps its nav in the DOM
  // (hidden via CSS) so per-page code that queries ``.nav-links`` /
  // ``markActiveNav`` still works.
  //
  // Layout breakpoints are driven entirely by the CSS media queries:
  //   ≥1101px : full sidebar with labels
  //   901–1100px : icon-only rail
  //   ≤900px : off-canvas drawer with hamburger toggle
  // ──────────────────────────────────────────────────────────────────

  // Return the icon element's own class list so the sidebar renders
  // the same custom `ts-nav-icon--*` SVG mask (or FA glyph, if the
  // source used one) that the header nav rendered. No mapping —
  // whatever the page-authored icon was, the sidebar mirrors it.
  function tsSidebarIconClass(iEl) {
    if (!iEl) return "ts-nav-icon";
    return iEl.className || "ts-nav-icon";
  }

  function collectSidebarEntries() {
    const nav = getHeaderNav();
    if (!nav) return [];
    // The header nav can be in one of two shapes at this point:
    //   • segmented strip (`.ts-header-nav-seg > a[href] > button` …)
    //   • compact overflow grid (`.ts-header-nav-dropdown-grid a[href]`)
    // Grab every `<a href>` under either — dedupe by href so the sidebar
    // never doubles up when both shapes coexist mid-transition.
    const links = Array.from(nav.querySelectorAll("a[href]"));
    const seen = new Set();
    const entries = [];
    links.forEach(function (a) {
      const href = a.getAttribute("href");
      if (!href || seen.has(href)) return;
      seen.add(href);
      const btn = a.querySelector("button, .btn-secondary");
      const title = (btn && btn.getAttribute("title")) || a.getAttribute("title") || href;
      const iEl = a.querySelector("i, .ts-nav-icon");
      entries.push({
        href: href,
        label: navShortLabel(title),
        title: title,
        iconClass: tsSidebarIconClass(iEl),
      });
    });
    if (!entries.some(e => e.href === "/insights")) {
      const index = entries.findIndex(e => e.href === "/health" || e.href === "/settings");
      entries.splice(index < 0 ? entries.length : index, 0, {
        href: "/insights", label: "Insights", title: "Insights", iconClass: "fa-solid fa-chart-simple"
      });
    }
    // Also mirror the standalone Logout button that lives inline in the
    // header (no anchor wrapper). Use its own icon class (usually
    // `ts-nav-icon ts-nav-icon--logout`) so the sidebar renders the
    // same custom SVG the header did.
    const logoutBtn = nav.querySelector('button.btn-secondary[title="Logout"]');
    if (logoutBtn && !entries.some(function (e) { return e.title === "Logout"; })) {
      const logoutIcon = logoutBtn.querySelector("i, .ts-nav-icon");
      entries.push({
        href: "#logout",
        label: "Logout",
        title: "Logout",
        iconClass: tsSidebarIconClass(logoutIcon),
        onClick: function () {
          fetch("/api/auth/logout", { method: "POST" }).then(function () {
            window.location.href = "/login";
          });
        },
      });
    }
    return entries;
  }

  function sidebarActiveHref(entries) {
    const target = getNavTarget(window.location.pathname);
    if (!target) return "";
    for (var i = 0; i < entries.length; i++) {
      if (entries[i].href === target) return target;
    }
    return "";
  }

  function ensureSidebarShell() {
    let sidebar = document.getElementById("tsSidebar");
    if (sidebar) return sidebar;
    sidebar = document.createElement("aside");
    sidebar.id = "tsSidebar";
    sidebar.className = "ts-sidebar";
    sidebar.setAttribute("role", "navigation");
    sidebar.setAttribute("aria-label", "Site navigation");
    document.body.insertBefore(sidebar, document.body.firstChild);

    const backdrop = document.createElement("div");
    backdrop.id = "tsSidebarBackdrop";
    backdrop.className = "ts-sidebar-backdrop";
    backdrop.addEventListener("click", closeSidebarDrawer);
    document.body.insertBefore(backdrop, sidebar.nextSibling);

    // Hamburger visible only via CSS on narrow screens — placing it in
    // the DOM unconditionally lets the CSS media query take over.
    let toggle = document.getElementById("tsSidebarToggle");
    if (!toggle) {
      toggle = document.createElement("button");
      toggle.type = "button";
      toggle.id = "tsSidebarToggle";
      toggle.className = "ts-sidebar-toggle";
      toggle.setAttribute("aria-label", "Toggle navigation");
      toggle.setAttribute("aria-controls", "tsSidebar");
      toggle.innerHTML = '<svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="M3 6h18M3 12h18M3 18h18"/></svg>';
      toggle.addEventListener("click", function (ev) {
        ev.stopPropagation();
        const open = sidebar.classList.toggle("is-open");
        backdrop.classList.toggle("is-open", open);
        toggle.setAttribute("aria-expanded", open ? "true" : "false");
      });
      document.body.appendChild(toggle);
    }

    document.addEventListener("keydown", function (ev) {
      if (ev.key === "Escape") closeSidebarDrawer();
    });

    return sidebar;
  }

  function closeSidebarDrawer() {
    const sidebar = document.getElementById("tsSidebar");
    const backdrop = document.getElementById("tsSidebarBackdrop");
    const toggle = document.getElementById("tsSidebarToggle");
    if (sidebar) sidebar.classList.remove("is-open");
    if (backdrop) backdrop.classList.remove("is-open");
    if (toggle) toggle.setAttribute("aria-expanded", "false");
  }

  function renderSidebar(sidebar, entries) {
    const activeHref = sidebarActiveHref(entries);
    const version = (document.getElementById("appVersion") || {}).textContent || "";
    // Group the browse-content section (Movies → Vices) between two
    // dividers so it visually separates from the Downloads / Discover
    // cluster above and News/Health/Logout below. Discover (/scenes)
    // sits under New Releases but above the top divider.
    const DIVIDER_BEFORE = new Set(["/movies"]);
    const DIVIDER_AFTER = new Set(["/vices"]);
    const divider = '<div class="ts-sidebar__divider" aria-hidden="true"></div>';
    const items = entries.map(function (e) {
      const isActive = e.href === activeHref;
      const cls = "ts-sidebar__item" + (isActive ? " is-active" : "");
      const tag = e.onClick ? "button" : "a";
      const hrefAttr = e.onClick ? "" : ' href="' + e.href + '"';
      const typeAttr = e.onClick ? ' type="button"' : "";
      const dataOnClick = e.onClick ? ' data-ts-sidebar-logout="1"' : "";
      const before = DIVIDER_BEFORE.has(e.href) ? divider : "";
      const after = DIVIDER_AFTER.has(e.href) ? divider : "";
      return (
        before +
        "<" + tag + hrefAttr + typeAttr + dataOnClick +
        ' class="' + cls + '" title="' + e.title.replace(/"/g, "&quot;") + '"' +
        ' aria-current="' + (isActive ? "page" : "false") + '">' +
        '<i class="' + e.iconClass + '" aria-hidden="true"></i>' +
        '<span class="ts-sidebar__label">' + e.label + '</span>' +
        "</" + tag + ">" +
        after
      );
    }).join("");
    sidebar.innerHTML =
      '<button type="button" id="tsSidebarClose" aria-label="Close navigation"><i class="fa-solid fa-xmark" aria-hidden="true"></i><span>Close</span></button>' +
      '<a href="/" class="ts-sidebar__brand" title="Home">' +
      '<img src="/static/img/logo.webp" alt="Top-Shelf"' +
      ' onerror="this.outerHTML=\'<span class=&quot;ts-sidebar__brand-text&quot;>TOP-SHELF</span>\'">' +
      '</a>' +
      '<nav class="ts-sidebar__nav">' + items + '</nav>' +
      '<div class="ts-sidebar__footer">' +
      // Activity banner + notification icons live here (relocated from
      // the deleted top header). Populated by activity-banner.js — this
      // is just the mount point; CSS stacks its progress circles /
      // notification dots bottom-up via column-reverse.
      '<div class="ts-sidebar__activity-slot"></div>' +
      // Download stats counter — sits above the version pill.
      // Populated by the __tsInjectDlStats loop which re-parents the
      // shared `.ts-dl-stats` pill into this slot on every page. CSS
      // shapes the pill into a horizontal 3-tile strip.
      '<div id="tsDatabaseStatus" class="ts-db-status" aria-label="Database status" hidden></div>' +
      '<div class="ts-sidebar__dlstats-slot"></div>' +
      // Version pill — pinned to the very bottom of the sidebar,
      // rendered as its own edge-to-edge section at ~half the
      // counter strip's height. Emitted unconditionally (may be
      // empty at render time) so the MutationObserver below has a
      // mount point to mirror `#appVersion` updates into.
      '<a class="ts-sidebar__version" href="https://github.com/the-filthy-count/Top-Shelf" target="_blank" rel="noopener noreferrer" title="Open Top-Shelf on GitHub" aria-label="Open Top-Shelf on GitHub">' + version.replace(/[<>&"]/g, "") + '</a>' +
      '</div>';

    // Mirror `#appVersion` (populated asynchronously by each page's
    // /api/status poller) into the sidebar version pill. At sidebar
    // render time #appVersion is typically empty — observe it for
    // future writes and copy them across.
    sidebar.querySelector("#tsSidebarClose").addEventListener("click", closeSidebarDrawer);
    const verSlot = sidebar.querySelector(".ts-sidebar__version");
    const verSource = document.getElementById("appVersion");
    if (verSlot && verSource) {
      const syncVer = function () {
        const t = (verSource.textContent || "").replace(/[<>&"]/g, "");
        if (verSlot.textContent !== t) verSlot.textContent = t;
      };
      syncVer();
      try {
        const obs = new MutationObserver(syncVer);
        obs.observe(verSource, { childList: true, characterData: true, subtree: true });
      } catch (_) { /* MutationObserver unavailable — one-shot copy is fine */ }
    }

    // Move the pre-existing #tsActivityBanner into the sidebar footer.
    // The banner element already lives in each page's HTML (populated
    // by activity-banner.js's tick loop). We just re-parent it into
    // the sidebar so its output renders inside the new chrome.
    const banner = document.getElementById("tsActivityBanner");
    const slot = sidebar.querySelector(".ts-sidebar__activity-slot");
    if (banner && slot && banner.parentNode !== slot) {
      slot.appendChild(banner);
    }

    // Wire the synthetic logout entry.
    sidebar.querySelectorAll("[data-ts-sidebar-logout]").forEach(function (btn) {
      const entry = entries.find(function (e) { return e.onClick && e.title === (btn.getAttribute("title") || ""); });
      if (entry && entry.onClick) {
        btn.addEventListener("click", function (ev) {
          ev.preventDefault();
          entry.onClick();
        });
      }
    });

    // Clicking a nav item on mobile: close the drawer so the user lands
    // on the new page without an overlay ghost still open.
    sidebar.querySelectorAll("a.ts-sidebar__item").forEach(function (a) {
      a.addEventListener("click", closeSidebarDrawer);
    });
  }

  function buildSidebarFromHeaderNav() {
    const entries = collectSidebarEntries();
    if (!entries.length) return;
    const sidebar = ensureSidebarShell();
    renderSidebar(sidebar, entries);
    document.body.classList.add("ts-has-sidebar");
    // The status bar's own IIFE may have run before the sidebar existed
    // and parked itself under the (now-hidden) header. Re-nudge its
    // mount so it lands on the sidebar's right edge.
    try {
      const existing = document.getElementById("tsStatusBar");
      if (existing && typeof window.__tsSetStatusBar === "function") {
        // The mount function is module-scoped; re-invoke via the
        // exposed setter which internally calls ensureStatusBar
        // → _mountStatusBarUnderHeader, now finding the sidebar.
        const state = existing.getAttribute("data-state") || "idle";
        window.__tsSetStatusBar(state);
      }
    } catch (_) {}
    // Re-render when the download-stats or other injections mutate the
    // header nav after initial paint (rare, but the LCD stats pill is a
    // late arrival on some pages).
    if (!buildSidebarFromHeaderNav._observed) {
      buildSidebarFromHeaderNav._observed = true;
      const nav = getHeaderNav();
      if (nav) {
        const obs = new MutationObserver(function () {
          const fresh = collectSidebarEntries();
          if (!fresh.length) return;
          const cur = sidebar.querySelectorAll(".ts-sidebar__item").length;
          if (cur !== fresh.length) renderSidebar(sidebar, fresh);
        });
        obs.observe(nav, { childList: true, subtree: true });
      }
      // Path-based active state refresh — the sidebar lives across
      // SPA-style navigations on some pages that use history.pushState.
      window.addEventListener("popstate", function () {
        const fresh = collectSidebarEntries();
        if (fresh.length) renderSidebar(sidebar, fresh);
      });
    }
  }

  window.__tsBuildSidebar = buildSidebarFromHeaderNav;

})();

window.addEventListener("unhandledrejection", function (event) {
  const msg = event.reason?.message || String(event.reason) || "Unknown error";
  // Only surface errors that look like network/API failures, not expected rejections
  if (msg.includes("fetch") || msg.includes("NetworkError") || /^[45]\d\d/.test(msg)) {
    console.error("Unhandled API error:", msg);
    // Show a subtle toast if the function exists on the page
    if (typeof window.toast === "function") window.toast("Request failed: " + msg, { kind: "error" });
  }
});

// ── Body scroll-lock while any modal is open ────────────────────
// Stops scroll-wheel events from bleeding through to the page
// behind an open overlay (e.g., scrolling inside the Scene Search
// popup used to scroll the queue underneath, which pulled the user
// out of context). A MutationObserver watches every known modal /
// overlay container's `style` and `class` attributes; whenever the
// visible count crosses zero, body's `overflow` is toggled.
(function () {
  const SELECTORS = [
    '.modal-overlay',
    '.queue-modal-overlay',
    '.lib-match-modal',
    '.scene-overlay',
    '.detail-overlay',
    '.prowlarr-overlay',
    '.img-overlay',
    '[id$="Overlay"]',
    '[id$="Modal"]',
  ];

  function isVisible(el) {
    if (!el || !el.isConnected) return false;
    const cs = window.getComputedStyle(el);
    if (cs.display === 'none' || cs.visibility === 'hidden') return false;
    const r = el.getBoundingClientRect();
    return r.width > 0 || r.height > 0;
  }

  function refresh() {
    let anyVisible = false;
    for (const sel of SELECTORS) {
      for (const el of document.querySelectorAll(sel)) {
        if (isVisible(el)) { anyVisible = true; break; }
      }
      if (anyVisible) break;
    }
    if (anyVisible) {
      document.body.classList.add('modal-scroll-lock');
    } else {
      document.body.classList.remove('modal-scroll-lock');
    }
  }

  // Inject the scroll-lock CSS once. Sets overflow:hidden on body
  // and reserves the scrollbar gutter via `scrollbar-gutter: stable`
  // (or padding-right fallback) so locking doesn't reflow content.
  const style = document.createElement('style');
  style.textContent =
    'body.modal-scroll-lock { overflow: hidden !important; }' +
    '@supports (scrollbar-gutter: stable) {' +
    '  body { scrollbar-gutter: stable; }' +
    '}';
  document.head.appendChild(style);

  // Watch existing + future overlays. Style/class changes trigger a
  // refresh; childList mutations on body catch dynamically-injected
  // overlays (e.g., toast stacks).
  const obs = new MutationObserver(refresh);
  function watchAll() {
    SELECTORS.forEach(sel => {
      document.querySelectorAll(sel).forEach(el => {
        obs.observe(el, { attributes: true, attributeFilter: ['style', 'class'] });
      });
    });
  }
  watchAll();
  obs.observe(document.body, { childList: true, subtree: true });

  // Initial sync after DOM is ready (in case any overlay is open on
  // load, e.g. an error modal preserved from server state).
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', () => { watchAll(); refresh(); });
  } else {
    refresh();
  }
})();

// ── Universal Esc-to-close for every modal / overlay ────────────
// Top-Shelf has ~30 modal containers across the page templates and
// each one historically wired its own `keydown` listener (or none at
// all). Single page-level handler here finds the topmost visible
// overlay and closes it — preferring the page-registered close
// function when one is known, falling back to `display: none` so
// even modals without a JS close path still respond.
//
// Each entry in the ID map is a known close-function name; new
// modals can opt-in either by adding a row OR by setting a
// `data-esc-close="myCloseFn"` attribute on the overlay element.
(function () {
  const ID_CLOSE_FN = {
    qSearchOverlay:        'clearSearch',
    suggestionsOverlay:    'closeSuggestionsModal',
    cropModal:             'closeCropModal',
    imgUploadModal:        'closeImgUploadModal',
    extLinkModal:          'closeExtLinkModal',
    aboutModal:            'closeAboutModal',
    perfAliasModal:        'closePerfAliasModal',
    perfSearchModal:       'closePerfSearchModal',
    treeLeafLookupOverlay: 'closeTreeLeafLookup',
    qSceneConfirmModal:    'closeSceneConfirm',
    qIafdPickerModal:      'closeIafdBulkPicker',
    qIafdResultsModal:     'closeIafdBulkResults',
    qIafdScanModal:        'closeIafdBulkScan',
    queueImageOverlay:     'closeQueueImageOverlay',
    qFilmstripOverlay:     'closeQueueFilmstrip',
    rssChooserOverlay:     'closeRssChooser',
    wantedSearchOverlay:   'closeWantedSearch',
    detailOverlay:         'closeDetail',
    prowlarrOverlay:       'closeProwlarr',
    imgOverlay:            'closeImgOverlay',
    sceneOverlay:          'closeSceneOverlay',
    addSuccessOverlay:     'closeAddSuccessOverlay',
    manualModal:           'closeManual',
    viceModal:             'closeVice',
    libMatchModal:         'closeLibMatchModal',
    dupCompareModal:       'closeDupCompareModal',
    entityPanelModal:      'closeEntityPanel',
    imagePickModal:        'closeImagePick',
    posterRoleModal:       'closePosterRolePicker',
    searchModal:           'closeSearchModal',
    // Universal performer popup. Without this entry the Escape handler
    // falls through to the generic `el.style.display = 'none'` fallback,
    // which leaves an inline display:none on the overlay element. Next
    // openPerformerPopup() adds `.open` but the inline style overrides
    // the class, so the popup is "open" yet invisible — its overlay
    // intercepts clicks and the user can't open another performer.
    performerPopupModal:   'closePerformerPopup',
    // Universal studio popup — same Escape-fallback bug pattern as the
    // performer popup. Registered so the global handler closes via the
    // module's own cleanup rather than slapping inline display:none.
    studioPopupModal:      'closeStudioPopup',
    // Sub-modals spawned by the performer popup (link search, ext-link
    // search, add-to-library, performer-prowlarr, gallery fullscreen).
    // All use class-based visibility (.open / .is-open) so the inline
    // display fallback would otherwise leave them stuck across reopens
    // — same bug pattern as the popup itself, just one layer deeper.
    tsLinkSearchModal:        'closeTsLinkSearchModal',
    tsLinkExtModal:           'closeTsLinkExtModal',
    ppAddToLibraryModal:      'closeAddToLibraryModal',
    ppPerfProwlarrModal:      'closePerfProwlarrPopup',
    performerPopupGalleryFs:  'closePerformerGalleryFs',
    // Movie tab overlays on /scenes (Latest Movies). /movies' analogous
    // overlays are id="detailOverlay" / "prowlarrOverlay" and already
    // mapped above; these are the /scenes-only twins with movie- prefix.
    movieDetailOverlay:    'closeMovieDetail',
    movieProwlarrOverlay:  'closeMovieProwlarr',
  };
  const SELECTORS = [
    '.modal-overlay',
    '.queue-modal-overlay',
    '.lib-match-modal',
    '.scene-overlay',
    '.detail-overlay',
    '.prowlarr-overlay',
    '.img-overlay',
    '[id$="Overlay"]',
    '[id$="Modal"]',
  ];

  function visibleModals() {
    const seen = new Set();
    const out = [];
    SELECTORS.forEach(sel => {
      document.querySelectorAll(sel).forEach(el => {
        if (seen.has(el)) return;
        seen.add(el);
        const cs = window.getComputedStyle(el);
        if (cs.display === 'none' || cs.visibility === 'hidden') return;
        const r = el.getBoundingClientRect();
        if (r.width === 0 && r.height === 0) return;
        out.push(el);
      });
    });
    out.sort((a, b) => {
      const za = parseInt(window.getComputedStyle(a).zIndex, 10) || 0;
      const zb = parseInt(window.getComputedStyle(b).zIndex, 10) || 0;
      return zb - za || (a.compareDocumentPosition(b) & 4 ? 1 : -1);
    });
    return out;
  }

  function closeTop(el) {
    const explicit = el.getAttribute('data-esc-close');
    if (explicit && typeof window[explicit] === 'function') {
      try { window[explicit](); return true; } catch (_) {}
    }
    const fnName = ID_CLOSE_FN[el.id];
    if (fnName && typeof window[fnName] === 'function') {
      try { window[fnName](); return true; } catch (_) {}
    }
    // Cancel reads even for dialogs without a registered close handler.
    window.tsCancelModalLoads?.(el.id || el);
    if (el.classList.contains('open') || el.classList.contains('is-open')) {
      el.classList.remove('open', 'is-open');
      // Inline-open dialogs need their inline visibility reset as well.
      if (el.style.display) el.style.display = 'none';
    } else {
      el.style.display = 'none';
    }
    return true;
  }

  window.tsCloseTopModal = function (excludeIds = []) {
    const top = visibleModals().find(el => !excludeIds.includes(el.id));
    return top ? closeTop(top) : false;
  };

  document.addEventListener('keydown', function (e) {
    if (e.key !== 'Escape') return;
    // Native help <dialog> — browser closes it.
    if (document.querySelector('dialog[open]')) return;

    // /settings: dismiss tag pickers only; never navigate away.
    if (window.location.pathname === '/settings') {
      if (typeof window._settingsDismissEscapeLayers === 'function') {
        try {
          if (window._settingsDismissEscapeLayers()) {
            e.preventDefault();
            e.stopPropagation();
          }
        } catch (_) {}
      }
      return;
    }

    const open = visibleModals();
    if (!open.length) return;
    e.preventDefault();
    e.stopPropagation();
    e.stopImmediatePropagation();
    closeTop(open[0]);
  }, true);  // capture phase so this fires before per-page handlers
})();

//: Global status indicator bar. Injects a thin glow-strip at the top
//: of every page, and exposes ``window.__tsSetStatusBar(state)`` so
//: activity-banner.js (the existing 2s poller) can flip it between
//: ``idle`` / ``running`` / ``error`` based on the same data it
//: already collects. CSS does all the actual glow/pulse/sheen work.
(function () {
  function ensureStatusBar() {
    var existing = document.getElementById('tsStatusBar');
    if (existing) {
      _mountStatusBarUnderHeader(existing);
      return existing;
    }
    var el = document.createElement('div');
    el.id = 'tsStatusBar';
    el.className = 'ts-status-bar';
    el.setAttribute('data-state', 'idle');
    el.setAttribute('aria-hidden', 'true');
    _mountStatusBarUnderHeader(el);
    return el;
  }
  //: Prefer the sidebar's right edge (Radarr-style vertical strip)
  //: when the sidebar is present. Fall back to the header on legacy
  //: pages that still render one, then to document.body as a last
  //: resort (boot-splash route / login).
  function _mountStatusBarUnderHeader(el) {
    var sidebar = document.getElementById('tsSidebar');
    if (sidebar && document.body.classList.contains('ts-has-sidebar')) {
      el.classList.add('ts-status-bar--sidebar-edge');
      el.classList.remove('ts-status-bar--in-header');
      if (el.parentElement !== document.body) document.body.appendChild(el);
      return;
    }
    el.classList.remove('ts-status-bar--sidebar-edge');
    var header = document.querySelector('header.ts-app-header');
    if (header) {
      var pos = getComputedStyle(header).position;
      if (pos === 'static') header.style.position = 'relative';
      if (el.parentElement !== header) header.appendChild(el);
      el.classList.add('ts-status-bar--in-header');
    } else if (el.parentElement !== document.body) {
      document.body.appendChild(el);
    }
  }
  //: Transient (flash) states override the base for a short window
  //: then auto-revert. ``flashTimer`` lets a new flash interrupt an
  //: existing one cleanly. Base states (``idle`` / ``running`` /
  //: ``paused``) persist until explicitly changed.
  var TRANSIENT = {
    error:   { ms: 1300 },  // 3 × 0.42s
    warning: { ms: 1150 },  // 2 × 0.55s
    success: { ms: 1100 },  // single 1.1s glow
  };
  var flashTimer = null;
  var lastBaseState = 'idle';
  function setStatusBar(state) {
    var bar = ensureStatusBar();
    var transient = TRANSIENT[state];
    if (transient) {
      if (flashTimer) clearTimeout(flashTimer);
      bar.setAttribute('data-state', state);
      flashTimer = setTimeout(function () {
        bar.setAttribute('data-state', lastBaseState);
        flashTimer = null;
      }, transient.ms);
      return;
    }
    //: Base-state update — store as the resting state and apply only
    //: when no transient flash is currently running.
    lastBaseState = state;
    if (!flashTimer) bar.setAttribute('data-state', state);
  }
  window.__tsSetStatusBar = setStatusBar;
  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', ensureStatusBar);
  } else {
    ensureStatusBar();
  }
})();

// ── Header download-stats LCD ────────────────────────────────────
// Auto-injected on every page that has a header. Polls
// /api/downloads/stats and renders three 2-digit LED counters above a
// play / pause / stop icon row. Done here instead of per-template so
// every page (queue, downloads, scenes, discover, library, news, log,
// movies, history, favourites, health) picks it up without HTML churn.
(function () {
  // Format a non-negative integer as a 2-character LED-friendly string:
  //   <10  → leading zero ('07') so the digit aligns with 2-digit values
  //   ≥99  → cap at "99" (the strip is sized for 2 digits)
  function fmt2(n) {
    const v = Math.max(0, Math.min(99, n | 0));
    return v < 10 ? '0' + v : String(v);
  }

  function fmt3(n) {
    const v = Math.max(0, Math.min(999, n | 0));
    if (v < 10) return '00' + v;
    if (v < 100) return '0' + v;
    return String(v);
  }

  function injectDlStats() {
    // Sidebar-only pages (Radarr redesign) have no .nav-links /
    // .header-right — the pill lives in .ts-sidebar__dlstats-slot
    // instead. Bail only when NEITHER anchor exists on the page.
    const nav = document.querySelector(".nav-links") || document.querySelector(".header-right");
    const sideSlot = document.querySelector(".ts-sidebar__dlstats-slot");
    if (!nav && !sideSlot) return null;
    let el = document.querySelector(".ts-dl-stats");
    if (!el) {
      el = document.createElement('a');
      el.className = 'ts-dl-stats';
    el.href = '/downloads';
    el.setAttribute('aria-label', 'Download counts — active, pending, queue');
    el.title = 'Active · Pending · Queue';
    // Complete tile omitted intentionally — completed downloads
    // already leave the queue via the /downloads watch flow, so
    // surfacing a running total added no actionable value.
    el.innerHTML =
      '<div class="ts-dl-stats__tile" title="Active downloads">' +
        '<span class="ts-dl-stats__num" data-key="active">00</span>' +
        '<i class="fa-solid fa-play ts-dl-stats__icon"></i>' +
      '</div>' +
      '<div class="ts-dl-stats__tile" title="Pending downloads">' +
        '<span class="ts-dl-stats__num" data-key="pending">00</span>' +
        '<i class="fa-solid fa-pause ts-dl-stats__icon"></i>' +
      '</div>' +
      '<div class="ts-dl-stats__tile ts-dl-stats__tile--queue" title="Source queue">' +
        '<span class="ts-dl-stats__num ts-dl-stats__num--3" data-key="queue">000</span>' +
        '<i class="fa-solid fa-list ts-dl-stats__icon"></i>' +
      '</div>';
    }
    if (typeof window.relocateDlStatsPill === "function") {
      window.relocateDlStatsPill(el);
    }
    return el;
  }

  window.__tsInjectDlStats = injectDlStats;

  var dlStatsController = null;
  async function pollDlStats() {
    if (dlStatsController) return;
    const controller = new AbortController();
    dlStatsController = controller;
    const timeout = setTimeout(() => controller.abort(), 15000);
    try {
      const r = await fetch('/api/downloads/stats', {
        signal: controller.signal,
        credentials: 'same-origin',
        cache: 'no-store',
      });
      if (!r.ok) return;
      const d = await r.json();
      if (controller.signal.aborted) return;
      document.querySelectorAll('.ts-dl-stats__num').forEach(function (el) {
        const k = el.getAttribute('data-key');
        const v = (d && typeof d[k] === 'number') ? d[k] : 0;
        const next = (k === 'queue') ? fmt3(v) : fmt2(v);
        if (el.textContent !== next) el.textContent = next;
      });
    } catch (_) { /* ignore — keep last paint */ }
    finally {
      clearTimeout(timeout);
      if (dlStatsController === controller) dlStatsController = null;
    }
  }

  var dlStatsTimer = null;

  function stopDlStatsPolling() {
    dlStatsController?.abort();
    dlStatsController = null;
    if (dlStatsTimer) {
      clearInterval(dlStatsTimer);
      dlStatsTimer = null;
    }
  }

  window.addEventListener("pagehide", stopDlStatsPolling);

  function start() {
    if (typeof window.__tsInitHeaderNav === "function") {
      window.__tsInitHeaderNav();
    } else if (!injectDlStats()) {
      return;
    }
    if (!document.querySelector(".ts-dl-stats")) return;
    pollDlStats();
    if (dlStatsTimer) clearInterval(dlStatsTimer);
    dlStatsTimer = setInterval(function () {
      if (document.visibilityState === "hidden") return;
      pollDlStats();
    }, 8000);
  }

  document.addEventListener("visibilitychange", function () {
    if (document.visibilityState === "visible" && dlStatsTimer) pollDlStats();
  });
  window.addEventListener("pageshow", function (event) {
    if (event.persisted) start();
  });
  document.addEventListener("DOMContentLoaded", start);
})();

/* Keyboard-shortcut overlay (press ?).
 *
 * A power-user help panel listing every globally-available shortcut.
 * Triggered by pressing `?` (Shift+/) anywhere outside a text input.
 * Closes on Escape or click outside the panel. Lives in app-shell.js
 * so every route picks it up automatically. */
(function () {
  // Guard against double-init when this script gets loaded twice
  // (the popup-bundle preload + page-level <script> tags both pull
  //  app-shell.js on certain routes).
  if (window.__tsShortcutsWired) return;
  window.__tsShortcutsWired = true;

  // What we actually document. Each row: { keys: [...], label: '…' }.
  // `keys` renders as <kbd> chips joined by " + ". Multiple alternative
  // shortcuts on the same row sit comma-separated.
  var SHORTCUTS = [
    { keys: ["?"],       label: "Show this help" },
    { keys: ["Esc"],     label: "Close the open modal / popup" },
    { keys: ["/"],       label: "Focus the page's main filter / search input" },
    { keys: ["g", "q"],  label: "Jump to /queue" },
    { keys: ["g", "s"],  label: "Jump to /discover" },
    { keys: ["g", "l"],  label: "Jump to /library" },
    { keys: ["g", "n"],  label: "Jump to /news" },
    { keys: ["g", "h"],  label: "Jump to /health" },
    { keys: ["g", "i"],  label: "Jump to /releases (indexer)" },
  ];

  // `g` is a leader key — pressing it arms a one-shot listener for the
  // next character. Times out after 1.2 s so a stray `g` doesn't lock
  // the keyboard.
  var GO_TARGETS = {
    q: "/unmatched",  s: "/discover",
    l: "/library", n: "/news",   h: "/health",
    i: "/releases",
  };
  var goArmed = false;
  var goTimer = null;
  function armGo() {
    goArmed = true;
    if (goTimer) clearTimeout(goTimer);
    goTimer = setTimeout(function () { goArmed = false; }, 1200);
  }

  function inTextField(target) {
    if (!target) return false;
    var tag = (target.tagName || "").toUpperCase();
    if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT") return true;
    if (target.isContentEditable) return true;
    return false;
  }

  function focusMainFilter() {
    // Try the most likely candidates in order — the queue filter, the
    // /library filter, the scenes search, /downloads filter, /news
    // filter — pick whichever is on this page.
    var ids = [
      "queueFilter", "favFilter", "newsFilter", "dlRssFilter",
      "settingsSearch", "filterQueue",
    ];
    for (var i = 0; i < ids.length; i++) {
      var el = document.getElementById(ids[i]);
      if (el && typeof el.focus === "function") { el.focus(); return true; }
    }
    // Fallback — first visible text input on the page.
    var inputs = document.querySelectorAll('input[type="text"], input[type="search"]');
    for (var j = 0; j < inputs.length; j++) {
      var rect = inputs[j].getBoundingClientRect();
      if (rect.width > 30 && rect.height > 0) {
        inputs[j].focus();
        return true;
      }
    }
    return false;
  }

  var overlay = null;
  function buildOverlay() {
    var div = document.createElement("div");
    div.className = "modal-overlay open ts-shortcuts-overlay";
    div.style.zIndex = "1950";
    var html = '<div class="modal-box ts-shortcuts-box" style="max-width:520px">' +
      '<h3 style="margin:0 0 14px 0;font-family:var(--font-display,var(--mono));font-size:var(--text-section)">Keyboard shortcuts</h3>' +
      '<dl class="ts-shortcuts-list" style="display:grid;grid-template-columns:auto 1fr;gap:8px 16px;align-items:center;margin:0">';
    for (var i = 0; i < SHORTCUTS.length; i++) {
      var s = SHORTCUTS[i];
      var keysHtml = s.keys.map(function (k) {
        return '<kbd style="display:inline-flex;align-items:center;justify-content:center;min-width:24px;padding:3px 8px;border:1px solid rgba(255,255,255,0.18);border-radius:5px;background:rgba(0,0,0,0.45);color:var(--text);font-family:var(--mono);font-size:var(--text-small);letter-spacing:0.04em">' + k + '</kbd>';
      }).join('<span style="color:var(--dim);font-size:var(--text-small);margin:0 4px">then</span>');
      html += '<dt style="white-space:nowrap">' + keysHtml + '</dt>' +
              '<dd style="margin:0;font-size:var(--text-body);color:var(--text)">' + s.label + '</dd>';
    }
    html += '</dl>' +
      '<div class="ts-link-modal-foot" style="margin-top:18px"><button type="button" class="ts-shortcuts-close" style="background:rgba(var(--brand-purple-rgb),0.4);border:1px solid rgba(var(--brand-purple-rgb),0.65);color:var(--accent);padding:8px 16px;border-radius:6px;font-size:var(--text-body);font-family:var(--mono);cursor:pointer;text-transform:uppercase;letter-spacing:0.04em">Close</button></div>' +
      '</div>';
    div.innerHTML = html;
    div.addEventListener("click", function (e) {
      if (e.target === div) closeOverlay();
    });
    div.querySelector(".ts-shortcuts-close").addEventListener("click", closeOverlay);
    return div;
  }

  function openOverlay() {
    if (overlay) return;
    overlay = buildOverlay();
    document.body.appendChild(overlay);
  }

  function closeOverlay() {
    if (!overlay) return;
    try { overlay.remove(); } catch (_) {}
    overlay = null;
  }

  document.addEventListener("keydown", function (e) {
    // Don't hijack typing in inputs / textareas.
    if (inTextField(e.target)) return;
    // Modifier-loaded keys (Ctrl/Cmd/Alt) belong to the browser.
    if (e.ctrlKey || e.metaKey || e.altKey) return;
    // Overlay open: Esc closes it.
    if (overlay) {
      if (e.key === "Escape") { e.preventDefault(); closeOverlay(); }
      return;
    }
    // Leader-key navigation (g, X).
    if (goArmed) {
      goArmed = false;
      if (goTimer) { clearTimeout(goTimer); goTimer = null; }
      var dest = GO_TARGETS[e.key.toLowerCase()];
      if (dest) {
        e.preventDefault();
        window.location.href = dest;
      }
      return;
    }
    if (e.key === "?") {
      e.preventDefault();
      openOverlay();
      return;
    }
    if (e.key === "/") {
      if (focusMainFilter()) e.preventDefault();
      return;
    }
    if (e.key === "g" || e.key === "G") {
      // Arm only if no input is focused (already filtered above) and
      // there's no other open overlay swallowing the keystroke.
      armGo();
      return;
    }
  });
})();

/* Small-screen overlay focus and keyboard-aware sizing shared by every page. */
(function () {
  if (window.__tsMobileWired) return;
  window.__tsMobileWired = true;
  const mobile = window.matchMedia('(max-width: 900px)');
  const layers = '.lib-match-modal, .detail-overlay, .prowlarr-overlay, .img-overlay, #qFilmstripOverlay, #queueImageOverlay, #qSearchOverlay, #wantedSearchOverlay, #suggestionsOverlay, .modal-overlay, .queue-modal-overlay, .performer-popup-overlay, .studio-popup-overlay, .movie-detail-overlay, .scene-overlay, .entity-panel-overlay, .fav-filter-sheet, dialog[open], .ts-sidebar.is-open';
  const focusable = 'button:not([disabled]), a[href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex="-1"])';
  const savedInert = new Map();
  const returnFocus = new WeakMap();
  let current = null;
  let frame = 0;

  function visible(el) {
    return el && el.isConnected && el.getClientRects().length && getComputedStyle(el).visibility !== 'hidden';
  }
  function restoreInert() {
    savedInert.forEach((value, el) => { el.inert = value; });
    savedInert.clear();
  }
  function isolate(layer) {
    // Keep the navigation toggle available to dismiss its own drawer.
    for (let node = layer; node && node !== document.body; node = node.parentElement) {
      for (const sibling of node.parentElement.children) {
        if (sibling === node || sibling.id === 'tsSidebarToggle' || (layer.id === 'tsSidebar' && ['tsSidebarToggle', 'tsSidebarBackdrop'].includes(sibling.id))) continue;
        if (['SCRIPT', 'STYLE', 'LINK'].includes(sibling.tagName)) continue;
        savedInert.set(sibling, sibling.inert);
        sibling.inert = true;
      }
    }
  }
  function sync() {
    frame = 0;
    const sidebar = document.getElementById('tsSidebar');
    const toggle = document.getElementById('tsSidebarToggle');
    const candidates = mobile.matches ? [...document.querySelectorAll(layers)].filter(visible) : [];
    candidates.sort((a, b) => (parseInt(getComputedStyle(a).zIndex) || 0) - (parseInt(getComputedStyle(b).zIndex) || 0));
    const top = candidates[candidates.length - 1] || null;
    if (top !== current) {
      const previous = current;
      const restore = previous && !candidates.includes(previous) ? returnFocus.get(previous) : null;
      restoreInert();
      if (top && !returnFocus.has(top)) returnFocus.set(top, document.activeElement);
      if (previous && !candidates.includes(previous)) returnFocus.delete(previous);
      current = top;
      if (top) {
        top.inert = false;
        isolate(top);
        if (!top.hasAttribute('tabindex')) top.tabIndex = -1;
        if (restore && visible(restore) && top.contains(restore)) restore.focus({preventScroll: true});
        else if (!top.contains(document.activeElement)) {
          const first = [...top.querySelectorAll('button:not([disabled]), a[href]')].find(visible);
          (first || top).focus({preventScroll: true});
        }
      } else if (visible(restore)) restore.focus({preventScroll: true});
    }
    document.body.classList.toggle('ts-mobile-layer-open', !!top);
    if (sidebar && !savedInert.has(sidebar)) sidebar.inert = mobile.matches && !sidebar.classList.contains('is-open');
    if (toggle) toggle.setAttribute('aria-expanded', sidebar && sidebar.classList.contains('is-open') ? 'true' : 'false');
  }
  function schedule() {
    if (!frame) frame = requestAnimationFrame(sync);
  }
  function viewport() {
    const view = window.visualViewport;
    // Pinch zoom should remain native; only follow the unzoomed keyboard viewport.
    const scale = view ? view.scale : 1;
    document.documentElement.style.setProperty('--ts-mobile-height', (view && scale === 1 ? view.height : window.innerHeight) + 'px');
    document.documentElement.style.setProperty('--ts-mobile-top', (view && scale === 1 ? view.offsetTop : 0) + 'px');
  }
  function start() {
    viewport();
    const observer = new MutationObserver(records => {
      if (records.some(record => record.type === 'childList' || (record.target.matches && record.target.matches(layers + ', .ts-sidebar')))) schedule();
    });
    observer.observe(document.body, {subtree: true, childList: true, attributes: true, attributeFilter: ['class', 'style', 'hidden', 'open']});
    schedule();
  }
  document.addEventListener('keydown', event => {
    if (!mobile.matches || !current || event.key !== 'Tab') return;
    const items = [...current.querySelectorAll(focusable)].filter(el => visible(el) && !el.closest('[inert]'));
    const first = items[0] || current;
    const last = items[items.length - 1] || current;
    if (event.shiftKey && (document.activeElement === first || !current.contains(document.activeElement))) {
      event.preventDefault(); last.focus();
    } else if (!event.shiftKey && (document.activeElement === last || !current.contains(document.activeElement))) {
      event.preventDefault(); first.focus();
    }
  }, true);
  mobile.addEventListener('change', () => {
    if (!mobile.matches) {
      document.getElementById('tsSidebar')?.classList.remove('is-open');
      document.getElementById('tsSidebarBackdrop')?.classList.remove('is-open');
    }
    viewport(); schedule();
  });
  window.addEventListener('resize', viewport);
  if (window.visualViewport) {
    window.visualViewport.addEventListener('resize', viewport);
    window.visualViewport.addEventListener('scroll', viewport);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
  else start();
})();

// Health is a desktop workspace; keep phone navigation focused on browsing.
(function () {
  function start() {
    if (location.pathname !== '/health') return;
    document.body.classList.add('ts-mobile-health');
    const notice = document.createElement('section');
    notice.className = 'ts-mobile-desktop-notice';
    notice.innerHTML = '<h1>Health is available on desktop</h1><p>Use a wider screen for library maintenance.</p><a class="btn-secondary" href="/">Back to browsing</a>';
    document.body.appendChild(notice);
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
  else start();
})();


// Decorate image containers without replacing their existing VHS/CRT overlays.
(function () {
  const selector = [
    '.fav-perf-ph', '.fav-studio-ph', '.rss-tile-inner',
    '.pp-headshot-wrap', '.pp-poster-slot:not(.is-empty)', '.pp-photo-thumb',
    '.fav-roles-current-img-wrap:not(.is-empty)', '.entity-panel-poster',
    '.scene-card .img-load', '.movie-card .img-load',
    '.movie-detail-scene-card .img-load', '.movie-panel-poster-card .img-load',
    '.dl-tile-source-poster', '.sr-item__thumb',
    '.movie-detail-poster-card .img-load', '.home-movie-popup__poster',
    '.pp-gallery-tile', '.fav-imgpick-tile', '.pp-pr-tile',
    '.studio-popup-latest-art:not(.is-empty)', '.ts-link-modal-thumb',
    '.manual-thumb-frame', '.movie-srch-row__thumb', '.qs-result-artwork',
    '.qfs-thumb:has(> img)', '.qd-thumb:has(> img)', '.dfs-thumb:has(> img)',
    '.qs-frame-pick', '.queue-item-folder', '.qi-crt-screen',
  ].join(', ');
  function decorate(node) {
    if (!(node instanceof Element)) return;
    const targets = [...node.querySelectorAll(selector)];
    if (node.matches(selector)) targets.push(node);
    for (const target of targets) {
      if (target.querySelector(':scope > .ts-vhs-image-lines')) continue;
      target.classList.add('ts-vhs-image-edge');
      const lines = document.createElement('span');
      lines.className = 'ts-vhs-image-lines';
      lines.setAttribute('aria-hidden', 'true');
      target.appendChild(lines);
    }
  }
  function start() {
    decorate(document.body);
    new MutationObserver(records => {
      for (const record of records) {
        // InnerHTML image refreshes can replace a container's decoration.
        if (record.target instanceof Element && record.target.matches(selector)) decorate(record.target);
        for (const node of record.addedNodes) decorate(node);
      }
    }).observe(document.body, {childList:true, subtree:true});
  }
  if (document.readyState === 'loading') document.addEventListener('DOMContentLoaded', start);
  else start();
})();
