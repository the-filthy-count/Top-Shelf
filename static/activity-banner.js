/**
 * Center header: Library Health–style progress bars + notifications (poll /api/activity/banner).
 * Optional: window.__tsHealthScanning — set by /health while NFO scan runs (client flag).
 */
(function () {
  var AUTO_DISMISS_MS = 20000;
  var CLIENT_TOAST_DEFAULT_MS = 8000;
  /** Fallback cap if width-based measurement isn't possible (offscreen container).
   * Width-based overflow now drives the visible/hidden split; this only kicks in
   * when ``container.clientWidth`` reports 0 (display:none, not yet laid out, …). */
  var FALLBACK_MAX_VISIBLE = 8;
  var _dismissTimers = {};
  var _clientDismissTimers = {};
  /** Client-side alerts (from window.toast); survive banner poll re-renders. */
  var _clientAlerts = [];
  var _clientAlertSeq = 0;
  var _lastBannerData = null;
  var _localDeletions = new Set();

  function clearDismissTimer(id) {
    var k = String(id);
    if (_dismissTimers[k]) {
      clearTimeout(_dismissTimers[k]);
      delete _dismissTimers[k];
    }
  }

  function clearAllDismissTimers() {
    Object.keys(_dismissTimers).forEach(function (k) {
      clearTimeout(_dismissTimers[k]);
      delete _dismissTimers[k];
    });
  }

  var _dismissedServerIds = new Set();
  function dismissServerNotification(id) {
    var nid = Number(id);
    if (!nid || _dismissedServerIds.has(nid)) return Promise.resolve();
    clearDismissTimer(nid);
    _dismissedServerIds.add(nid);
    render(_lastBannerData || {});
    return fetch('/api/activity/notifications/dismiss', {
      method: 'POST', headers: {'Content-Type':'application/json'},
      body: JSON.stringify({id:nid})
    }).then(function (response) {
      if (!response.ok) throw new Error('Dismiss failed');
      return response.json();
    }).then(function (result) {
      if (!result.ok) throw new Error('Dismiss failed');
      if (_lastBannerData) _lastBannerData.notifications = (_lastBannerData.notifications || []).filter(function (n) {return Number(n.id) !== nid;});
      while (_dismissedServerIds.size > 512) _dismissedServerIds.delete(_dismissedServerIds.values().next().value);
      tick();
    }).catch(function () {
      _dismissedServerIds.delete(nid);
      render(_lastBannerData || {});
    });
  }

  function scheduleAutoDismiss(id) {
    var nid = Number(id);
    if (!nid || _dismissedServerIds.has(nid) || _dismissTimers[String(nid)]) return;
    _dismissTimers[String(nid)] = setTimeout(function () {
      clearDismissTimer(nid);
      dismissServerNotification(nid);
    }, AUTO_DISMISS_MS);
  }

  function esc(s) {
    return String(s || "")
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function fmtCount(n) {
    var x = Number(n);
    if (n === "-" || n === "" || n == null) return String(n);
    if (!isFinite(x)) return String(n);
    return x.toLocaleString("en-US");
  }

  /** Compact “+N more” chip — matches banner dot size, stacked-circle motif. */
  function bannerMoreHtml(count, title, opts) {
    var n = Math.max(0, parseInt(count, 10) || 0);
    if (n < 1) return "";
    opts = opts || {};
    var tip = String(title || n + " more");
    var live = opts.live ? ' aria-live="polite"' : "";
    var stack = n >= 3 ? " ts-banner-dot-more--stack" : "";
    return (
      '<span class="ts-banner-dot-more' + stack + '"' + live +
      ' title="' + esc(tip) + '"' +
      ' aria-label="' + esc(tip) + '">' +
      '<span class="ts-banner-dot-more__count" aria-hidden="true">+' + esc(String(n)) + "</span>" +
      "</span>"
    );
  }

  function healthBasename(pathStr) {
    var s = String(pathStr || "")
      .trim()
      .replace(/\\/g, "/");
    if (!s) return "";
    var i = s.lastIndexOf("/");
    return i >= 0 ? s.slice(i + 1) : s;
  }

  function kindClass(kind) {
    var k = String(kind || "info").toLowerCase();
    if (k === "error") return "ts-banner-error";
    if (k === "success") return "ts-banner-success";
    if (k === "library") return "ts-banner-library";
    if (k === "pipeline") return "ts-banner-pipeline";
    return "";
  }

  /** FontAwesome icon class for an alert kind — drives the dot button. */
  function kindIconHtml(kind) {
    var k = String(kind || "info").toLowerCase();
    if (k === "error")    return '<i class="fa-solid fa-triangle-exclamation"></i>';
    if (k === "success")  return '<i class="fa-solid fa-circle-check"></i>';
    if (k === "library")  return '<i class="fa-solid fa-ticket"></i>';
    if (k === "pipeline") return '<i class="fa-solid fa-list"></i>';
    return '<i class="fa-solid fa-circle-info"></i>';
  }

  function mapToastKind(kind) {
    var k = String(kind || "info").toLowerCase();
    if (k === "error") return "error";
    if (k === "success") return "success";
    return "info";
  }

  function pruneClientAlerts() {
    var now = Date.now();
    _clientAlerts = _clientAlerts.filter(function (a) {
      return a.expiresAt > now;
    });
  }

  function clearClientDismissTimer(id) {
    var k = String(id);
    if (_clientDismissTimers[k]) {
      clearTimeout(_clientDismissTimers[k]);
      delete _clientDismissTimers[k];
    }
  }

  function scheduleClientDismiss(alert) {
    if (!alert || !alert.id) return;
    clearClientDismissTimer(alert.id);
    var ms = Math.max(0, alert.expiresAt - Date.now());
    _clientDismissTimers[String(alert.id)] = setTimeout(function () {
      clearClientDismissTimer(alert.id);
      dismissClientAlert(alert.id);
    }, ms);
  }

  function dismissClientAlert(id) {
    clearClientDismissTimer(id);
    _clientAlerts = _clientAlerts.filter(function (a) {
      return a.id !== id;
    });
    render(_lastBannerData || {});
  }

  function pushAlert(message, opts) {
    opts = opts || {};
    pruneClientAlerts();
    var id = "c" + ++_clientAlertSeq;
    var timeout =
      typeof opts.timeout === "number"
        ? opts.timeout
        : opts.action
          ? 8000
          : CLIENT_TOAST_DEFAULT_MS;
    var alert = {
      id: id,
      message: String(message || ""),
      kind: mapToastKind(opts.kind),
      expiresAt: Date.now() + timeout,
      onAction: opts.action && typeof opts.action.callback === "function" ? opts.action.callback : null,
    };
    _clientAlerts.push(alert);
    if (_clientAlerts.length > 24) _clientAlerts.shift();
    scheduleClientDismiss(alert);
    render(_lastBannerData || {});
    return alert;
  }

  /**
   * Compact circular progress indicator (one per running task).
   * opts: { slot, iconHtml, pct, indeterminate, tooltip, complete }
   * Uses pathLength="100" so stroke-dasharray/offset are percent-based,
   * and stroke-dashoffset=25 shifts the arc start to 12 o'clock reliably.
   */
  var CIRCLE_R = 18;
  function circleHtml(opts) {
    var pct = Math.max(0, Math.min(100, Number(opts.pct) || 0));
    var ind = !!opts.indeterminate;
    var complete = !!opts.complete || pct >= 99.5;
    var pctVal = ind ? 28 : pct;
    var dash = pctVal + " " + Math.max(0, 100 - pctVal);
    // Explicit `centerHtml` override wins over the default tick / dots /
    // percent logic — used by the Downloads circle to render a matched
    // performer's headshot instead of a number.
    var centerHtml;
    if (opts.centerHtml) {
      centerHtml = opts.centerHtml;
    } else if (complete) {
      centerHtml = '<span class="ts-circle-tick">&#10003;</span>';
    } else if (ind) {
      centerHtml = '<span class="ts-circle-dots">&middot;&middot;&middot;</span>';
    } else {
      centerHtml =
        '<span class="ts-circle-pct">' + Math.round(pct) + "</span>";
    }
    var fillClass = "ts-circle-fill" + (ind ? " is-indeterminate" : "");
    var iconHtml = opts.iconHtml || "";
    return (
      '<div class="ts-circle" data-slot="' +
      esc(opts.slot || "") +
      '" title="' +
      esc(opts.tooltip || "") +
      '" role="img" aria-label="' +
      esc(opts.tooltip || opts.slot || "") +
      '">' +
      (iconHtml ? '<span class="ts-circle-icon">' + iconHtml + "</span>" : "") +
      '<span class="ts-circle-ring">' +
      '<svg class="ts-circle-svg" viewBox="0 0 44 44" aria-hidden="true">' +
      '<circle class="ts-circle-track" cx="22" cy="22" r="' +
      CIRCLE_R +
      '" pathLength="100"/>' +
      '<circle class="' +
      fillClass +
      '" cx="22" cy="22" r="' +
      CIRCLE_R +
      '" pathLength="100" stroke-dasharray="' +
      dash +
      '" stroke-dashoffset="25"/>' +
      "</svg>" +
      '<span class="ts-circle-center">' +
      centerHtml +
      "</span>" +
      "</span>" +
      "</div>"
    );
  }

  function circlePipeline(data) {
    if (!data || !data.running) return "";
    var total = Math.max(0, parseInt(data.pipeline_total, 10) || 0);
    var done = Math.max(0, parseInt(data.pipeline_done, 10) || 0);
    var cur = healthBasename(data.current_file || "");
    var ind = total <= 0;
    var pct = total > 0 ? (done / total) * 100 : 0;
    var count = total > 0 ? "File " + fmtCount(Math.min(done + 1, total)) + " of " + fmtCount(total) : "";
    var tip = (data.pipeline_phase || (total > 0 ? "Matching" : "Preparing files")) + (count ? " · " + count : "") + (cur ? " · " + cur : "");
    return circleHtml({
      slot: "pipeline",
      iconHtml: '<i class="fa-solid fa-magnifying-glass"></i>',
      pct: pct,
      indeterminate: ind,
      tooltip: tip,
    });
  }

  function circleLibraryIndex(ix) {
    if (!ix || !ix.running) return "";
    var ind = !!ix.indeterminate;
    var t = Math.max(0, ix.total || 0);
    var done = Math.max(0, ix.done || 0);
    var pct = !ind && t > 0 ? (done / t) * 100 : 0;
    var phase = ix.phase || "apply";
    var cur = healthBasename(ix.current_path || "");
    var count = t > 0 ? fmtCount(done) + " / " + fmtCount(t) : fmtCount(done);
    var tip =
      (phase === "stageWalk" ? "Scanning" : "Indexing") +
      " · " +
      count +
      (cur ? " · " + cur : "");
    return circleHtml({
      slot: "library_index",
      iconHtml: '<i class="fa-solid fa-ticket"></i>',
      pct: pct,
      indeterminate: ind,
      tooltip: tip,
    });
  }

  function circlePhash3(p3) {
    if (!p3 || !p3.running) return "";
    var t = Math.max(0, p3.total || 0);
    var done = Math.max(0, p3.done || 0);
    var ind = t <= 0;
    var pct = t > 0 ? (done / t) * 100 : 0;
    var cur = healthBasename(p3.current_path || "");
    var count = t > 0 ? fmtCount(done) + " / " + fmtCount(t) : fmtCount(done);
    var tip = "Phash · " + count + (cur ? " · " + cur : "");
    return circleHtml({
      slot: "phash3",
      iconHtml: '<i class="fa-solid fa-fingerprint"></i>',
      pct: pct,
      indeterminate: ind,
      tooltip: tip,
    });
  }

  function favouritesCenterLabel(p) {
    if (!p || !p.running) return "";
    var nm = String(p.current_name || "").trim();
    if (nm === "prune") return "Removing stale entries…";
    if (nm === "paths") return "Checking folder paths…";
    if (nm) return "Indexing " + nm;
    if (p.phase === "refresh_all") return "Re-matching all…";
    if (p.phase === "refresh_images_all") return "Refreshing images…";
    if (p.phase === "scan_missing") return "Searching missing…";
    if (p.phase === "scan_full") return "Full index scan…";
    return "Indexing…";
  }

  // Sidebar-slot label. The activity slot is shared by every action
  // that touches the favourites index (re-match all, refresh images,
  // scan folders, search missing…), so the raw slot name "Favourites"
  // reads as unrelated when the user is on /jav or /studios and just
  // hit "Re-match all" or "Refresh images". Reflect the phase in the
  // label so it visibly matches the button that started the job.
  function favouritesSlotLabel(p) {
    if (!p || !p.running) return "Favourites";
    if (p.phase === "refresh_all") return "Re-match all";
    if (p.phase === "refresh_images_all") return "Refresh images";
    if (p.phase === "scan_missing") return "Search missing";
    return "Favourites";
  }

  function circleFavourites(p) {
    if (!p || !p.running) return "";
    var t = Math.max(0, parseInt(p.total, 10) || 0);
    var d = Math.max(0, parseInt(p.done, 10) || 0);
    var ind = t <= 0;
    var pct = t > 0 ? (d / t) * 100 : 0;
    var count = t > 0 ? fmtCount(d) + " / " + fmtCount(t) : fmtCount(d);
    var tip = "Favourites · " + favouritesCenterLabel(p) + " · " + count;
    return circleHtml({
      slot: "favourites",
      iconHtml: '<span class="fav-lips"></span>',
      pct: pct,
      indeterminate: ind,
      tooltip: tip,
    });
  }

  function circleHealthScan() {
    if (typeof window === "undefined" || !window.__tsHealthScanning) return "";
    return circleHtml({
      slot: "health_scan",
      iconHtml: '<i class="fa-solid fa-heart-pulse"></i>',
      pct: 0,
      indeterminate: true,
      tooltip: "Scanning library",
    });
  }

  /**
   * Downloads circles — lowest priority. Renders one compact circle per
   * active download (capped server-side; overflow reported as
   * `d.extra`). The centre shows the matched performer's headshot when
   * available; otherwise the item's own progress percentage sits in
   * the middle so the caller can still read it at a glance. Ring fill
   * = that single item's progress_pct, so circles don't all tick
   * together.
   */
  function circleDownloads(d) {
    if (!d || !d.count) return "";
    var items = Array.isArray(d.items) ? d.items : [];
    if (!items.length) return "";
    var html = "";
    for (var i = 0; i < items.length; i++) {
      var it = items[i] || {};
      var pct = Math.max(0, Math.min(100, Number(it.pct) || 0));
      var ind = pct <= 0;
      var hsUrl = it.headshot_url || "";
      var hsLabel = (it.label || "").replace(/"/g, "&quot;");
      // With a matched library performer we render their headshot in
      // the centre. Without a match the ring itself is the only cue,
      // so drop the percent number into the middle instead of a
      // generic download icon — that way the user still sees *how
      // much* of the item has downloaded.
      var centerHtml;
      if (hsUrl) {
        centerHtml =
          '<img class="ts-circle-center-img" src="' + esc(hsUrl) + '" alt="' + hsLabel +
          '" onerror="this.outerHTML=\'<span class=&quot;ts-circle-pct&quot;>' +
          (ind ? "&middot;&middot;&middot;" : Math.round(pct)) +
          '</span>\'">';
      } else {
        centerHtml = ind
          ? '<span class="ts-circle-dots">&middot;&middot;&middot;</span>'
          : '<span class="ts-circle-pct">' + Math.round(pct) + '</span>';
      }
      var lines = [];
      if (it.label) lines.push(String(it.label));
      if (it.download_name) lines.push(String(it.download_name));
      lines.push("Download" + (pct > 0 ? " · " + Math.round(pct) + "%" : ""));
      var tip = lines.join("\n");
      html += circleHtml({
        slot: "downloads",
        iconHtml: '<i class="fa-solid fa-download"></i>',
        pct: pct,
        indeterminate: ind,
        tooltip: tip,
        centerHtml: centerHtml,
      });
    }
    var extra = Math.max(0, Number(d.extra) || 0);
    html += bannerMoreHtml(extra, extra + " more active downloads");
    return html;
  }

  /* ── Sidebar-specific rendering ────────────────────────────────
   * The banner also lives in the sidebar footer (moved there by
   * app-shell.js). The default chip-row markup was designed for a
   * horizontal header strip and looks cramped when squeezed into a
   * ~200px-wide vertical slot. When we detect the banner is nested
   * inside `.ts-sidebar__activity-slot`, emit a stacked-card layout
   * instead: one card per active task, each with icon + one-word
   * label + segmented horizontal progress bar. */
  function _bannerIsInSidebar(el) {
    return !!(el && el.closest && el.closest(".ts-sidebar__activity-slot"));
  }

  function _sidebarNotifCardHtml(opts) {
    opts = opts || {};
    var state = opts.indeterminate ? "indeterminate" : (opts.state || "loading");
    var pct = Math.max(0, Math.min(100, Number(opts.pct) || 0));
    var label = esc(opts.label || "");
    if (['running','paused','locked'].includes(opts.taskState)) {
      label = '<i class="fa-solid fa-' + (opts.taskState === 'locked' ? 'lock' : opts.taskState === 'paused' ? 'pause' : 'play') + '" aria-label="' + (opts.taskState === 'locked' ? 'Locked' : opts.taskState === 'paused' ? 'Queued or paused' : 'Running') + '"></i> ' + label;
    }
    if (opts.progressText) label += ' · ' + esc(opts.progressText);
    var icon = opts.iconHtml || "";
    var section = opts.section || ({pipeline:'queue',sort_queue:'queue',library_index:'health',
      phash3:'health',health_scan:'health',favourites:'stars',favourites_sync:'stars',download:'downloads'})[opts.slot];
    var colours = {queue:'#f59e0b',health:'#10b981',stars:'#facc15',studios:'#38bdf8',
      downloads:'#22c55e',movies:'#2563eb',jav:'#bc002d',scenes:'#a78bfa',library:'#c084fc'};
    var colour = colours[section];
    if (colour) icon = '<i class="ts-nav-icon ts-nav-icon--' + section + '" style="background-color:currentColor" aria-hidden="true"></i>';
    var brandStyle = colour ? ' style="--bar-color:' + colour + ';--bar-glow:color-mix(in srgb,' + colour + ' 35%,transparent)"' : '';

    var tip = esc(opts.tooltip || opts.label || "");
    var dismiss = opts.dismissSlot != null
      ? ' data-finished-slot="' + esc(opts.dismissSlot) + '"'
      : opts.dismissId != null ? ' data-finished-id="' + esc(String(opts.dismissId)) + '" data-is-client="' + (opts.dismissClient ? '1' : '0') + '"' : '';
    var dismissHtml = dismiss ? '<button type="button" class="ts-notif-dismiss ts-bevel-off" aria-label="Dismiss alert" title="Dismiss"' + dismiss + '>×</button>' : '';
    // Card layout: icon column (spans both rows) + right column with
    // label on top and bar below. Grid keeps the icon centered
    // vertically across the full card height.
    return (
      '<div class="ts-sidebar-notif" data-slot="' + esc(opts.slot || "") + '"' +
      ' data-state="' + esc(state) + '" title="' + tip + '"' + brandStyle + '>' +
        '<div class="ts-sidebar-notif__icon' + (dismiss ? ' ts-sidebar-notif__icon--dismissible' : '') + '"><span class="ts-sidebar-notif__symbol">' + icon + '</span>' + dismissHtml + '</div>' +
        '<div class="ts-sidebar-notif__label">' + label + '</div>' +
        '<div class="ts-sidebar-notif__bar">' +
          '<span class="ts-sidebar-notif__bar-track" aria-hidden="true"></span>' +
          '<span class="ts-sidebar-notif__bar-fill"' +
            (state === "indeterminate"
              ? ''
              : ' style="width:' + Math.round(pct) + '%"') +
            ' aria-hidden="true"></span>' +
        '</div>' +
      '</div>'
    );
  }

  /* Persistence layer for finished tasks — the /health page's scan
   * buttons queue on the server, so tasks rarely run concurrently.
   * When a slot transitions from running → idle we hold its card as
   * "complete" (bar filled at 100%, still coloured green) for a few
   * seconds so the user visually sees each scan finish and stack up
   * next to earlier completions. */
  var _SIDEBAR_STICKY_MS = 30000;
  var _sidebarSticky = {};  // slot -> { until: ts, card: {...} }
  function _sidebarNoteRunning(slot, cardOpts) {
    _sidebarSticky[slot] = { running: true, opts: cardOpts, since: Date.now() };
  }
  function _sidebarNoteIdle(slot) {
    var s = _sidebarSticky[slot];
    if (!s) return;
    if (s.running) {
      // Just completed — clone the last-seen opts as a filled-green card.
      var doneOpts = Object.assign({}, s.opts || {}, {
        pct: 100,
        taskState: "complete",
        indeterminate: false,
        dismissSlot: slot,
        state: "loading",  // keep the loading (green) colour scheme
        tooltip: (s.opts && s.opts.tooltip ? s.opts.tooltip : (s.opts && s.opts.label) || "Complete") + " · done",
      });
      _sidebarSticky[slot] = {
        running: false,
        opts: doneOpts,
        until: Date.now() + _SIDEBAR_STICKY_MS,
      };
    } else if (s.until && s.until < Date.now()) {
      delete _sidebarSticky[slot];
    }
  }
  function _sidebarFlushExpired() {
    var now = Date.now();
    for (var k in _sidebarSticky) {
      var s = _sidebarSticky[k];
      if (s && !s.running && s.until && s.until < now) delete _sidebarSticky[k];
    }
  }

  function _filingJobCards(jobs, serverNow, databaseStatus, batch) {
    var total = Math.max(1, parseInt(batch?.pipeline_total, 10) || 1);
    var current = Math.min(total, Math.max(0, parseInt(batch?.pipeline_done, 10) || 0) + 1);
    var position = current + ' of ' + total;
    var now = Number(serverNow) > 0 ? Number(serverNow) * 1000 : Date.now();
    function retryDelay(time) {
      var seconds = Math.max(0, Math.ceil((time - now) / 1000));
      return Math.floor(seconds / 60) + 'm ' + (seconds % 60) + 's';
    }
    var seen = new Set();
    var cards = jobs.filter(function (job) {
      if (!job.file_id || seen.has(job.file_id)) return false;
      seen.add(job.file_id);
      return true;
    }).map(function (job) {
      var paused = job.state === 'pending';
      var filing = /filing|moving|writing/i.test(job.phase || '');
      var retry = Number(job.available_at) * 1000;
      var reason = job.error || 'Waiting for database';
      if (paused && /cooldown|cooling down|rate.limit|provider blocked/i.test(reason)) {
        var providers = (databaseStatus || []).filter(function (provider) {
          return reason.toLowerCase().includes(provider.id);
        });
        var cooling = providers.filter(function (provider) { return provider.state === 'cooldown' && provider.seconds > 0; });
        if (cooling.length) {
          retry = now + Math.max(...cooling.map(function (provider) { return provider.seconds; })) * 1000;
          reason = cooling.map(function (provider) { return provider.name + ': database access cooldown'; }).join('; ');
        } else if (providers.length && providers.every(function (provider) { return provider.state === 'ok'; })) {
          reason = providers.map(function (provider) { return provider.name + ': available; job queued for retry'; }).join('; ');
        } else if (!retry || retry <= now) {
          reason = 'Previous attempt: ' + reason + '. Awaiting retry; this is not a current database status.';
        }
      }
      var details = [paused ? '' : 'File ' + position, job.filename, job.phase, paused ? reason : job.error].filter(Boolean);
      if (paused) details.push(retry > now
        ? 'Retry in ' + retryDelay(retry) : 'Waiting to retry');
      return {slot:'filing:' + job.file_id, section:'queue',
        label:paused || filing ? 'Filing' : 'Matching',
        taskState:paused ? 'paused' : 'running',
        progressText:paused ? '' : position,
        indeterminate:false, pct:paused ? 0 : current / total * 100,
        iconHtml:'<i class="fa-solid fa-list-check"></i>',
        pauseReason:reason, retryAt:retry,
        tooltip:details.join(' · ')};
    });
    var paused = cards.filter(function (card) { return card.taskState === 'paused'; });
    var active = cards.filter(function (card) { return card.taskState !== 'paused'; });
    if (paused.length) {
      var reasons = [...new Set(paused.map(function (card) {
        return card.pauseReason.replace(/Provider blocked by Cloudflare; cooling down/gi, 'database access cooldown')
          .replace(/^Movie lookup incomplete:\s*/i, '');
      }))];
      var due = paused.filter(function (card) { return !card.retryAt || card.retryAt <= now; }).length;
      var future = paused.map(function (card) { return card.retryAt; }).filter(function (time) { return time > now; });
      var summary = [paused.length + ' file(s) waiting to file', ...reasons.slice(0, 3)];
      if (reasons.length > 3) summary.push('And ' + (reasons.length - 3) + ' other wait reasons');
      if (due) summary.push(due + ' ready for retry');
      if (future.length) summary.push('Next retry in ' + retryDelay(Math.min(...future)));
      active.push({slot:'filing:paused', section:'queue',
        label:'Filing', taskState:'paused', indeterminate:false, pct:0,
        iconHtml:'<span class="ts-sidebar-notif__count">' + paused.length + '</span>',
        tooltip:summary.join('\n')});
    }
    return active;
  }

  function _renderSidebarStack(data) {
    var ix = (data && data.library_index) || {};
    var p3 = (data && data.phash3) || {};
    var fav = (data && data.favourites_index) || {};
    var dl = (data && data.downloads) || {};
    _sidebarFlushExpired();
    var cards = [];
    var filingJobs = _filingJobCards(data?.filing_jobs || [], data?.server_time, data?.database_status, data?.running ? data : null);
    filingJobs.forEach(function (job) { cards.push(_sidebarNotifCardHtml(job)); });
    // These per-file jobs supersede the old aggregate views of the same work.
    if (filingJobs.length) {
      delete _sidebarSticky.pipeline;
      delete _sidebarSticky.sort_queue;
    }
    var deleting = new Set([...(data?.deleting || []), ..._localDeletions]);
    deleting.forEach(function (filename) {
      cards.push(_sidebarNotifCardHtml({slot:'deleting:' + filename, label:'Deleting',
        section:'queue', indeterminate:true, tooltip:'Deleting: ' + filename}));
    });

    function _emit(slot, opts) {
      opts.taskState = opts.taskState || 'running';
      _sidebarNoteRunning(slot, opts);
      cards.push(_sidebarNotifCardHtml(opts));
    }
    if (!filingJobs.length && data && data.running) {
      var total = Math.max(0, parseInt(data.pipeline_total, 10) || 0);
      var done = Math.max(0, parseInt(data.pipeline_done, 10) || 0);
      _emit("pipeline", {
        slot: "pipeline",
        label: "Pipeline",
        iconHtml: '<i class="fa-solid fa-magnifying-glass"></i>',
        pct: total > 0 ? (Math.min(done + 1, total) / total) * 100 : 0,
        progressText: total > 0 ? Math.min(done + 1, total) + " of " + total : "",
        indeterminate: total <= 0,
        tooltip: (data.pipeline_phase || (total > 0 ? "Matching" : "Preparing files")) + (total > 0 ? " · File " + fmtCount(Math.min(done + 1, total)) + " of " + fmtCount(total) : "") + (data.current_file ? " · " + healthBasename(data.current_file) : ""),
      });
    } else {
      _sidebarNoteIdle("pipeline");
    }
    // Manual-action queue (bulk sort, manual file, vice fling, IAFD
    // bulk — anything routed through _manual_action_enqueue). The
    // icon slot renders the live remaining count instead of the usual
    // FontAwesome glyph, so the user sees the batch counting down
    // from the peak as the worker drains it. The label shows the
    // currently-filing performer/studio name (falls back to "Sort"
    // if the row didn't set one).
    var mq = (data && data.manual_queue) || {};
    var mqRemaining = Math.max(0, parseInt(mq.remaining, 10) || 0);
    var mqPeak      = Math.max(mqRemaining, parseInt(mq.peak, 10) || 0);
    if (!filingJobs.length && mqRemaining > 0 && mqPeak > 0) {
      var mqDone = Math.max(0, mqPeak - mqRemaining);
      var mqCur  = healthBasename(mq.current || "");
      var mqDisplay = String(mq.current_display || "").trim();
      var mqLabel = mqDisplay || "Sort";
      _emit("sort_queue", {
        slot: "sort_queue",
        taskState: mq.locked ? "locked" : mq.current ? "running" : data.running ? "locked" : "paused",
        label: mqLabel,
        // The count IS the icon — square badge that shrinks each
        // time an item finishes and clears the queue.
        iconHtml: '<span class="ts-sidebar-notif__count" aria-hidden="true">' + esc(String(mqRemaining)) + '</span>',
        pct: (mqDone / mqPeak) * 100,
        indeterminate: false,
        tooltip: (mqDisplay ? mqDisplay + " · " : "Sort queue · ") + fmtCount(mqDone) + " / " + fmtCount(mqPeak) + (mqCur ? " · " + mqCur : ""),
      });
    } else {
      _sidebarNoteIdle("sort_queue");
    }
    if (ix.running) {
      var ixTotal = Math.max(0, ix.total || 0);
      var ixDone = Math.max(0, ix.done || 0);
      _emit("library_index", {
        slot: "library_index",
        label: ix.phase === "stageWalk" ? "Scanning" : "Indexing",
        iconHtml: '<i class="fa-solid fa-ticket"></i>',
        pct: !ix.indeterminate && ixTotal > 0 ? (ixDone / ixTotal) * 100 : 0,
        indeterminate: !!ix.indeterminate,
        tooltip: (ix.phase === "stageWalk" ? "Scanning" : "Indexing") + " · " +
                 (ixTotal > 0 ? fmtCount(ixDone) + " / " + fmtCount(ixTotal) : fmtCount(ixDone)),
      });
    } else {
      _sidebarNoteIdle("library_index");
    }
    if (p3.running) {
      var p3Total = Math.max(0, p3.total || 0);
      var p3Done = Math.max(0, p3.done || 0);
      _emit("phash3", {
        slot: "phash3",
        label: "Phash",
        iconHtml: '<i class="fa-solid fa-fingerprint"></i>',
        pct: p3Total > 0 ? (p3Done / p3Total) * 100 : 0,
        indeterminate: p3Total <= 0,
        tooltip: "Phash · " + (p3Total > 0 ? fmtCount(p3Done) + " / " + fmtCount(p3Total) : fmtCount(p3Done)),
      });
    } else {
      _sidebarNoteIdle("phash3");
    }
    if (fav.running) {
      var fT = Math.max(0, parseInt(fav.total, 10) || 0);
      var fD = Math.max(0, parseInt(fav.done, 10) || 0);
      var favLabel = favouritesSlotLabel(fav);
      _emit("favourites", {
        slot: "favourites",
        label: favLabel,
        iconHtml: '<span class="fav-lips"></span>',
        pct: fT > 0 ? (fD / fT) * 100 : 0,
        indeterminate: fT <= 0,
        tooltip: favLabel + " · " + favouritesCenterLabel(fav) + " · " +
                 (fT > 0 ? fmtCount(fD) + " / " + fmtCount(fT) : fmtCount(fD)),
      });
    } else {
      _sidebarNoteIdle("favourites");
    }
    if (typeof window !== "undefined" && window.__tsHealthScanning) {
      _emit("health_scan", {
        slot: "health_scan",
        label: "Health",
        iconHtml: '<i class="fa-solid fa-heart-pulse"></i>',
        indeterminate: true,
        tooltip: "Scanning library",
      });
    } else {
      _sidebarNoteIdle("health_scan");
    }

    var sync = (data && data.favourites_sync) || {};
    if (sync.running) {
      cards.push(_sidebarNotifCardHtml({
        slot: "favourites_sync", taskState: "running", label: "Favourites sync",
        iconHtml: '<i class="fa-solid fa-arrows-rotate"></i>',
        indeterminate: true,
        tooltip: "Syncing " + (sync.source || "databases") + " · " + (sync.done || 0) + " / " + (sync.total || 0) + " databases complete",
      }));
    }

    // Emit still-visible "completed" cards from slots that finished in
    // the last few seconds. Renders alongside currently-running cards
    // so the user sees the whole batch stack up as scans finish.
    for (var stickyKey in _sidebarSticky) {
      var st = _sidebarSticky[stickyKey];
      if (st && !st.running) cards.push(_sidebarNotifCardHtml(st.opts));
    }
    if (dl && dl.count && Array.isArray(dl.items)) {
      for (var di = 0; di < dl.items.length; di++) {
        var it = dl.items[di] || {};
        var itPct = Math.max(0, Math.min(100, Number(it.pct) || 0));
        var hs = it.headshot_url || "";
        var icon = hs
          ? '<img class="ts-sidebar-notif__headshot" src="' + esc(hs) + '" alt="">'
          : '<i class="fa-solid fa-download"></i>';
        cards.push(_sidebarNotifCardHtml({
          slot: "download",
          taskState: "running",
          label: String(it.label || "Download") || "Download",
          iconHtml: icon,
          pct: itPct,
          indeterminate: itPct <= 0,
          tooltip: it.label || "Download",
        }));
      }
    }

    // Persistent notifications from the server + toast alerts pushed
    // by the client. In chip-row mode these render as coloured dots
    // beside the progress circles; in sidebar mode they get their own
    // full card each — one-word "kind" label, kind-coloured bar
    // sitting at 100% (informational, not a progress meter).
    pruneClientAlerts();
    var serverNotes = (data && data.notifications) || [];
    var clientNotes = _clientAlerts.map(function (a) {
      return { id: a.id, message: a.message, kind: a.kind, _client: true };
    });
    var allNotes = serverNotes.concat(clientNotes);
    for (var ni = 0; ni < allNotes.length; ni++) {
      var n = allNotes[ni];
      var kind = String(n.kind || "info").toLowerCase();
      var state = kind === "error" ? "error" : "loading";
      var kindLabel;
      if (kind === "error") kindLabel = "Error";
      else if (kind === "success") kindLabel = "Done";
      else if (kind === "library") kindLabel = "Library";
      else if (kind === "pipeline") kindLabel = "Pipeline";
      else kindLabel = "Info";
      cards.push(_sidebarNotifCardHtml({
        slot: "notification",
        section: ({pipeline:"queue",library:"library",download:"downloads",health:"health",performer:"stars",studio:"studios"})[kind],
        label: kindLabel,
        iconHtml: kindIconHtml(kind),
        pct: 100,
        indeterminate: false,
        state: state,
        tooltip: n.message || kindLabel,
        dismissId: n.id,
        dismissClient: !!n._client,
      }));
    }
    return cards.join("");
  }

  function render(data) {
    var el = document.getElementById("tsActivityBanner");
    if (!el) return;
    data = Object.assign({}, data || {}, {notifications: ((data && data.notifications) || []).filter(function (n) {return !_dismissedServerIds.has(Number(n.id));})});
    var activeIds = new Set(data.notifications.map(function (n) {return String(n.id);}));
    Object.keys(_dismissTimers).forEach(function (id) {if (!activeIds.has(id)) clearDismissTimer(id);});
    data.notifications.forEach(function (n) {scheduleAutoDismiss(n.id);});

    var ix = (data && data.library_index) || {};
    var p3 = (data && data.phash3) || {};
    var fav = (data && data.favourites_index) || {};
    var dl = (data && data.downloads) || {};

    // Sidebar host: emit stacked cards with a horizontal progress bar
    // each, no chip row / +N overflow. Applies whenever the banner is
    // rendered inside `.ts-sidebar__activity-slot`.
    if (_bannerIsInSidebar(el)) {
      // Demo mode active — leave whatever tsShowSidebarDemo() painted
      // in place so the user can eyeball the stack without the poll
      // wiping it every 2s. Cleared by tsHideSidebarDemo().
      if (window.__tsSidebarDemoActive) return;
      if (!document.getElementById('ts-notif-dismiss-style')) {
        var style = document.createElement('style');
        style.id = 'ts-notif-dismiss-style';
        style.textContent = '.ts-sidebar-notif__icon--dismissible{position:relative}.ts-sidebar-notif__symbol{display:inline-flex;align-items:center;justify-content:center}.ts-notif-dismiss{position:absolute;inset:0;z-index:2;border:0;padding:0;background:transparent;color:inherit;width:100%;height:100%;font:30px/1 sans-serif;cursor:pointer;opacity:0}.ts-sidebar-notif:hover .ts-notif-dismiss,.ts-sidebar-notif:focus-within .ts-notif-dismiss{opacity:1}.ts-sidebar-notif:hover .ts-sidebar-notif__icon--dismissible .ts-sidebar-notif__symbol,.ts-sidebar-notif:focus-within .ts-sidebar-notif__icon--dismissible .ts-sidebar-notif__symbol{opacity:0}.ts-notif-dismiss:focus-visible{outline:2px solid currentColor;border-radius:4px}@media(hover:none){.ts-notif-dismiss{opacity:1}.ts-sidebar-notif__icon--dismissible .ts-sidebar-notif__symbol{opacity:0}}';
        document.head.appendChild(style);
      }
      var stackHtml = _renderSidebarStack(data);
      el.innerHTML = stackHtml
        ? '<div class="ts-sidebar-notif-stack">' + stackHtml + '</div>'
        : "";
      el.querySelectorAll('.ts-notif-dismiss').forEach(function (btn) {
        btn.addEventListener('click', function (event) {
          event.stopPropagation();
          var slot = btn.getAttribute('data-finished-slot');
          if (slot != null) {
            if (_sidebarSticky[slot] && !_sidebarSticky[slot].running) delete _sidebarSticky[slot];
            render(data);
          } else if (btn.getAttribute('data-is-client') === '1') {
            dismissClientAlert(btn.getAttribute('data-finished-id'));
            tick();
          } else {
            dismissServerNotification(btn.getAttribute('data-finished-id'));
          }
        });
      });
      if (typeof window.syncCenterLogoVisibility === "function") {
        window.syncCenterLogoVisibility();
      }
      return;
    }

    // Lowest priority = rendered last so it gets collapsed first when
    // the activity row runs out of width. Downloads circle only appears
    // when there are active items; pipeline / library-index / phash /
    // favourites all beat it when several tasks run at once.
    var circlesHtml = "";
    circlesHtml += circlePipeline(data || {});
    circlesHtml += circleLibraryIndex(ix);
    circlesHtml += circlePhash3(p3);
    circlesHtml += circleFavourites(fav);
    circlesHtml += circleHealthScan();
    circlesHtml += circleDownloads(dl);

    // Notifications render as round icon buttons alongside the progress
    // circles, same size for visual consistency. Render every one — the
    // width-based overflow pass below picks which to fold into a +N
    // popover, so we no longer summarise prematurely when the header
    // actually has room.
    pruneClientAlerts();
    var serverNotes = (data && data.notifications) || [];
    var clientNotes = _clientAlerts.map(function (a) {
      return {
        id: a.id,
        message: a.message,
        kind: a.kind,
        _client: true,
        onAction: a.onAction,
      };
    });
    var allNotes = serverNotes.concat(clientNotes);

    var notesHtml = "";
    for (var i = 0; i < allNotes.length; i++) {
      var n = allNotes[i];
      var id = n.id;
      var kc = kindClass(n.kind);
      var msgAttr = esc(n.message || "");
      var tip = msgAttr + (n.onAction ? " (click to act)" : " (click to dismiss)");
      if (n._client) {
        notesHtml +=
          '<button type="button" class="ts-banner-dot ' + kc + '"' +
          ' data-client-alert-id="' + esc(String(id)) + '"' +
          ' title="' + tip + '"' +
          ' aria-label="' + msgAttr + '">' +
          kindIconHtml(n.kind) +
          "</button>";
      } else {
        notesHtml +=
          '<button type="button" class="ts-banner-dot ' + kc + '"' +
          ' data-notification-id="' + esc(String(id)) + '"' +
          ' data-dismiss-id="' + esc(String(id)) + '"' +
          ' title="' + tip + '"' +
          ' aria-label="' + msgAttr + '">' +
          kindIconHtml(n.kind) +
          "</button>";
      }
    }

    var rowHtml = circlesHtml + notesHtml;
    el.innerHTML = rowHtml
      ? '<div class="ts-progress-circles">' + rowHtml + "</div>"
      : "";

    for (var j = 0; j < allNotes.length; j++) {
      var vn = allNotes[j];
      if (!vn._client && vn.id != null) scheduleAutoDismiss(vn.id);
    }

    el.querySelectorAll("[data-dismiss-id]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        dismissServerNotification(btn.getAttribute("data-dismiss-id"));
      });
    });

    el.querySelectorAll("[data-client-alert-id]").forEach(function (btn) {
      btn.addEventListener("click", function () {
        var cid = btn.getAttribute("data-client-alert-id");
        var alert = _clientAlerts.find(function (a) {
          return a.id === cid;
        });
        if (alert && alert.onAction) {
          try {
            alert.onAction();
          } catch (e) {}
        }
        dismissClientAlert(cid);
      });
    });

    // Width-based overflow: hide trailing chips when they don't fit, and
    // surface them via a +N popover. Runs after innerHTML is in the DOM
    // so we can measure scrollWidth on the actual rendered chips.
    requestAnimationFrame(function () { applyDynamicOverflow(el); });

    if (typeof window.syncCenterLogoVisibility === "function") {
      window.syncCenterLogoVisibility();
    }
  }

  function _bannerMoreChipHtml(count, title) {
    var n = Math.max(0, parseInt(count, 10) || 0);
    if (n < 1) return "";
    var tip = String(title || n + " more");
    var stack = n >= 3 ? " ts-banner-dot-more--stack" : "";
    return (
      '<button type="button" class="ts-banner-dot-more' + stack + '" data-banner-more="1"' +
      ' title="' + esc(tip) + '" aria-label="' + esc(tip) + '" aria-expanded="false">' +
      '<span class="ts-banner-dot-more__count" aria-hidden="true">+' + esc(String(n)) + "</span>" +
      "</button>"
    );
  }

  /** After every render, measure the chip row; if it overflows, swap
   * trailing chips for a clickable "+N" overflow chip that opens a
   * popover listing them. Re-runs on container resize.
   *
   * Skipped when the banner is mounted in the sidebar footer — the
   * sidebar stacks chips vertically with its own scroll container, so
   * width-based collapse doesn't apply and would just hide chips
   * unnecessarily. */
  function applyDynamicOverflow(rootEl) {
    if (rootEl && rootEl.closest && rootEl.closest(".ts-sidebar__activity-slot")) {
      closeBannerMorePopover();
      return;
    }
    var row = rootEl.querySelector(".ts-progress-circles");
    if (!row) {
      closeBannerMorePopover();
      return;
    }
    var avail = row.clientWidth;
    // No reliable width yet (display:none ancestor, pre-layout). Cap by
    // count so we still emit a sensible row.
    if (avail <= 0) {
      var chips = row.querySelectorAll(".ts-circle, .ts-banner-dot");
      if (chips.length > FALLBACK_MAX_VISIBLE) {
        for (var k = FALLBACK_MAX_VISIBLE; k < chips.length; k++) {
          chips[k].setAttribute("data-overflow-hidden", "1");
          chips[k].style.display = "none";
        }
        row.insertAdjacentHTML(
          "beforeend",
          _bannerMoreChipHtml(chips.length - FALLBACK_MAX_VISIBLE,
                              (chips.length - FALLBACK_MAX_VISIBLE) + " hidden activity items")
        );
        _wireBannerMoreChip(row);
      }
      return;
    }

    // Clear any previous overflow state from this render pass (re-show
    // hidden chips, drop the prior +N chip).
    row.querySelectorAll(".ts-banner-dot-more").forEach(function (b) { b.remove(); });
    row.querySelectorAll("[data-overflow-hidden]").forEach(function (b) {
      b.removeAttribute("data-overflow-hidden");
      b.style.display = "";
    });

    if (row.scrollWidth <= avail) {
      closeBannerMorePopover();
      return;
    }
    var allChips = Array.from(row.querySelectorAll(".ts-circle, .ts-banner-dot"));
    var hidden = 0;
    // Hide trailing chips one at a time and re-measure until we fit. Add
    // a placeholder +N chip first so its footprint is included in the
    // fit check (otherwise we'd hide one too few and re-overflow once
    // the chip is inserted).
    var placeholder = document.createElement("button");
    placeholder.type = "button";
    placeholder.className = "ts-banner-dot-more";
    placeholder.setAttribute("data-banner-more-placeholder", "1");
    placeholder.style.visibility = "hidden";
    placeholder.textContent = "+9";
    row.appendChild(placeholder);
    for (var idx = allChips.length - 1; idx >= 0; idx--) {
      if (row.scrollWidth <= avail) break;
      allChips[idx].setAttribute("data-overflow-hidden", "1");
      allChips[idx].style.display = "none";
      hidden++;
    }
    placeholder.remove();
    if (hidden === 0) {
      closeBannerMorePopover();
      return;
    }
    row.insertAdjacentHTML(
      "beforeend",
      _bannerMoreChipHtml(hidden, hidden + " more — click to view")
    );
    _wireBannerMoreChip(row);
  }

  function _wireBannerMoreChip(row) {
    var btn = row.querySelector(".ts-banner-dot-more[data-banner-more]");
    if (!btn) return;
    btn.addEventListener("click", function (e) {
      e.stopPropagation();
      toggleBannerMorePopover(btn, row);
    });
  }

  var _bannerMorePopover = null;
  var _bannerMoreOutsideHandler = null;

  function closeBannerMorePopover() {
    if (_bannerMorePopover) {
      _bannerMorePopover.remove();
      _bannerMorePopover = null;
    }
    if (_bannerMoreOutsideHandler) {
      document.removeEventListener("mousedown", _bannerMoreOutsideHandler, true);
      window.removeEventListener("resize", _bannerMoreOutsideHandler);
      _bannerMoreOutsideHandler = null;
    }
    var openBtn = document.querySelector(".ts-banner-dot-more[aria-expanded='true']");
    if (openBtn) openBtn.setAttribute("aria-expanded", "false");
  }

  function toggleBannerMorePopover(btn, row) {
    if (_bannerMorePopover) {
      closeBannerMorePopover();
      return;
    }
    var hiddenChips = row.querySelectorAll("[data-overflow-hidden]");
    if (!hiddenChips.length) return;
    var pop = document.createElement("div");
    pop.className = "ts-banner-more-popover";
    pop.setAttribute("role", "dialog");
    pop.setAttribute("aria-label", "Hidden activity");
    var rows = [];
    hiddenChips.forEach(function (chip) {
      rows.push(_bannerMoreRowFromChip(chip));
    });
    pop.innerHTML = rows.join("");
    document.body.appendChild(pop);

    // Anchor below the +N chip; flip above if it would clip the viewport.
    var r = btn.getBoundingClientRect();
    var top = r.bottom + 8;
    var maxH = Math.min(window.innerHeight * 0.6, 480);
    if (top + maxH > window.innerHeight - 8) {
      top = Math.max(8, r.top - maxH - 8);
    }
    var left = Math.max(8, Math.min(window.innerWidth - 8 - 360, r.left - 130));
    pop.style.top = top + "px";
    pop.style.left = left + "px";
    btn.setAttribute("aria-expanded", "true");
    _bannerMorePopover = pop;

    pop.querySelectorAll("[data-pop-dismiss-id]").forEach(function (xbtn) {
      xbtn.addEventListener("click", function (ev) {
        ev.stopPropagation();
        var did = xbtn.getAttribute("data-pop-dismiss-id");
        var nid = parseInt(did, 10);
        clearDismissTimer(nid);
        fetch("/api/activity/notifications/dismiss", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ id: nid }),
        }).then(function () { closeBannerMorePopover(); tick(); });
      });
    });
    pop.querySelectorAll("[data-pop-client-id]").forEach(function (xbtn) {
      xbtn.addEventListener("click", function (ev) {
        ev.stopPropagation();
        var cid = xbtn.getAttribute("data-pop-client-id");
        dismissClientAlert(cid);
        closeBannerMorePopover();
      });
    });

    _bannerMoreOutsideHandler = function (ev) {
      if (ev && ev.type === "mousedown") {
        if (pop.contains(ev.target) || btn.contains(ev.target)) return;
      }
      closeBannerMorePopover();
    };
    document.addEventListener("mousedown", _bannerMoreOutsideHandler, true);
    window.addEventListener("resize", _bannerMoreOutsideHandler);
  }

  function _bannerMoreRowFromChip(chip) {
    var notifId = chip.getAttribute("data-notification-id") || "";
    var clientId = chip.getAttribute("data-client-alert-id") || "";
    var label = chip.getAttribute("aria-label") || chip.getAttribute("title") || "";
    // The progress circles store their tooltip via `title=` on the
    // .ts-circle wrapper itself, but the .ts-banner-dot stores its
    // human-readable copy in aria-label. Strip the "(click to ...)" hint
    // we appended for the inline tooltip; the popover row already shows
    // a real dismiss button.
    label = label.replace(/\s*\(click to (?:act|dismiss)\)\s*$/i, "");
    // Reuse the chip's own icon HTML so the popover row mirrors the
    // visual style — covers headshot images, font-awesome glyphs, the
    // favourites lips, etc. without us re-deriving the kind here.
    var iconSrc = chip.querySelector(".ts-circle-icon, i, span.fav-lips");
    var iconHtml = iconSrc ? iconSrc.outerHTML : '<i class="fa-solid fa-circle-info"></i>';
    // For circles, also peek at the centre element so the popover row
    // can echo the progress percent / headshot.
    var centerImg = chip.querySelector(".ts-circle-center-img");
    if (centerImg) iconHtml = centerImg.outerHTML;
    var kindMatch = (chip.className.match(/ts-banner-(error|success|library|pipeline)/) || [, ""])[1];
    var kindCls = kindMatch ? " ts-banner-" + kindMatch : "";
    var actionHtml = "";
    if (notifId) {
      actionHtml = '<button type="button" class="ts-banner-more-row__dismiss" data-pop-dismiss-id="' +
        esc(notifId) + '" title="Dismiss" aria-label="Dismiss">' +
        '<i class="fa-solid fa-xmark" aria-hidden="true"></i></button>';
    } else if (clientId) {
      actionHtml = '<button type="button" class="ts-banner-more-row__dismiss" data-pop-client-id="' +
        esc(clientId) + '" title="Dismiss" aria-label="Dismiss">' +
        '<i class="fa-solid fa-xmark" aria-hidden="true"></i></button>';
    }
    return (
      '<div class="ts-banner-more-row' + kindCls + '">' +
      '<span class="ts-banner-more-row__icon">' + iconHtml + "</span>" +
      '<span class="ts-banner-more-row__text">' + esc(label) + "</span>" +
      actionHtml +
      "</div>"
    );
  }

  //: Track the highest-seen notification id between ticks so each
  //: notification flashes the global status bar exactly once. Also
  //: remembers whether the pipeline was running on the previous tick
  //: so the "just-finished" success pulse can fire on the falling
  //: edge of ``running`` rather than once per poll.
  var _lastSeenNotifId = 0;
  var _prevWasRunning = false;
  var _lastFinishedAt = 0;
  var _initialPollDone = false;

  function _updateGlobalStatusBar(data) {
    if (typeof window.__tsSetStatusBar !== "function") return;
    //: Anything actively in flight (filing pipeline, library index,
    //: phash3 rescan, favourites index, active download) is enough
    //: to flip the bar to ``running``.
    var running =
      !!(data && data.running) ||
      !!(data && data.library_index && data.library_index.running) ||
      !!(data && data.phash3 && data.phash3.running) ||
      !!(data && data.favourites_index && data.favourites_index.running);
    if (!running && data && Array.isArray(data.downloads)) {
      for (var i = 0; i < data.downloads.length; i++) {
        var d = data.downloads[i] || {};
        if (d.running || (d.percent > 0 && d.percent < 100)) { running = true; break; }
      }
    }

    //: Base state: ``running`` (active work) > ``paused`` (recent
    //: work just completed) > ``idle`` (cold).
    //: ``paused`` is a transient resting state — sits in muted purple
    //: for ~30 seconds after work stops, then drops to idle blue.
    var baseState;
    if (running) {
      baseState = "running";
      _lastFinishedAt = 0;
    } else {
      if (_prevWasRunning) _lastFinishedAt = Date.now();
      var sinceFinish = _lastFinishedAt ? (Date.now() - _lastFinishedAt) : Infinity;
      baseState = sinceFinish < 30000 ? "paused" : "idle";
    }
    window.__tsSetStatusBar(baseState);

    //: Falling edge of ``running`` — fire a success pulse so the user
    //: gets a clean "✓ done" cue even if no success notification was
    //: emitted. Skipped on the initial poll when we don't know the
    //: prior state.
    if (_prevWasRunning && !running && _initialPollDone) {
      window.__tsSetStatusBar("success");
    }
    _prevWasRunning = running;
    _initialPollDone = true;

    //: Notification-driven flashes (error / warning / success). One
    //: flash per new notification, prioritising error > warning >
    //: success so a tick that surfaces multiple kinds picks the
    //: most attention-worthy.
    var notes = (data && data.notifications) || [];
    var maxId = _lastSeenNotifId;
    var sawNewError = false;
    var sawNewWarning = false;
    var sawNewSuccess = false;
    for (var j = 0; j < notes.length; j++) {
      var n = notes[j] || {};
      var nid = +n.id || 0;
      if (nid > maxId) maxId = nid;
      if (nid <= _lastSeenNotifId) continue;
      var kind = (n.kind || n.severity || n.level || "").toLowerCase();
      if (kind === "error" || kind === "danger") sawNewError = true;
      else if (kind === "warning" || kind === "warn") sawNewWarning = true;
      else if (kind === "success" || kind === "ok") sawNewSuccess = true;
    }
    _lastSeenNotifId = maxId;
    if (sawNewError) window.__tsSetStatusBar("error");
    else if (sawNewWarning) window.__tsSetStatusBar("warning");
    else if (sawNewSuccess) window.__tsSetStatusBar("success");
  }

  /** True when the last banner payload contains any in-flight progress
   * source (pipeline, library index, phash, favourites enrich,
   * downloads, etc.). Drives the adaptive poll cadence — when nothing
   * is running we drop to a 15 s heartbeat so idle queues stop firing
   * a request every 2 s. */
  function _bannerBusy(d) {
    if (!d) return false;
    if (d.pipeline && d.pipeline.running) return true;
    if (d.library_index && d.library_index.running) return true;
    if (d.phash3 && d.phash3.running) return true;
    if (d.favourites && d.favourites.running) return true;
    if (d.downloads && Array.isArray(d.downloads.items) && d.downloads.items.length) return true;
    if (Array.isArray(d.filing_now) && d.filing_now.length) return true;
    if (d.manual_queue && (d.manual_queue.remaining || 0) > 0) return true;
    return false;
  }

  // Notify subscribers (currently queue.html) which filenames are
  // actively being copied to their destination — so the queue row can
  // shimmer for the duration. Comparison against the previous set
  // avoids redundant DOM writes on every tick.
  var _lastFilingNowKey = "";
  function _broadcastFilingNow(filingNow) {
    var list = Array.isArray(filingNow) ? filingNow : [];
    var key = list.slice().sort().join("\n");
    if (key === _lastFilingNowKey) return;
    _lastFilingNowKey = key;
    try {
      window.dispatchEvent(new CustomEvent("ts:filing-now", {
        detail: { filenames: list }
      }));
    } catch (_) {}
  }

  var databaseStatuses = [];
  var databaseStatusAt = 0;
  var databaseStatusTimer = null;
  var databaseCooldownTotals = {};

  function updateDatabaseStatus(rows) {
    databaseStatuses = Array.isArray(rows) ? rows : [];
    databaseStatusAt = performance.now();
    databaseStatuses.forEach(function (row) {
      databaseCooldownTotals[row.id] = row.state === 'cooldown'
        ? Math.max(Number(row.duration) || 0, Number(row.seconds) || 0, databaseCooldownTotals[row.id] || 0) : 0;
    });
    renderDatabaseStatus();
  }

  function renderDatabaseStatus() {
    var host = document.getElementById('tsDatabaseStatus');
    if (!host) return;
    var websites = { stashdb: 'https://stashdb.org/', tpdb: 'https://theporndb.net/', fansdb: 'https://fansdb.cc/', javstash: 'https://javstash.org/' };
    var elapsed = Math.max(0, (performance.now() - databaseStatusAt) / 1000);
    host.hidden = !databaseStatuses.length;
    host.innerHTML = databaseStatuses.filter(function (row) {
      return ['stashdb', 'tpdb', 'fansdb', 'javstash'].includes(row.id);
    }).map(function (row) {
      var seconds = Math.max(0, Math.ceil((Number(row.seconds) || 0) - elapsed));
      var state = elapsed > 90 ? 'unknown' : row.state;
      var detail = elapsed > 90 ? 'Status updates unavailable' : row.detail;
      var progress = 1;
      if (state === 'cooldown' && seconds > 0) {
        var label = Math.floor(seconds / 60) + ':' + String(seconds % 60).padStart(2, '0');
        progress = Math.min(1, seconds / Math.max(1, databaseCooldownTotals[row.id] || seconds));
        detail = 'Cooldown: ' + label + ' remaining';
      } else {
        if (state === 'cooldown') { state = 'unknown'; detail = 'Cooldown ended; awaiting next request'; }

      }
      var indicator = '<span class="ts-db-status__ring" aria-hidden="true" style="--remaining:' + (progress * 360) + 'deg"><span></span></span>';
      var statusLabel = state === 'ok' ? 'Operational' : state === 'error' ? 'Offline / request failed' : state === 'cooldown' ? 'Degraded' : 'Not verified';
      detail = statusLabel + ' — ' + detail;
      // Labels and details originate in the credential-free status API, never provider responses.
      var title = String(row.name + ': ' + detail).replace(/&/g, '&amp;').replace(/"/g, '&quot;').replace(/</g, '&lt;');
      return '<a class="ts-db-status__item ts-db-status__item--' + state + '" href="' + websites[row.id] + '" target="_blank" rel="noopener noreferrer" aria-label="Open ' + title + ' (new tab)" title="' + title + '"><img src="/static/logos/' + row.id + '.webp" alt="" aria-hidden="true">' + indicator + '</a>';
    }).join('');
  }

  var tickPending = false;
  function tick() {
    if (tickPending) return;
    tickPending = true;
    fetch("/api/activity/banner", { cache: "no-store", signal: AbortSignal.timeout(10000) })
      .then(function (r) {
        if (!r.ok) throw new Error('Status request failed');
        return r.json();
      })
      .then(function (data) {
        _lastBannerData = data || {};
        updateDatabaseStatus(_lastBannerData.database_status);
        render(_lastBannerData);
        _updateGlobalStatusBar(_lastBannerData);
        _broadcastFilingNow(_lastBannerData.filing_now);
        _maybeAdaptInterval(_bannerBusy(_lastBannerData));
      })
      .catch(function () {})
      .finally(function () { tickPending = false; });
  }

  window.TsActivity = {
    refresh: tick,
    setDeleting: function (filename, active) {
      if (active) _localDeletions.add(filename);
      else {
        _localDeletions.delete(filename);
        if (_lastBannerData) _lastBannerData.deleting = (_lastBannerData.deleting || []).filter(function (name) { return name !== filename; });
      }
      render(_lastBannerData || {});
      tick();
    },
    /** Optional: /health page sets while NFO scan runs */
    setHealthScanning: function (v) {
      if (typeof window !== "undefined") window.__tsHealthScanning = !!v;
      tick();
    },
    /** Client alert (header dot). Used by window.toast. */
    pushAlert: pushAlert,
    /** @deprecated use pushAlert */
    pushLocal: function (message, kind) {
      pushAlert(message, { kind: kind });
    },
  };

  /* Diagnostic: paint N fake sidebar cards + block the poll from
   * overwriting them until tsHideSidebarDemo() clears the flag.
   * Call in DevTools:
   *    tsShowSidebarDemo()   // 4 cards, sticky
   *    tsShowSidebarDemo(6)  // 6 cards, sticky
   *    tsHideSidebarDemo()   // resume normal polling
   */
  window.tsShowSidebarDemo = function (n) {
    n = Math.max(1, Math.min(20, parseInt(n, 10) || 4));
    var el = document.getElementById("tsActivityBanner");
    if (!el) { console.warn("tsShowSidebarDemo: no #tsActivityBanner"); return; }
    if (!_bannerIsInSidebar(el)) {
      console.warn("tsShowSidebarDemo: banner is NOT in sidebar slot; move it there first");
    }
    var demos = [
      { slot: "demo1", label: "Sorting",  iconHtml: '<i class="fa-solid fa-list"></i>',        pct: 35 },
      { slot: "demo2", label: "Indexing", iconHtml: '<i class="fa-solid fa-ticket"></i>',      pct: 72 },
      { slot: "demo3", label: "Phash",    iconHtml: '<i class="fa-solid fa-fingerprint"></i>', pct: 12 },
      { slot: "demo4", label: "Scanning", iconHtml: '<i class="fa-solid fa-heart-pulse"></i>', indeterminate: true },
      { slot: "demo5", label: "Download", iconHtml: '<i class="fa-solid fa-download"></i>',    pct: 88 },
      { slot: "demo6", label: "Error",    iconHtml: '<i class="fa-solid fa-triangle-exclamation"></i>', pct: 100, state: "error" },
    ];
    var html = "";
    for (var i = 0; i < n; i++) {
      var d = demos[i % demos.length];
      html += _sidebarNotifCardHtml({
        slot: d.slot + "_" + i,
        label: d.label,
        iconHtml: d.iconHtml,
        pct: d.pct,
        indeterminate: !!d.indeterminate,
        state: d.state,
        tooltip: "Demo " + (i + 1),
      });
    }
    el.innerHTML = '<div class="ts-sidebar-notif-stack">' + html + '</div>';
    // Latch the flag so the poll's next render() bails out and leaves
    // our demo DOM alone. Cleared by tsHideSidebarDemo().
    window.__tsSidebarDemoActive = true;
    console.log("tsShowSidebarDemo: painted " + n + " cards; call tsHideSidebarDemo() to release");
    return n;
  };
  window.tsHideSidebarDemo = function () {
    window.__tsSidebarDemoActive = false;
    tick();
    console.log("tsHideSidebarDemo: demo cleared, polling resumed");
  };

  /** Two cadences:
   *  • POLL_MS_BUSY = 2 s — pipeline / index / phash / favourites
   *    enrich / downloads queue actively running.
   *  • POLL_MS_IDLE = 15 s — nothing in-flight; heartbeat that
   *    keeps the banner ready for new alerts without burning a
   *    request every 2 s.
   * Switching is done in _maybeAdaptInterval() after each tick. */
  var POLL_MS_BUSY = 2000;
  var POLL_MS_IDLE = 15000;
  var pollTimer = null;
  var pollIntervalMs = POLL_MS_BUSY;  // start optimistic — first tick adapts.

  function _setPollInterval(ms) {
    if (ms === pollIntervalMs && pollTimer) return;
    pollIntervalMs = ms;
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = setInterval(function () {
        if (document.visibilityState === "hidden") return;
        tick();
      }, pollIntervalMs);
    }
  }

  function _maybeAdaptInterval(busy) {
    var target = busy ? POLL_MS_BUSY : POLL_MS_IDLE;
    if (target !== pollIntervalMs) _setPollInterval(target);
  }

  function startPolling() {
    if (pollTimer) return;
    databaseStatusTimer = setInterval(renderDatabaseStatus, 1000);
    if (typeof window.__tsFlushPendingToasts === "function") {
      window.__tsFlushPendingToasts();
    }
    tick();
    pollTimer = setInterval(function () {
      if (document.visibilityState === "hidden") return;
      tick();
    }, pollIntervalMs);
  }

  function onVisibility() {
    if (document.visibilityState === "visible") {
      // Coming back to the tab — always fast on resume so the user
      // sees fresh state immediately; the next tick adapts to idle if
      // nothing's running.
      _setPollInterval(POLL_MS_BUSY);
      tick();
    }
  }

  function stopPolling() {
    clearInterval(databaseStatusTimer);
    databaseStatusTimer = null;
    if (pollTimer) {
      clearInterval(pollTimer);
      pollTimer = null;
    }
  }

  window.addEventListener("pagehide", stopPolling);
  window.addEventListener("pageshow", function (event) {
    if (event.persisted) startPolling();
  });

  // Re-pack chips on viewport resize so dynamic overflow tracks header
  // width changes between polls (otherwise the row stays oversized until
  // the next tick fires). Debounced so resize storms don't thrash.
  var _overflowResizeTimer = null;
  window.addEventListener("resize", function () {
    if (_overflowResizeTimer) clearTimeout(_overflowResizeTimer);
    _overflowResizeTimer = setTimeout(function () {
      _overflowResizeTimer = null;
      var el = document.getElementById("tsActivityBanner");
      if (el) applyDynamicOverflow(el);
    }, 120);
  });

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", function () {
      startPolling();
      document.addEventListener("visibilitychange", onVisibility);
    });
  } else {
    startPolling();
    document.addEventListener("visibilitychange", onVisibility);
  }
})();
