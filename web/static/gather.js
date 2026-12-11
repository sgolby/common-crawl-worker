// web/static/gather.js - the Gathers list page and the Gather detail page.

var GATHER_STAGE = {
  seed_lookup: 'Finding seed', seed_fetch: 'Reading seed', outlink_extract: 'Extracting outlinks',
  resolve: 'Looking up URLs', fetch: 'Downloading'
};

var GATHER_OUTCOME = {
  pending: 'Pending', not_in_cc: 'Not in Common Crawl', redirect: 'Redirect (skipped)',
  gone: 'Gone (skipped)', duplicate: 'Unchanged (skipped)', resolved: 'Resolved',
  fetch_failed: 'Fetch failed', fetched: 'Fetched'
};

function gById(id) { return document.getElementById(id); }

function gDuration(sec) {
  if (sec === null || sec === undefined || sec < 0) return '';
  if (sec < 60) return sec + 's';
  if (sec < 3600) return Math.floor(sec / 60) + 'm ' + (sec % 60) + 's';
  return Math.floor(sec / 3600) + 'h ' + Math.floor((sec % 3600) / 60) + 'm';
}

function gStateText(c) {
  if (c.state === 'failed') return '<span class="bad">Failed</span>';
  if (c.state === 'done') return '<span class="ok">Done</span>';
  if (c.state === 'cancelled') return 'Cancelled';
  if (c.state === 'queued') return 'Queued';
  var label = c.state === 'cancelling' ? 'Cancelling' : 'Running';
  var stage = GATHER_STAGE[c.stage] || c.stage;
  return label + (stage ? ' (' + esc(stage) + ')' : '');
}

// gHeadline is the one line pass/fail summary.
function gHeadline(c) {
  if (c.state === 'queued') return '<span class="hint">waiting for a worker</span>';
  var total = c.resolved_found + c.resolved_missing + c.skipped_redirect + c.skipped_gone;
  if (total === 0 && c.fetched_ok === 0 && c.fetched_failed === 0) return '<span class="hint">no results yet</span>';
  var s = esc(total + ' URLs, ' + c.resolved_found + ' found, ' + c.resolved_missing + ' not in CC, ' + c.fetched_ok + ' downloaded');
  if (c.fetched_failed > 0) s += ', <span class="bad">' + c.fetched_failed + ' failed</span>';
  return s;
}

function gTime(iso) {
  return iso ? new Date(iso).toLocaleString() : '';
}

function gDepthText(c) {
  if (c.depth === 0) return 'page only';
  if (c.depth === 1) return 'page + links' + (c.max_urls < 2000000 ? ' (max ' + fmtInt(c.max_urls) + ')' : '');
  if (c.depth === 2) return 'auto (up to ' + fmtInt(c.max_urls) + ' pages)';
  return 'whole domain';
}

function gStop(id) {
  postForm('/api/gather/cancel', { id: id }).then(function (d) {
    if (d.error) alert(d.error);
    if (window.gatherRefresh) window.gatherRefresh();
  });
}

// ---- List page -------------------------------------------------------------

var gListOffset = 0;
var gListLimit = 50;

function gatherListInit() {
  gById('g-search').addEventListener('click', function () { gatherListLoad(0); });
  gById('g-q').addEventListener('keydown', function (e) { if (e.key === 'Enter') gatherListLoad(0); });
  gById('g-view').addEventListener('change', function () { gatherListLoad(0); });
  gById('g-prev').addEventListener('click', function () { gatherListLoad(Math.max(0, gListOffset - gListLimit)); });
  gById('g-next').addEventListener('click', function () { gatherListLoad(gListOffset + gListLimit); });
  gById('g-list').addEventListener('click', function (e) {
    var b = e.target.closest('button[data-stop]');
    if (b) gStop(b.getAttribute('data-stop'));
  });
  window.gatherRefresh = function () { gatherListLoad(gListOffset, true); };
  gatherListLoad(0);
  setInterval(function () { gatherListLoad(gListOffset, true); }, 5000);
}

function gatherListLoad(offset, quiet) {
  gListOffset = offset;
  var out = gById('g-list');
  if (!quiet) out.innerHTML = '<p class="hint">Loading...</p>';
  var params = 'offset=' + offset + '&limit=' + gListLimit +
    '&q=' + encodeURIComponent(gById('g-q').value) +
    '&view=' + encodeURIComponent(gById('g-view').value) +
    '&done_days=' + encodeURIComponent(gById('g-days').value || '2');
  fetch('/api/gather/list?' + params).then(function (r) { return r.json(); }).then(function (d) {
    if (d.error) { out.innerHTML = '<p class="bad">' + esc(d.error) + '</p>'; return; }
    gById('g-counts').innerHTML = '<span><strong>' + fmtInt(d.total) + '</strong> Gathers</span>' +
      '<span><strong>' + fmtInt(d.active) + '</strong> active</span>' +
      '<span><strong>' + fmtInt(d.done) + '</strong> finished</span>' +
      (d.failed ? '<span class="bad"><strong>' + fmtInt(d.failed) + '</strong> failed</span>' : '');
    var rows = d.rows || [];
    gById('g-prev').disabled = offset === 0;
    gById('g-next').disabled = !d.has_more;
    gById('g-range').textContent = rows.length ? (offset + 1) + ' to ' + (offset + rows.length) : '';
    if (!rows.length) {
      out.innerHTML = '<p class="hint">' + (offset === 0 ? 'No Gathers to show.' : 'No more Gathers.') + '</p>';
      return;
    }
    out.innerHTML = '<table><thead><tr><th>ID</th><th>Seed</th><th>Scope</th><th>State</th><th>Worker</th>' +
      '<th>Results</th><th>Started</th><th>Took</th><th></th></tr></thead><tbody>' +
      rows.map(gListRow).join('') + '</tbody></table>';
  }).catch(function () {
    if (!quiet) out.innerHTML = '<p class="bad">Could not load the Gather list.</p>';
  });
}

function gListRow(c) {
  var stop = '';
  if (c.state === 'queued' || c.state === 'running') {
    stop = '<button class="small danger" data-stop="' + c.id + '">Stop</button>';
  } else if (c.state === 'cancelling') {
    stop = '<span class="hint">Stopping...</span>';
  }
  var err = c.error_text ? '<div class="hint">' + esc(c.error_text) + '</div>' : '';
  var batch = c.batch_id ? '<div class="hint">Batch ' + esc(c.batch_id) + '</div>' : '';
  return '<tr><td>' + c.id + '</td>' +
    '<td class="target">' + esc(c.seed_url) + batch + err + '</td>' +
    '<td>' + esc(gDepthText(c)) + '</td>' +
    '<td>' + gStateText(c) + '</td>' +
    '<td>' + (c.worker_id ? esc(c.worker_id) : '') + '</td>' +
    '<td>' + gHeadline(c) + '</td>' +
    '<td>' + esc(gTime(c.start_time)) + '</td>' +
    '<td>' + esc(gDuration(c.took_seconds)) + '</td>' +
    '<td>' + stop + ' <a href="/admin/servers/common-crawl-gather?id=' + c.id + '">Details</a></td></tr>';
}

// ---- Detail page -----------------------------------------------------------

var gID = 0;
var gLogAfter = 0;
var gURLOffset = 0;
var gURLLimit = 100;
var gTimer = null;

function gatherDetailInit() {
  var m = location.search.match(/[?&]id=(\d+)/);
  gID = m ? parseInt(m[1], 10) : 0;
  if (!gID) { gById('d-title').textContent = 'Missing Gather id'; return; }
  gById('d-outcome').addEventListener('change', function () { gatherURLsLoad(0); });
  gById('d-prev').addEventListener('click', function () { gatherURLsLoad(Math.max(0, gURLOffset - gURLLimit)); });
  gById('d-next').addEventListener('click', function () { gatherURLsLoad(gURLOffset + gURLLimit); });
  gById('d-actions').addEventListener('click', function (e) {
    var b = e.target.closest('button[data-stop]');
    if (b) gStop(b.getAttribute('data-stop'));
  });
  window.gatherRefresh = gatherDetailLoad;
  gatherDetailLoad();
  gatherURLsLoad(0);
  gTimer = setInterval(gatherDetailLoad, 3000);
}

function gatherDetailLoad() {
  fetch('/api/gather/detail?id=' + gID).then(function (r) { return r.json(); }).then(function (d) {
    if (d.error) { gById('d-title').textContent = d.error; clearInterval(gTimer); return; }
    var c = d.collection;
    gById('d-title').textContent = 'Gather #' + c.id + ': ' + c.seed_url;
    gById('d-state').innerHTML = gStateText(c) + (c.error_text ? '. ' + esc(c.error_text) : '');
    gById('d-stats').innerHTML =
      '<span>Scope: <strong>' + esc(gDepthText(c)) + '</strong></span>' +
      (c.worker_id ? '<span>Worker: <strong>' + esc(c.worker_id) + '</strong></span>' : '') +
      (c.seed_crawl_id ? '<span>Seed archive: <strong>' + esc(c.seed_crawl_id) + '</strong></span>' : '') +
      '<span>Outlinks found: <strong>' + fmtInt(c.outlinks_found) + '</strong></span>' +
      '<span>Kept: <strong>' + fmtInt(c.outlinks_kept) + '</strong></span>' +
      '<span>Dropped (filter / cap): <strong>' + fmtInt(c.dropped_filter) + ' / ' + fmtInt(c.dropped_cap) + '</strong></span>' +
      '<span>Found: <strong>' + fmtInt(c.resolved_found) + '</strong></span>' +
      '<span>Not in CC: <strong>' + fmtInt(c.resolved_missing) + '</strong></span>' +
      '<span>Skipped (redirect / gone / unchanged): <strong>' + fmtInt(c.skipped_redirect) + ' / ' +
        fmtInt(c.skipped_gone) + ' / ' + fmtInt(c.skipped_duplicate) + '</strong></span>' +
      '<span>Downloaded: <strong>' + fmtInt(c.fetched_ok) + '</strong></span>' +
      '<span>Failed: <strong>' + fmtInt(c.fetched_failed) + '</strong></span>' +
      '<span>Started: <strong>' + esc(gTime(c.start_time)) + '</strong></span>' +
      '<span>Took: <strong>' + esc(gDuration(c.took_seconds)) + '</strong></span>';
    gById('d-actions').innerHTML = (c.state === 'queued' || c.state === 'running')
      ? '<button class="danger" data-stop="' + c.id + '">Stop</button>' : '';

    var arch = d.archives || [];
    gById('d-archives').innerHTML = arch.length
      ? '<table><thead><tr><th>Archive</th><th class="num">URLs</th><th class="num">Downloaded</th><th class="num">Failed</th></tr></thead><tbody>' +
        arch.map(function (a) {
          return '<tr><td>' + esc(a.crawl_id) + '</td><td class="num">' + fmtInt(a.urls) + '</td><td class="num">' +
            fmtInt(a.fetched) + '</td><td class="num">' + fmtInt(a.failed) + '</td></tr>';
        }).join('') + '</tbody></table>'
      : '<p class="hint">No archives yet.</p>';

    gatherLogLoad();
    if (d.final) {
      clearInterval(gTimer);
      gatherURLsLoad(gURLOffset);
    }
  }).catch(function () {});
}

function gatherLogLoad() {
  fetch('/api/gather/log?id=' + gID + '&after=' + gLogAfter).then(function (r) { return r.json(); }).then(function (d) {
    var lines = d.log || [];
    if (!lines.length) return;
    var el = gById('d-log');
    var atEnd = el.scrollTop + el.clientHeight >= el.scrollHeight - 20;
    el.textContent += (el.textContent ? '\n' : '') + lines.map(function (l) {
      gLogAfter = l.id;
      return gTime(l.time) + ' ' + l.level + ' ' + (l.stage ? '[' + (GATHER_STAGE[l.stage] || l.stage) + '] ' : '') + l.message;
    }).join('\n');
    if (atEnd) el.scrollTop = el.scrollHeight;
  }).catch(function () {});
}

function gatherURLsLoad(offset) {
  gURLOffset = offset;
  var out = gById('d-urls');
  fetch('/api/gather/urls?id=' + gID + '&offset=' + offset + '&limit=' + gURLLimit +
    '&outcome=' + encodeURIComponent(gById('d-outcome').value)).then(function (r) { return r.json(); }).then(function (d) {
    if (d.error) { out.innerHTML = '<p class="bad">' + esc(d.error) + '</p>'; return; }
    var rows = d.rows || [];
    gById('d-prev').disabled = offset === 0;
    gById('d-next').disabled = !d.has_more;
    gById('d-range').textContent = rows.length ? (offset + 1) + ' to ' + (offset + rows.length) : '';
    if (!rows.length) { out.innerHTML = '<p class="hint">No URLs to show.</p>'; return; }
    out.innerHTML = '<table><thead><tr><th>URL</th><th>Outcome</th><th>Archive</th><th>Captured</th><th>Status</th><th>Detail</th></tr></thead><tbody>' +
      rows.map(function (u) {
        return '<tr><td class="target">' + esc(u.url) + (u.is_seed ? ' <span class="hint">(seed)</span>' : '') + '</td>' +
          '<td>' + esc(GATHER_OUTCOME[u.outcome] || u.outcome) + '</td><td>' + esc(u.crawl_id) + '</td>' +
          '<td>' + esc(u.capture_timestamp) + '</td><td>' + (u.capture_status || '') + '</td><td>' + esc(u.detail) + '</td></tr>';
      }).join('') + '</tbody></table>';
  }).catch(function () { out.innerHTML = '<p class="bad">Could not load the URL results.</p>'; });
}
