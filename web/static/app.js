// web/static/app.js - shared helpers for the Common Crawl pages.

function esc(s) {
  return String(s == null ? '' : s).replace(/[&<>"']/g, function (c) {
    return { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c];
  });
}

function fmtInt(n) {
  return Number(n || 0).toLocaleString();
}

function fmtBytes(n) {
  var units = ['B', 'KB', 'MB', 'GB', 'TB'];
  var i = 0;
  n = Number(n || 0);
  while (n >= 1024 && i < units.length - 1) { n /= 1024; i++; }
  return (i === 0 ? n : n.toFixed(1)) + ' ' + units[i];
}

function postForm(url, fields) {
  var body = new URLSearchParams();
  Object.keys(fields).forEach(function (k) { body.set(k, fields[k]); });
  return fetch(url, { method: 'POST', body: body }).then(function (r) { return r.json(); });
}

// Archives cached on this machine, newest first. Filled by loadCrawlIDs().
var localCrawlIDs = [];

// Fill every <select class="crawl-select"> with the known archives.
function loadCrawlIDs() {
  fetch('/api/crawl-ids').then(function (r) { return r.json(); }).then(function (d) {
    var local = d.local_ids || [];
    localCrawlIDs = local;
    var all = d.crawl_ids || [];
    var seen = {};
    local.forEach(function (id) { seen[id] = true; });
    var html = '<option value="">Latest archive</option>';
    if (local.length) {
      html += '<optgroup label="On this machine">' +
        local.map(function (id) { return '<option>' + esc(id) + '</option>'; }).join('') + '</optgroup>';
    }
    var rest = all.filter(function (id) { return !seen[id]; });
    if (rest.length) {
      html += '<optgroup label="All archives">' +
        rest.map(function (id) { return '<option>' + esc(id) + '</option>'; }).join('') + '</optgroup>';
    }
    document.querySelectorAll('select.crawl-filter').forEach(function (sel) {
      sel.innerHTML = html.replace('>Latest archive<', '>Any archive<');
    });
    var empty = !local.length && !all.length;
    document.querySelectorAll('select.crawl-select').forEach(function (sel) {
      sel.innerHTML = html;
      showCrawlListHint(sel, empty);
    });
  }).catch(function () {});
}

// showCrawlListHint puts a note under an archive dropdown while the archive
// list has not been downloaded yet, so a new user knows what to do.
function showCrawlListHint(sel, show) {
  var id = sel.id + '-empty-hint';
  var hint = document.getElementById(id);
  if (!show) { if (hint) hint.remove(); return; }
  if (hint) return;
  hint = document.createElement('p');
  hint.id = id;
  hint.className = 'hint';
  hint.textContent = 'No archive list yet. The worker downloads it when it starts. ' +
    'If it is still empty, run Get Page Estimate with "Latest archive" selected, then reload this page.';
  sel.insertAdjacentElement('afterend', hint);
}

// isActive reports whether a job in this state can still change.
function isActive(state) {
  return state === 'queued' || state === 'running' || state === 'cancelling';
}

// stageLabel is the on-screen name of a job stage.
function stageLabel(stage) {
  return stage === 'probe' ? 'estimate' : (stage || '').replace(/_/g, ' ');
}

// Follow a job until it stops. render(job) is called on every poll.
function followJob(id, render) {
  var stopped = false;
  function tick() {
    if (stopped) return;
    fetch('/api/job/' + id).then(function (r) { return r.json(); }).then(function (job) {
      if (job.error && !job.state) { render({ error: job.error, state: 'failed' }); return; }
      render(job);
      if (isActive(job.state)) {
        setTimeout(tick, 2000);
      }
    }).catch(function () { setTimeout(tick, 5000); });
  }
  tick();
  return function () { stopped = true; };
}

function jobStatusText(job) {
  if (job.state === 'queued') return 'Waiting for a worker to pick this up.';
  var s = 'State: ' + job.state;
  if (job.stage) s += ', stage: ' + stageLabel(job.stage);
  if (job.segments_total) s += ' (' + fmtInt(job.segments_done) + ' of ' + fmtInt(job.segments_total) + ' segments)';
  if (job.error) s += '. ' + job.error;
  return s;
}

function logText(job) {
  return (job.log || []).map(function (l) {
    return l.time + ' ' + l.level + ' ' + (l.stage ? '[' + stageLabel(l.stage) + '] ' : '') + l.message;
  }).join('\n');
}

function filesHTML(job) {
  var files = job.files || [];
  if (!files.length) return '';
  return '<div class="status">Files</div><div class="path">Path: ' + esc(job.files_dir) + '</div><ul class="files">' + files.map(function (f) {
    return '<li><a href="' + esc(f.url) + '">' + esc(f.name) + '</a> (' + fmtBytes(f.size) + ')</li>';
  }).join('') + '</ul>';
}

// estimateNote is the warning shown below a table that has a one block estimate
// (3,000) with no CDX total yet.
function estimateNote(results) {
  var oneBlock = results.some(function (p) {
    return p && p.in_crawl && p.est_records === 3000 && p.cdx_records == null;
  });
  return oneBlock ? '<p class="hint">3,000 records may be inaccurate. It means 1 block which can be 0 to 3,000 pages. ' +
    'Recommend you use the CDX total check.</p>' : '';
}

function probeHTML(p) {
  if (!p) return '';
  var rows = [['Archive', p.crawl_id], ['Domain', p.host],
    ['In this archive', p.in_crawl ? 'Yes' : 'No']];
  if (p.in_crawl) {
    rows.push(['Pages (estimate)', fmtInt(p.est_records)]);
    if (p.cdx_records != null) rows.push(['Pages (CDX total)', fmtInt(p.cdx_records)]);
    if (p.sample_url) rows.push(['Example page', p.sample_url]);
  }
  return '<table class="kv">' + rows.map(function (r) {
    return '<tr><th scope="row">' + esc(r[0]) + '</th><td>' + esc(r[1]) + '</td></tr>';
  }).join('') + '</table>' + estimateNote([p]);
}
