// web/static/jobs.js - the Reports page: Page Totals and WARC Downloads tabs.

var tab = location.hash === '#downloads' ? 'downloads' : 'totals';
var offset = 0;
var pageSize = 50;
var loadSeq = 0;      // drops the answer to a request that a newer one replaced
var stopFollow = null;

function byID(id) { return document.getElementById(id); }

function fmtTime(iso) {
  return new Date(iso).toLocaleString();
}

function domainLink(href, text) {
  if (!/^https?:\/\//i.test(href)) return esc(text);
  return '<a href="' + esc(href) + '" target="_blank" rel="noopener noreferrer">' + esc(text) + '</a>';
}

function segsInput() {
  return '<input type="number" class="segs" min="0" max="100000" placeholder="segs" title="Segment limit" autocomplete="off">';
}

// rowButton renders an action button; the click handler reads its data-* values.
function rowButton(action, label, data) {
  var attrs = Object.keys(data).map(function (k) { return ' data-' + k + '="' + esc(data[k]) + '"'; }).join('');
  return '<button class="small" data-action="' + action + '"' + attrs + '>' + esc(label) + '</button>';
}

function totalsTable(rows) {
  return '<table><thead><tr><th>Domain</th><th>Archive</th><th>In archive</th>' +
    '<th class="num">Pages (estimate)</th><th class="num">Pages (CDX total)</th><th>Checked</th><th>Actions</th>' +
    '</tr></thead><tbody>' + rows.map(function (p) {
      var cdx = p.cdx_records != null ? fmtInt(p.cdx_records) : '';
      var actions = '';
      if (p.cdx_job_id) {
        actions += rowButton('log', 'Counting: view log', { id: p.cdx_job_id });
      } else if (p.in_crawl && p.cdx_records == null) {
        actions += rowButton('count', 'Exact CDX Count', { host: p.host, crawl: p.crawl_id });
      }
      if (p.in_crawl) {
        actions += rowButton('download', 'Download', { host: p.host, crawl: p.crawl_id }) + segsInput();
      }
      return '<tr><td>' + domainLink('https://' + p.host, p.host) + '</td><td>' + esc(p.crawl_id) + '</td>' +
        '<td>' + (p.in_crawl ? 'Yes' : 'No') + '</td>' +
        '<td class="num">' + (p.in_crawl ? fmtInt(p.est_records) : '') + '</td>' +
        '<td class="num">' + cdx + '</td><td>' + esc(fmtTime(p.time)) + '</td>' +
        '<td class="actions-cell">' + actions + '</td></tr>';
    }).join('') + '</tbody></table>' + estimateNote(rows);
}

function downloadsTable(rows) {
  return '<table><thead><tr><th>ID</th><th>Type</th><th>Domain / URL</th><th>Worker</th><th>State</th><th>Stage</th>' +
    '<th>Archive</th><th class="num">URLs found</th><th class="num">Segments</th><th>Queued</th><th>Actions</th>' +
    '</tr></thead><tbody>' + rows.map(function (j) {
      var target = j.url ? domainLink(j.url, j.url) : domainLink('https://' + j.domain, j.domain);
      var segs = '';
      if (j.segments_total) segs = fmtInt(j.segments_done) + ' / ' + fmtInt(j.segments_total);
      else if (j.segments_done) segs = fmtInt(j.segments_done);
      var actions = '';
      if (j.state === 'queued' || j.state === 'running') actions += rowButton('stop', 'Stop', { id: j.id });
      if (j.state === 'failed' || j.state === 'cancelled') actions += rowButton('requeue', 'Requeue', { id: j.id });
      actions += rowButton('log', 'Log', { id: j.id });
      var row = '<tr><td>' + esc(j.id) + '</td><td>' + (j.job_type === 'import_url' ? 'Page' : 'Domain') + '</td>' +
        '<td class="target">' + target + '</td><td>' + esc(j.worker_id) + '</td><td>' + esc(j.state) + '</td>' +
        '<td>' + esc(stageLabel(j.stage)) + '</td><td>' + esc(j.crawl_id) + '</td>' +
        '<td class="num">' + (j.cdx_records ? fmtInt(j.cdx_records) : '') + '</td>' +
        '<td class="num">' + segs + '</td><td>' + esc(fmtTime(j.time)) + '</td>' +
        '<td class="actions-cell">' + actions + '</td></tr>';
      if (j.error) row += '<tr class="error-row"><td></td><td colspan="10">' + esc(j.error) + '</td></tr>';
      return row;
    }).join('') + '</tbody></table>';
}

function load() {
  var seq = ++loadSeq;
  var params = new URLSearchParams({ offset: offset, domain: byID('f-domain').value.trim() });
  if (tab === 'totals') params.set('crawl', byID('f-crawl').value);
  var url = (tab === 'totals' ? '/api/page-totals' : '/api/downloads') + '?' + params;

  fetch(url).then(function (r) { return r.json(); }).then(function (d) {
    if (seq !== loadSeq) return;
    if (d.error) { byID('report').textContent = d.error; return; }
    var rows = d.rows || [];
    pageSize = d.page_size;
    byID('prev').disabled = offset === 0;
    byID('next').disabled = !d.more;
    byID('range').textContent = rows.length ? (offset + 1) + '–' + (offset + rows.length) : '';
    if (!rows.length) {
      byID('report').innerHTML = '<p class="hint">' +
        (tab === 'totals' ? 'No page totals found.' : 'No download jobs found.') + '</p>';
      return;
    }
    byID('report').innerHTML = tab === 'totals' ? totalsTable(rows) : downloadsTable(rows);
  }).catch(function () {
    if (seq === loadSeq) byID('report').textContent = 'The request failed.';
  });
}

function showTab(name) {
  tab = name;
  offset = 0;
  history.replaceState(null, '', '#' + name);
  document.querySelectorAll('.tab').forEach(function (b) {
    b.classList.toggle('active', b.dataset.tab === name);
  });
  byID('f-crawl').hidden = name !== 'totals';
  byID('report').innerHTML = '<p class="hint">Loading…</p>';
  load();
}

function closeFollow() {
  if (stopFollow) { stopFollow(); stopFollow = null; }
  byID('follow').hidden = true;
}

// follow shows one job's status, log and files above the tables, and reloads
// the table once a job that was still in progress finishes.
function follow(id) {
  closeFollow();
  byID('follow').hidden = false;
  byID('follow-title').textContent = 'Job ' + id;
  byID('follow-status').textContent = '';
  byID('follow-log').textContent = '';
  byID('follow-found').innerHTML = '';
  var wasActive = false;
  stopFollow = followJob(id, function (job) {
    if (byID('follow').hidden) return;
    if (job.domain) byID('follow-title').textContent = 'Job ' + id + ', ' + job.domain + (job.crawl_id ? ', ' + job.crawl_id : '');
    byID('follow-status').textContent = jobStatusText(job);
    byID('follow-log').textContent = logText(job);
    byID('follow-found').innerHTML = probeHTML(job.probe) + filesHTML(job);
    var active = isActive(job.state);
    if (wasActive && !active) load();
    wasActive = active;
  });
  byID('follow').scrollIntoView({ block: 'nearest' });
}

// post runs a row action, then handles its answer.
function post(button, url, fields, done) {
  button.disabled = true;
  postForm(url, fields).then(function (d) {
    if (d.error) { alert(d.error); button.disabled = false; return; }
    done(d);
  }).catch(function () { alert('The request failed.'); button.disabled = false; });
}

byID('report').addEventListener('click', function (e) {
  var b = e.target.closest('button[data-action]');
  if (!b) return;
  var d = b.dataset;
  if (d.action === 'log') {
    follow(d.id);
  } else if (d.action === 'stop') {
    post(b, '/api/job/' + d.id + '/cancel', {}, load);
  } else if (d.action === 'requeue') {
    post(b, '/api/job/' + d.id + '/requeue', {}, load);
  } else if (d.action === 'count') {
    post(b, '/api/cdx-total', { url: d.host, crawl: d.crawl }, function (res) {
      if (res.job_id) follow(res.job_id);
      load();
    });
  } else if (d.action === 'download') {
    var segs = b.parentElement.querySelector('input.segs').value;
    post(b, '/api/collect-domain', { domain: d.host, crawl: d.crawl, max_segments: segs }, function (res) {
      b.textContent = 'Queued';
      follow(res.job_id);
    });
  }
});

document.querySelectorAll('.tab').forEach(function (b) {
  b.addEventListener('click', function () { showTab(b.dataset.tab); });
});
byID('prev').addEventListener('click', function () { offset = Math.max(0, offset - pageSize); load(); });
byID('next').addEventListener('click', function () { offset += pageSize; load(); });
byID('refresh').addEventListener('click', function () { closeFollow(); load(); });
byID('follow-close').addEventListener('click', closeFollow);
byID('f-crawl').addEventListener('change', function () { offset = 0; load(); });
var typing = null;
byID('f-domain').addEventListener('input', function () {
  clearTimeout(typing);
  typing = setTimeout(function () { offset = 0; load(); }, 300);
});

loadCrawlIDs();
showTab(tab);
