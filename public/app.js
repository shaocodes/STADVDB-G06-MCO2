const $ = s => document.querySelector(s);
const api = async (url, opt = {}) => {
  const r = await fetch(url, { headers: { 'Content-Type': 'application/json' }, ...opt, body: opt.body ? JSON.stringify(opt.body) : undefined });
  const j = await r.json();
  if (!r.ok) throw new Error(j.error || r.statusText);
  return j;
};
const esc = v => String(v ?? '').replace(/[&<>]/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;' }[c]));
function table(el, rows, cols) {
  if (!rows || !rows.length) { el.innerHTML = '<tr><td class="muted">No rows</td></tr>'; return; }
  cols = cols || Object.keys(rows[0]);
  el.innerHTML = `<tr>${cols.map(c => `<th>${c}</th>`).join('')}</tr>` +
    rows.map(r => `<tr>${cols.map(c => `<td class="${c === 'event' ? 'ev-' + r[c] : ''}">${esc(typeof r[c] === 'object' && r[c] !== null ? JSON.stringify(r[c]) : r[c])}</td>`).join('')}</tr>`).join('');
}
const pass = p => p ? '<span class="ok">PASS ✓</span>' : '<span class="bad">FAIL ✗</span>';

// tabs
document.querySelectorAll('nav button').forEach(b => b.onclick = () => {
  document.querySelectorAll('nav button, .tab').forEach(x => x.classList.remove('active'));
  b.classList.add('active'); $('#' + b.dataset.tab).classList.add('active');
});

let CFG;
async function init() {
  CFG = await api('/api/config');
  $('#self').textContent = `— served by app on Node ${CFG.selfId} · fragmentation: account_id ≤ ${CFG.fragSplit} → Node 2, else Node 3`;
  $('#cIso').innerHTML = CFG.isolationLevels.map(l => `<option ${l === CFG.defaultIsolation ? 'selected' : ''}>${l}</option>`).join('');
  refresh(); setInterval(refresh, 3000);
}

async function refresh() {
  try {
    const s = await api('/api/status');
    $('#nodes').innerHTML = s.nodes.map(n => `
      <div class="card ${n.up ? '' : 'down'}">
        <h3>${CFG.nodes[n.id].name}</h3>
        <div class="muted">${CFG.nodes[n.id].host}</div>
        <div class="big">${n.up ? 'ONLINE' : 'OFFLINE'}</div>
        <div>Rows: <b>${n.rows ?? '–'}</b> · Pending replication: <b>${n.pendingLogs ?? '–'}</b></div>
        <div class="row"><button class="${n.simulatedDown ? '' : 'danger'}" onclick="toggleNode(${n.id}, ${!n.simulatedDown})">${n.simulatedDown ? 'Bring back online' : 'Simulate failure'}</button></div>
      </div>`).join('');
    $('#fragcheck').innerHTML = s.fragmentationOk === null ? '<span class="muted">Fragmentation check needs all nodes online</span>'
      : s.fragmentationOk ? '<span class="ok">✓ Node 1 rows = Node 2 rows + Node 3 rows</span>' : '<span class="bad">✗ Node 1 ≠ Node 2 + Node 3 (replication pending)</span>';
    loadLogs();
  } catch (e) { $('#fragcheck').textContent = e.message; }
}
async function loadLogs() {
  try { table($('#logs'), await api('/api/logs?node=' + $('#logNode').value)); } catch (e) { $('#logs').innerHTML = `<tr><td class="bad">${esc(e.message)}</td></tr>`; }
}
window.toggleNode = async (id, down) => { await api(`/api/nodes/${id}/state`, { method: 'POST', body: { down } }); refresh(); };
$('#logNode').onchange = loadLogs;
$('#btnRecover').onclick = async () => { const r = await api('/api/recover', { method: 'POST' }); alert(`Recovery: ${r.applied ?? 0} applied, ${r.stillPending ?? 0} still pending`); refresh(); };

// data
$('#btnLoad').onclick = async () => {
  try {
    const q = new URLSearchParams({ limit: 50 });
    if ($('#readNode').value) q.set('node', $('#readNode').value);
    if ($('#fAccount').value) q.set('account', $('#fAccount').value);
    const r = await api('/api/rows?' + q);
    $('#servedBy').textContent = `Served by node(s): ${r.servedBy.join(', ')}`;
    table($('#rows'), r.rows);
  } catch (e) { $('#servedBy').textContent = e.message; }
};
document.querySelectorAll('[data-op]').forEach(b => b.onclick = async () => {
  const op = b.dataset.op, id = $('#wId').value, origin = $('#wOrigin').value || undefined;
  const body = { account_id: $('#wAccount').value, trans_date: $('#wDate').value, trans_type: $('#wType').value, amount: $('#wAmount').value, origin };
  try {
    let r;
    if (op === 'INSERT') r = await api('/api/rows', { method: 'POST', body });
    else if (op === 'UPDATE') r = await api('/api/rows/' + id, { method: 'PUT', body });
    else r = await api(`/api/rows/${id}${origin ? '?origin=' + origin : ''}`, { method: 'DELETE' });
    const copies = await api(`/api/rows/${r.row.trans_id}/copies`);
    $('#writeOut').textContent = JSON.stringify({ result: r, copiesOnEachNode: copies }, null, 2);
    refresh();
  } catch (e) { $('#writeOut').textContent = 'Error: ' + e.message; }
});

// concurrency
$('#btnConc').onclick = async () => {
  $('#concOut').innerHTML = '<p class="muted">Running…</p>';
  try {
    const r = await api('/api/sim/concurrency', { method: 'POST', body: {
      caseNo: $('#cCase').value, isolation: $('#cIso').value, transId: $('#cId').value || undefined,
      fragNode: $('#cFrag').value, delayMs: +$('#cDelay').value, writeOp: $('#cOp').value } });
    $('#concOut').innerHTML = `
      <div class="verdict">${pass(r.pass)} Case #${r.case} · ${r.isolation} · trans_id ${r.transId} (replicas: Node ${r.replicas.join(' & Node ')}) · ${r.totalMs} ms</div>
      <p>Initial amount <b>${r.initial.amount}</b> (v${r.initial.version}) · Expected final: <b>${esc(JSON.stringify(r.expected))}</b></p>
      <p>Anomalies observed: ${r.anomalies.length ? r.anomalies.map(a => `<span class="badge">${esc(a)}</span>`).join(' ') : '<span class="ok">none</span>'}</p>
      <h3>Final value on each node</h3><table id="cc"></table>
      <h3>Timeline</h3><table id="tl"></table>`;
    table($('#cc'), Object.entries(r.consistency.copies).map(([n, c]) => ({ node: n, ...(c || { value: '(not stored here)' }) })));
    table($('#tl'), r.timeline.map(e => ({ t_ms: e.t, txn: e.txn, node: e.node, event: e.event, value: e.value ?? '', version: e.version ?? '', detail: e.error || e.result || e.isolation || '' })));
    refresh();
  } catch (e) { $('#concOut').innerHTML = `<p class="bad">${esc(e.message)}</p>`; }
};

// failure
document.querySelectorAll('[data-fcase]').forEach(b => b.onclick = async () => {
  $('#failOut').innerHTML = '<p class="muted">Running…</p>';
  try {
    const r = await api('/api/sim/failure', { method: 'POST', body: { caseNo: +b.dataset.fcase, fragNode: +$('#fFrag').value } });
    let html = `<div class="verdict">${pass(r.pass)} Failure case #${r.case}</div>`;
    if (r.writes) {
      html += `<p>Node ${r.downNode} is <b class="bad">DOWN</b>. Writes submitted on Node ${r.originNode}:</p><table id="f1"></table>
        <p>Pending replication log on Node ${r.originNode} (waiting for Node ${r.downNode}):</p><table id="f2"></table>
        <p>Users are shielded – rows still readable from Node ${r.originNode}:</p><table id="f3"></table><p class="muted">${r.note}</p>`;
    } else {
      html += `<p>Node ${r.recoveredNode} back online. Recovery replayed <b>${r.recovery.applied}</b> log entries in <b>${r.recoveryMs} ms</b>; pending left: <b>${r.pendingLeft}</b>; second replay applied <b>${r.secondReplay.applied}</b> (idempotent).</p>
        <h3>Replayed entries</h3><table id="f1"></table><h3>Consistency after recovery</h3><table id="f2"></table>`;
    }
    html += '<h3>Timeline</h3><table id="f4"></table>';
    $('#failOut').innerHTML = html;
    if (r.writes) { table($('#f1'), r.writes); table($('#f2'), r.pendingLogs); table($('#f3'), r.stillReadable); }
    else { table($('#f1'), r.recovery.entries); table($('#f2'), r.afterRecovery.map(a => ({ trans_id: a.transId, consistent: a.consistent, copies: a.copies }))); }
    table($('#f4'), r.timeline.map(e => ({ t_ms: e.t, txn: e.txn, node: e.node, event: e.event, detail: e.error || e.result || '' })));
    refresh();
  } catch (e) { $('#failOut').innerHTML = `<p class="bad">${esc(e.message)}</p>`; }
});

// tests
let lastResults;
$('#btnTests').onclick = async () => {
  $('#tStatus').textContent = 'Running all cases… (this takes a few minutes)'; $('#btnTests').disabled = true;
  try {
    lastResults = await api('/api/tests/run-all', { method: 'POST', body: { runs: +$('#tRuns').value } });
    $('#btnCsv').disabled = false;
    $('#tStatus').textContent = `Finished ${lastResults.finished}`;
    $('#testOut').innerHTML = '<h3>Concurrency cases</h3><table id="t1"></table><h3>Failure &amp; recovery cases</h3><table id="t2"></table><h3>Throughput per isolation level</h3><table id="t3"></table>';
    table($('#t1'), lastResults.concurrency); table($('#t2'), lastResults.failure); table($('#t3'), lastResults.throughput);
  } catch (e) { $('#tStatus').textContent = e.message; }
  $('#btnTests').disabled = false; refresh();
};
$('#btnCsv').onclick = () => {
  const a = document.createElement('a');
  a.href = URL.createObjectURL(new Blob([JSON.stringify(lastResults, null, 2)], { type: 'application/json' }));
  a.download = 'mco2-test-results.json'; a.click();
};
init();
