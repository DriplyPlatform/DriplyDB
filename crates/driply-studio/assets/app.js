// Driply Studio page. Plain JavaScript, no build step, no third-party code.
//
// Safety rule for this file: stored content (record IDs, values, names, memory
// text, error messages) is only ever put on the page as TEXT, through
// document.createTextNode / textContent. Nothing here uses innerHTML,
// outerHTML, insertAdjacentHTML or document.write.
'use strict';

const TOKEN_KEY = 'driply-studio-token';
const main = document.getElementById('main');

// ---------------------------------------------------------------------------
// Access token: arrives in the link as #token=..., kept for this tab only.
// ---------------------------------------------------------------------------
(function takeToken() {
  const m = location.hash.match(/^#token=([0-9a-f]{64})$/);
  if (m) {
    sessionStorage.setItem(TOKEN_KEY, m[1]);
    history.replaceState(null, '', location.pathname + '#/overview');
  }
})();
const token = () => sessionStorage.getItem(TOKEN_KEY) || '';

// ---------------------------------------------------------------------------
// Tiny DOM helper. Strings become text nodes, never markup.
// ---------------------------------------------------------------------------
function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === 'class') el.className = v;
    else if (k.startsWith('on')) el.addEventListener(k.slice(2), v);
    else el.setAttribute(k, v === true ? '' : String(v));
  }
  append(el, children);
  return el;
}
function append(el, ...children) {
  for (const c of children.flat(Infinity)) {
    if (c === null || c === undefined || c === false) continue;
    el.appendChild(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return el;
}
function clear(el) { while (el.firstChild) el.removeChild(el.firstChild); return el; }
function show(...nodes) { clear(main); append(main, nodes); main.focus({ preventScroll: true }); }

const fmtInt = (n) => (typeof n === 'number' ? n.toLocaleString() : String(n));
function fmtBytes(n) {
  if (n < 1024) return n + ' B';
  const u = ['KiB', 'MiB', 'GiB', 'TiB']; let i = -1;
  do { n /= 1024; i++; } while (n >= 1024 && i < u.length - 1);
  return n.toFixed(n < 10 ? 1 : 0) + ' ' + u[i];
}
function fmtTime(ms) {
  if (!ms) return '—';
  const d = new Date(ms);
  return isNaN(d) ? String(ms) : d.toISOString().replace('T', ' ').replace(/\.\d+Z$/, ' UTC');
}
function fmtIn(ms) {
  const s = Math.round(Math.abs(ms) / 1000);
  const t = s < 120 ? s + ' s' : s < 7200 ? Math.round(s / 60) + ' min' : s < 172800 ? Math.round(s / 3600) + ' h' : Math.round(s / 86400) + ' days';
  return ms >= 0 ? 'in ' + t : t + ' ago';
}

// ---------------------------------------------------------------------------
// API
// ---------------------------------------------------------------------------
class ApiError extends Error {
  constructor(status, code, message) { super(message); this.status = status; this.code = code; }
}
async function api(endpoint, params) {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params || {})) if (v !== undefined && v !== null && v !== '') qs.set(k, v);
  const url = '/api/' + endpoint + (qs.toString() ? '?' + qs : '');
  let res;
  try {
    res = await fetch(url, { headers: { Authorization: 'Bearer ' + token() }, cache: 'no-store', credentials: 'omit' });
  } catch (e) {
    throw new ApiError(0, 'offline', 'Studio is not answering. Is driply-studio still running?');
  }
  let body = null;
  try { body = await res.json(); } catch (e) { /* not JSON */ }
  if (!res.ok) {
    const err = (body && body.error) || {};
    throw new ApiError(res.status, err.code || 'http_' + res.status, err.message || res.statusText);
  }
  return body;
}
function errorBox(e) {
  if (e.status === 401) {
    return h('div', { class: 'err' },
      'This page has no valid access token. Open the link that driply-studio printed when it started ',
      '(it ends with #token=…). Each start makes a new token.');
  }
  return h('div', { class: 'err', role: 'alert' }, (e.code ? e.code + ': ' : '') + e.message);
}

// ---------------------------------------------------------------------------
// Typed values (see src/values.rs): {t: "str"|"int"|..., v: ..., len, cut}
// ---------------------------------------------------------------------------
function cutNote(v, unit, onExpand) {
  if (!v.cut) return null;
  return h('span', { class: 'cut' }, `(showing part of ${fmtInt(v.len)} ${unit})`, ' ',
    onExpand ? h('button', { class: 'btn link sm', type: 'button', onclick: onExpand }, 'show all') : null);
}
function renderValue(v, onExpand, depth = 0) {
  switch (v.t) {
    case 'null': return h('span', { class: 't-null' }, 'null');
    case 'bool': return h('span', { class: 't-bool' }, String(v.v));
    case 'int': return h('span', { class: 't-int' }, v.v);
    case 'float': return h('span', { class: 't-float' }, typeof v.v === 'number' && Number.isInteger(v.v) ? v.v.toFixed(1) : String(v.v));
    case 'str': return h('span', {}, h('span', { class: 't-str' }, '"', v.v, '"'), cutNote(v, 'characters', onExpand));
    case 'bytes': return h('span', {}, h('span', { class: 'tag' }, `bytes · ${fmtInt(v.len)}`), h('span', { class: 't-bytes' }, v.v || '(empty)'), cutNote(v, 'bytes', onExpand));
    case 'list':
    case 'map': {
      const isMap = v.t === 'map';
      const items = v.v.map((item, i) => isMap
        ? h('li', {}, h('span', { class: 'key' }, item[0]), ': ', renderValue(item[1], onExpand, depth + 1))
        : h('li', {}, h('span', { class: 'muted' }, String(i)), ': ', renderValue(item, onExpand, depth + 1)));
      const label = isMap ? `map · ${fmtInt(v.len)} ${v.len === 1 ? 'field' : 'fields'}` : `list · ${fmtInt(v.len)} ${v.len === 1 ? 'item' : 'items'}`;
      if (v.len === 0) return h('span', { class: 'muted' }, isMap ? '{} (empty map)' : '[] (empty list)');
      const d = h('details', depth < 2 ? { open: true } : {}, h('summary', {}, label), h('ul', { class: 'tree' }, items),
        v.cut ? h('div', {}, cutNote(v, isMap ? 'fields' : 'items', onExpand)) : null);
      return d;
    }
    default: return h('span', { class: 'muted' }, '?');
  }
}
// One line of plain text for table cells.
function previewText(v, room = 160) {
  switch (v.t) {
    case 'null': return 'null';
    case 'bool': return String(v.v);
    case 'int': return v.v;
    case 'float': return String(v.v);
    case 'str': return JSON.stringify(v.v.length > room ? v.v.slice(0, room) + '…' : v.v);
    case 'bytes': return `<${fmtInt(v.len)} bytes>`;
    case 'list': return '[' + v.v.slice(0, 6).map((x) => previewText(x, 40)).join(', ') + (v.len > 6 ? ', …' : '') + ']';
    case 'map': return '{' + v.v.slice(0, 6).map(([k, x]) => k + ': ' + previewText(x, 40)).join(', ') + (v.len > 6 ? ', …' : '') + '}';
    default: return '?';
  }
}
function valueCell(v) { return h('td', { class: 'preview', title: previewText(v, 400) }, previewText(v)); }
function typeTag(v) { return h('span', { class: 'tag' }, v.t); }

function table(headers, rows, emptyText) {
  if (!rows.length) return h('div', { class: 'empty' }, emptyText || 'Nothing here.');
  return h('div', { class: 'tw' }, h('table', {},
    h('thead', {}, h('tr', {}, headers.map((x) => typeof x === 'string' ? h('th', {}, x) : x))),
    h('tbody', {}, rows)));
}
function card(title, actions, ...body) {
  return h('section', { class: 'card' },
    h('header', {}, h('h2', {}, title), actions ? h('div', { class: 'acts' }, actions) : null),
    ...body);
}
function head(title, sub, actions) {
  return h('div', { class: 'head' }, h('div', {}, h('h1', {}, title), sub ? h('p', { class: 'sub' }, sub) : null),
    actions ? h('div', { class: 'acts' }, actions) : null);
}
function loading() { return h('div', { class: 'empty' }, 'Loading…'); }

// ---------------------------------------------------------------------------
// Screens
// ---------------------------------------------------------------------------
async function screenOverview() {
  show(head('Overview', 'What this database file holds.'), loading());
  const [o, info] = await Promise.all([api('overview'), api('info')]);
  const ws = o.workspaces[0];
  const total = ws.collections.reduce((a, c) => a + c.records, 0);
  const more = (x) => (x.more ? '+' : '');
  const tile = (k, v, href) => h(href ? 'a' : 'div', { class: 'tile', href }, h('div', { class: 'k' }, k), h('div', { class: 'v' }, v));
  show(
    head('Overview', `Workspace ${ws.id} in ${info.file}. Counts stop at ${fmtInt(o.count_cap)} per item (shown as N+).`),
    h('div', { class: 'tiles' },
      tile('Collections', fmtInt(ws.collections.length)),
      tile('Records', fmtInt(total) + (ws.collections.some((c) => c.more) ? '+' : '')),
      tile('Streams', fmtInt(ws.streams.length)),
      tile('Memories', fmtInt(ws.memories.count) + more(ws.memories)),
      tile('Checkpoints', fmtInt(ws.checkpoints.count) + more(ws.checkpoints)),
      tile('Tasks', fmtInt(ws.tasks.count) + more(ws.tasks)),
      tile('Encryption', info.encrypted ? 'On' : 'Off'),
      tile('Size on disk', fmtBytes(info.disk_bytes))),
    h('div', { class: 'grid g2' },
      card(`Workspace ${ws.id} · collections`, null, table(['Collection', h('th', { class: 'num' }, 'Records')],
        ws.collections.map((c) => h('tr', { class: 'click', onclick: () => go('#/collections/' + encodeURIComponent(c.name)) },
          h('td', {}, h('a', { href: '#/collections/' + encodeURIComponent(c.name) }, c.name), c.memory ? h('span', { class: 'pill acc' }, ' memory') : null),
          h('td', { class: 'num' }, fmtInt(c.records) + more(c)))), 'No collections yet.')),
      card(`Workspace ${ws.id} · streams`, null, table(['Stream', h('th', { class: 'num' }, 'Head (last seq)')],
        ws.streams.map((s) => h('tr', { class: 'click', onclick: () => go('#/streams/' + encodeURIComponent(s.name)) },
          h('td', {}, h('a', { href: '#/streams/' + encodeURIComponent(s.name) }, s.name)),
          h('td', { class: 'num' }, fmtInt(s.head)))), 'No streams yet.'))));
}

async function screenCollections(name) {
  const o = await api('overview');
  const cols = o.workspaces[0].collections;
  if (!name) {
    if (!cols.length) return show(head('Collections'), h('div', { class: 'card empty' }, 'This database has no collections.'));
    name = cols[0].name;
  }
  const picker = h('select', { 'aria-label': 'Collection', onchange: (e) => go('#/collections/' + encodeURIComponent(e.target.value)) },
    cols.map((c) => h('option', { value: c.name, selected: c.name === name }, `${c.name} (${fmtInt(c.records)}${c.more ? '+' : ''})`)));
  const tableBox = h('div', {}, loading());
  const viewer = h('div', { class: 'viewer' }, h('section', { class: 'card' }, h('div', { class: 'empty' }, 'Choose a record to see its value.')));
  const pageSize = 50;
  const cursors = [null]; // cursors[i] = "after" for page i
  let page = 0;
  const pagerInfo = h('span', { class: 'muted small' });
  const prev = h('button', { class: 'btn sm', type: 'button', onclick: () => { page--; load(); } }, '← Previous');
  const next = h('button', { class: 'btn sm', type: 'button', onclick: () => { page++; load(); } }, 'Next →');
  let selected = null;

  async function load() {
    clear(tableBox).appendChild(loading());
    try {
      const r = await api('records', { collection: name, after: cursors[page], limit: pageSize });
      cursors[page + 1] = r.next;
      const rows = r.rows.map((rec) => {
        const tr = h('tr', { class: 'click', tabindex: 0 },
          h('td', { class: 'id', title: rec.id }, rec.id), h('td', { class: 'num' }, fmtInt(rec.version)), valueCell(rec.value));
        const open = () => { if (selected) selected.classList.remove('sel'); selected = tr; tr.classList.add('sel'); openRecord(rec.id, false); };
        tr.addEventListener('click', open);
        tr.addEventListener('keydown', (e) => { if (e.key === 'Enter') open(); });
        return tr;
      });
      clear(tableBox).appendChild(table(['ID', h('th', { class: 'num' }, 'Version'), 'Value'], rows, 'No records.'));
      prev.disabled = page === 0;
      next.disabled = !r.next;
      pagerInfo.textContent = `Page ${page + 1} · ${r.rows.length} records · ordered by ID`;
    } catch (e) { clear(tableBox).appendChild(errorBox(e)); }
  }
  async function openRecord(id, full) {
    clear(viewer).appendChild(h('section', { class: 'card' }, loading()));
    try {
      const r = await api('record', { collection: name, id, full: full ? 1 : '' });
      const body = r.found
        ? h('div', { class: 'body' },
          h('dl', { class: 'kv' }, h('dt', {}, 'ID'), h('dd', { class: 'mono' }, r.id), h('dt', {}, 'Version'), h('dd', {}, fmtInt(r.version)),
            h('dt', {}, 'Type'), h('dd', {}, typeTag(r.value))),
          h('div', { class: 'val' }, renderValue(r.value, full ? null : () => openRecord(id, true))),
          full ? h('p', { class: 'muted small' }, 'Showing the whole value (up to Studio’s response size limit).') : null)
        : h('div', { class: 'empty' }, 'This record no longer exists.');
      clear(viewer).appendChild(h('section', { class: 'card' }, h('header', {}, h('h2', {}, 'Record'), h('span', { class: 'muted mono small' }, `${name} / ${id}`)), body));
    } catch (e) { clear(viewer).appendChild(errorBox(e)); }
  }
  show(head(name, 'Records in ID order. Click a row to open the record.', h('label', { class: 'f' }, 'Collection', picker)),
    h('div', { class: 'split' },
      h('section', { class: 'card' }, tableBox, h('div', { class: 'pager' }, prev, next, pagerInfo)),
      viewer));
  await load();
}

const EXAMPLES = [
  ['from people | filter age > $min | sort age desc', '{"min": 40}'],
  ['from tickets | filter status == "open" | limit 10', ''],
  ['from tickets | count', ''],
  ['from people | select name, address | limit 5', ''],
];

async function screenQuery() {
  const saved = JSON.parse(sessionStorage.getItem('driply-studio-query') || 'null');
  const q = h('textarea', { rows: 4, spellcheck: 'false', 'aria-label': 'DriplyQL query' });
  q.value = saved ? saved.q : EXAMPLES[0][0];
  const params = h('textarea', { rows: 2, spellcheck: 'false', 'aria-label': 'Parameters as JSON', placeholder: '{"min": 21}' });
  params.value = saved ? saved.p : EXAMPLES[0][1];
  const out = h('div', {});
  const plan = h('div', {});
  async function run(kind) {
    sessionStorage.setItem('driply-studio-query', JSON.stringify({ q: q.value, p: params.value }));
    const target = kind === 'explain' ? plan : out;
    clear(target).appendChild(loading());
    try {
      const r = await api(kind, { q: q.value, params: params.value.trim() });
      if (kind === 'explain') {
        clear(plan).appendChild(card('Plan (explain)', null, h('div', { class: 'body' }, h('pre', { class: 'plan' }, r.plan))));
        return;
      }
      if (r.count !== undefined) {
        clear(out).appendChild(card('Result', h('span', { class: 'muted small' }, `${fmtInt(r.scanned)} records read · ${r.elapsed_ms.toFixed(1)} ms`),
          h('div', { class: 'body' }, h('div', { class: 'tile' }, h('div', { class: 'k' }, 'count'), h('div', { class: 'v' }, fmtInt(r.count))))));
        return;
      }
      const rows = r.rows.map((row) => h('tr', {}, h('td', { class: 'id' }, row.id), h('td', { class: 'num' }, fmtInt(row.version)),
        r.columns.map((c) => (row.fields[c] ? valueCell(row.fields[c]) : h('td', { class: 'muted' }, '—')))));
      const meta = `${fmtInt(r.total_rows)} rows · ${fmtInt(r.scanned)} records read · ${r.elapsed_ms.toFixed(1)} ms`;
      clear(out).appendChild(card('Result', h('span', { class: 'muted small' }, meta),
        r.truncated ? h('div', { class: 'body' }, h('div', { class: 'note' }, `Showing the first ${fmtInt(r.rows.length)} of ${fmtInt(r.total_rows)} rows. Add | limit to narrow the query.`)) : null,
        table(['id', h('th', { class: 'num' }, '_version'), ...r.columns], rows, 'No rows matched.')));
    } catch (e) { clear(target).appendChild(errorBox(e)); }
  }
  q.addEventListener('keydown', (e) => { if (e.key === 'Enter' && (e.ctrlKey || e.metaKey)) { e.preventDefault(); run('query'); } });
  show(head('Query', 'DriplyQL: from <collection> | filter field op $param | select … | sort field [desc] | limit n | count. User values go in parameters, never in the query text.'),
    card('Query editor', h('span', { class: 'muted small' }, 'Ctrl+Enter runs'),
      h('div', { class: 'body' },
        h('label', { class: 'f' }, 'Query', q),
        h('label', { class: 'f' }, 'Parameters (JSON object, optional)', params),
        h('div', { class: 'row' },
          h('button', { class: 'btn pri', type: 'button', onclick: () => run('query') }, 'Run'),
          h('button', { class: 'btn', type: 'button', onclick: () => run('explain') }, 'Explain'),
          h('span', { class: 'muted small' }, 'Examples:'),
          h('div', { class: 'chips' }, EXAMPLES.map(([text, p]) => h('button', { class: 'btn sm', type: 'button',
            onclick: () => { q.value = text; params.value = p; run('query'); } }, text.split('|').slice(1, 2).join('').trim() || text)))))),
    plan, out);
}

function memoryCard(m, score) {
  if (m.error) return h('div', { class: 'mem' }, h('span', { class: 'mono' }, m.memory_id), h('div', { class: 'err' }, m.error));
  const status = m.verification_status;
  const statusClass = status === 'verified' ? 'ok' : status === 'disputed' ? 'bad' : 'warn';
  return h('article', { class: 'mem' },
    h('div', { class: 'row' },
      h('span', { class: 'pill acc' }, m.kind), h('span', { class: 'pill' }, 'scope: ', m.scope), h('span', { class: 'pill ' + statusClass }, status),
      score !== undefined ? h('span', { class: 'pill info' }, 'score ' + score.toFixed(3)) : null,
      h('span', { class: 'muted small mono' }, m.memory_id)),
    h('div', { class: 'content' }, m.content.v, m.content.cut ? h('span', { class: 'cut' }, `(first ${fmtInt(m.content.v.length)} of ${fmtInt(m.content.len)} characters)`) : null),
    h('div', { class: 'meta' },
      h('span', {}, 'confidence ', h('span', { class: 'bar', title: String(m.confidence) }, barFill(m.confidence)), ' ', m.confidence.toFixed(2)),
      h('span', {}, 'observed ', fmtTime(m.observed_at)),
      h('span', {}, 'owner ', m.owner_id),
      m.expires_at ? h('span', {}, 'expires ', fmtTime(m.expires_at)) : null,
      m.content_ref ? h('span', {}, 'content ref ', m.content_ref) : null,
      m.embedding_model_id ? h('span', {}, 'embedding ', m.embedding_model_id) : null,
      h('span', {}, 'v', fmtInt(m.version))),
    h('div', { class: 'meta' }, h('span', {}, 'Provenance:'), m.source_refs.length
      ? m.source_refs.map((s) => h('span', { class: 'pill mono' }, s))
      : h('span', { class: 'muted' }, 'no source references')));
}
function barFill(x) { const i = document.createElement('i'); i.style.width = Math.max(0, Math.min(1, x)) * 100 + '%'; return i; }

async function screenMemory() {
  const scope = h('input', { type: 'text', 'aria-label': 'Scope', placeholder: 'agent:support', value: sessionStorage.getItem('driply-studio-scope') || '' });
  const query = h('input', { type: 'search', 'aria-label': 'Recall query', placeholder: 'words to look for' });
  const hits = h('div', {});
  const list = h('div', { class: 'grid' }, loading());
  const cursors = [null]; let page = 0;
  const prev = h('button', { class: 'btn sm', type: 'button', onclick: () => { page--; loadList(); } }, '← Previous');
  const next = h('button', { class: 'btn sm', type: 'button', onclick: () => { page++; loadList(); } }, 'Next →');
  async function recall(e) {
    if (e) e.preventDefault();
    sessionStorage.setItem('driply-studio-scope', scope.value);
    clear(hits).appendChild(loading());
    try {
      const r = await api('recall', { scope: scope.value, q: query.value, limit: 10 });
      clear(hits).appendChild(card('Recall results', h('span', { class: 'muted small' },
        `${r.hits.length} hits · ${fmtInt(r.scanned)} memories examined${r.scan_truncated ? ' (limit reached; some not examined)' : ''} · ${r.elapsed_ms.toFixed(1)} ms`),
        h('div', { class: 'body' }, r.hits.length ? r.hits.map((x) => memoryCard(x.memory, x.score)) : h('div', { class: 'empty' }, 'No memory in this scope matches.'))));
    } catch (err) { clear(hits).appendChild(errorBox(err)); }
  }
  async function loadList() {
    clear(list).appendChild(loading());
    try {
      const r = await api('memory', { after: cursors[page], limit: 20 });
      cursors[page + 1] = r.next;
      clear(list);
      append(list, r.rows.length ? r.rows.map((m) => memoryCard(m)) : h('div', { class: 'empty' }, 'No memory records (collection _memory).'));
      prev.disabled = page === 0; next.disabled = !r.next;
    } catch (e) { clear(list).appendChild(errorBox(e)); }
  }
  show(head('Memory', 'Memory records with their provenance. Recall ranks the memories of one scope by keyword relevance (BM25), exactly as agents see them.'),
    card('Recall', null, h('form', { class: 'body', onsubmit: recall },
      h('div', { class: 'row' }, h('label', { class: 'f' }, 'Scope', scope), h('label', { class: 'f grow' }, 'Query', query),
        h('button', { class: 'btn pri', type: 'submit' }, 'Recall')))),
    hits,
    card('All memory records', h('div', { class: 'row' }, prev, next), h('div', { class: 'body' }, list)));
  await loadList();
}

async function screenStreams(name) {
  const r = await api('streams');
  const overview = card('Streams', null, table(['Stream', h('th', { class: 'num' }, 'First seq'), h('th', { class: 'num' }, 'Head'), 'Consumers (acknowledged offset · lag)'],
    r.streams.map((s) => h('tr', { class: 'click' + (s.name === name ? ' sel' : ''), onclick: () => go('#/streams/' + encodeURIComponent(s.name)) },
      h('td', {}, h('a', { href: '#/streams/' + encodeURIComponent(s.name) }, s.name)),
      h('td', { class: 'num' }, s.first === null ? '—' : fmtInt(s.first)),
      h('td', { class: 'num' }, fmtInt(s.head)),
      h('td', {}, s.consumers.length ? h('div', { class: 'chips' }, s.consumers.map((c) => h('span', { class: 'pill ' + (c.lag ? 'warn' : 'ok') },
        c.name, ' @ ', fmtInt(c.offset), ' · lag ', fmtInt(c.lag)))) : h('span', { class: 'muted' }, 'none')))), 'No streams.'));
  if (!name) return show(head('Streams', 'Append-only event streams. A consumer’s offset is the last sequence number it acknowledged.'), overview);
  const stream = r.streams.find((s) => s.name === name);
  const box = h('div', {}, loading());
  const cursors = [0]; let page = 0;
  const prev = h('button', { class: 'btn sm', type: 'button', onclick: () => { page--; load(); } }, '← Previous');
  const next = h('button', { class: 'btn sm', type: 'button', onclick: () => { page++; load(); } }, 'Next →');
  const consumersAt = {};
  for (const c of (stream ? stream.consumers : [])) (consumersAt[c.offset] = consumersAt[c.offset] || []).push(c.name);
  async function load() {
    clear(box).appendChild(loading());
    try {
      const e = await api('events', { stream: name, after: cursors[page], limit: 50 });
      cursors[page + 1] = e.next;
      clear(box).appendChild(table([h('th', { class: 'num' }, 'Seq'), 'Event ID', 'Payload', 'Consumers here'],
        e.events.map((ev) => h('tr', {}, h('td', { class: 'num' }, fmtInt(ev.seq)), h('td', { class: 'id' }, ev.event_id), valueCell(ev.payload),
          h('td', {}, (consumersAt[ev.seq] || []).map((c) => h('span', { class: 'pill acc' }, c, ' ✓'))))), 'No events (none yet, or trimmed).'));
      prev.disabled = page === 0; next.disabled = !e.next;
    } catch (err) { clear(box).appendChild(errorBox(err)); }
  }
  show(head(`Stream ${name}`, 'Events in sequence order. “✓” marks the last event each consumer acknowledged.'), overview,
    card(`Events of ${name}`, h('div', { class: 'row' }, prev, next), box));
  await load();
}

function statusPill(t) {
  if (t.status === 'leased' && t.lease_expired) return h('span', { class: 'pill bad' }, 'leased · expired');
  const cls = { pending: 'info', leased: 'acc', completed: 'ok', failed: 'bad', uncertain: 'warn' }[t.status] || '';
  return h('span', { class: 'pill ' + cls }, t.status);
}
async function screenAgents() {
  const cpBox = h('div', {}, loading());
  const taskBox = h('div', {}, loading());
  show(head('Agent state', 'Checkpoints (compare-and-set versions per agent) and leased tasks with their holder and fencing token. A worker must present the current fencing token to finish a task.'),
    card('Checkpoints', null, cpBox), card('Tasks and leases', null, taskBox));
  async function pageOf(endpoint, box, render, headers, empty) {
    const cursors = [null]; let page = 0;
    const prev = h('button', { class: 'btn sm', type: 'button', onclick: () => { page--; load(); } }, '← Previous');
    const next = h('button', { class: 'btn sm', type: 'button', onclick: () => { page++; load(); } }, 'Next →');
    async function load() {
      try {
        const r = await api(endpoint, { after: cursors[page], limit: 50 });
        cursors[page + 1] = r.next;
        prev.disabled = page === 0; next.disabled = !r.next;
        clear(box);
        append(box, table(headers, r.rows.map((x) => render(x, r)), empty), (r.next || page) ? h('div', { class: 'pager' }, prev, next) : null);
      } catch (e) { clear(box).appendChild(errorBox(e)); }
    }
    await load();
  }
  await Promise.all([
    pageOf('checkpoints', cpBox, (c) => h('tr', {}, h('td', { class: 'id' }, c.agent), h('td', { class: 'num' }, fmtInt(c.version)), valueCell(c.payload)),
      ['Agent', h('th', { class: 'num' }, 'Version'), 'Payload'], 'No checkpoints.'),
    pageOf('tasks', taskBox, (t, r) => h('tr', {},
      h('td', { class: 'id' }, t.id), h('td', {}, statusPill(t)), h('td', { class: 'nowrap' }, t.holder || h('span', { class: 'muted' }, '—')),
      h('td', { class: 'num mono' }, t.fencing_token ? fmtInt(t.fencing_token) : '—'),
      h('td', { class: 'small' }, t.status === 'leased' ? [fmtTime(t.lease_expires_ms), h('br'), h('span', { class: 'muted' }, fmtIn(t.lease_expires_ms - r.now_ms))] : '—'),
      h('td', { class: 'num' }, fmtInt(t.version)), valueCell(t.intent), valueCell(t.outcome), valueCell(t.payload)),
    ['Task', 'Status', 'Holder', h('th', { class: 'num' }, 'Fencing token'), 'Lease expires', h('th', { class: 'num' }, 'Version'), 'Intent', 'Outcome', 'Payload'], 'No tasks.'),
  ]);
}

async function screenInfo() {
  const i = await api('info');
  const row = (k, v) => [h('dt', {}, k), h('dd', {}, v)];
  show(head('Database info', 'About the file Studio is showing.'),
    h('div', { class: 'grid g2' },
      card('Database', null, h('div', { class: 'body' }, h('dl', { class: 'kv' },
        row('File', h('span', { class: 'mono' }, i.file)),
        row('Backend (engine)', i.backend),
        row('Format version', String(i.format_version)),
        row('Workspace', String(i.workspace)),
        row('Catalog version', String(i.catalog_version)),
        row('Encryption at rest', i.encrypted ? h('span', { class: 'pill ok' }, 'on') : h('span', { class: 'pill warn' }, 'off')),
        row('Size on disk', `${fmtBytes(i.disk_bytes)} (${fmtInt(i.disk_bytes)} bytes)`),
        row('Stored data (logical)', `${fmtBytes(i.logical_bytes)} (${fmtInt(i.logical_bytes)} bytes)`),
        row('Collections / streams', `${i.collections} / ${i.streams}`),
        row('Opened', h('span', { class: 'pill ro' }, 'read-only'))))),
      card('Studio limits', null, h('div', { class: 'body' }, h('dl', { class: 'kv' },
        row('Rows per page (max)', fmtInt(i.limits.page_max)),
        row('Query rows shown (max)', fmtInt(i.limits.query_rows)),
        row('Records a query may read', fmtInt(i.limits.query_scan_rows)),
        row('Query time limit', `${i.limits.query_time_ms / 1000} s`),
        row('Request time limit', `${i.limits.request_time_ms / 1000} s`),
        row('Largest response', fmtBytes(i.limits.response_bytes)),
        row('Studio version', i.studio_version)),
        h('p', { class: 'muted small' }, 'Long values are cut in lists and tables; open a record and use “show all” to see the rest.')))));
}

// ---------------------------------------------------------------------------
// Router and theme
// ---------------------------------------------------------------------------
function go(hash) { if (location.hash === hash) route(); else location.hash = hash; }
async function route() {
  const parts = (location.hash.replace(/^#\/?/, '') || 'overview').split('/');
  const [screen, arg] = [parts[0], parts[1] ? decodeURIComponent(parts[1]) : null];
  for (const a of document.querySelectorAll('#nav a')) {
    if (a.dataset.route === screen) a.setAttribute('aria-current', 'page'); else a.removeAttribute('aria-current');
  }
  const screens = { overview: screenOverview, collections: screenCollections, query: screenQuery, memory: screenMemory, streams: screenStreams, agents: screenAgents, info: screenInfo };
  const fn = screens[screen] || screenOverview;
  try { await fn(arg); } catch (e) { show(errorBox(e)); }
}
function applyTheme(choice) {
  if (choice === 'system') document.documentElement.removeAttribute('data-theme');
  else document.documentElement.setAttribute('data-theme', choice);
  for (const b of document.querySelectorAll('[data-theme-choice]')) b.setAttribute('aria-pressed', String(b.dataset.themeChoice === choice));
  localStorage.setItem('driply-studio-theme', choice);
}
for (const b of document.querySelectorAll('[data-theme-choice]')) b.addEventListener('click', () => applyTheme(b.dataset.themeChoice));
applyTheme(localStorage.getItem('driply-studio-theme') || 'system');
window.addEventListener('hashchange', route);

(async function start() {
  try {
    const i = await api('info');
    document.getElementById('foot-file').textContent = i.file;
    document.getElementById('top-file').textContent = `${i.file} · ${i.backend} · ${i.encrypted ? 'encrypted' : 'not encrypted'}`;
    document.title = `${i.file} · Driply Studio`;
  } catch (e) { /* the screen below shows the error */ }
  route();
})();
