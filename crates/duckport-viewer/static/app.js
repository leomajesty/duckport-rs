// duckport viewer: single-page app. Routes live in the URL hash so a view can be
// shared as a link:  #/   #/table/<name>?symbol=&from=&to=&limit=
//                    #/chart/<name>?symbol=&range=7d|from=&to=&bucket=&col=&symbols=
// All times are UTC. Text from the database is only ever set as textContent.
'use strict';

const $view = document.getElementById('view');
const $health = document.getElementById('health');

// ─── helpers ────────────────────────────────────────────────────────────────

function h(tag, attrs, ...kids) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v == null || v === false) continue;
    if (k === 'class') e.className = v;
    else if (k.startsWith('on')) e.addEventListener(k.slice(2), v);
    else if (k === 'value') e.value = v;
    else e.setAttribute(k, v === true ? '' : v);
  }
  for (const kid of kids.flat()) {
    if (kid == null || kid === false) continue;
    e.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return e;
}

async function api(path, params) {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params || {})) {
    if (v != null && v !== '') qs.set(k, v);
  }
  const url = path + (qs.toString() ? '?' + qs : '');
  const res = await fetch(url, { headers: { Accept: 'application/json' } });
  let body = null;
  try { body = await res.json(); } catch (_) { /* not JSON */ }
  if (!res.ok) throw new Error((body && body.error) || `${res.status} ${res.statusText}`);
  return body;
}

const BUCKETS = { 60: '1m', 300: '5m', 900: '15m', 1800: '30m', 3600: '1h', 14400: '4h', 86400: '1d', 604800: '1w' };
function bucketLabel(s) {
  if (BUCKETS[s]) return BUCKETS[s];
  if (s % 604800 === 0) return `${s / 604800}w`;
  if (s % 86400 === 0) return `${s / 86400}d`;
  if (s % 3600 === 0) return `${s / 3600}h`;
  if (s % 60 === 0) return `${s / 60}m`;
  return `${s}s`;
}

const pad = (n) => String(n).padStart(2, '0');
function fmtTime(ms, withSeconds) {
  if (ms == null) return '—';
  const d = new Date(ms);
  const s = `${d.getUTCFullYear()}-${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())} ${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
  return withSeconds ? s + ':' + pad(d.getUTCSeconds()) : s;
}
function toInput(ms) { return ms == null ? '' : new Date(ms).toISOString().slice(0, 16); }
function fromInput(v) { if (!v) return null; const t = Date.parse(v + ':00Z'); return Number.isNaN(t) ? null : t; }

function fmtAgo(ms) {
  if (ms == null) return '—';
  let s = Math.max(0, Math.round(ms / 1000));
  if (s < 60) return `${s}s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m}m`;
  const hh = Math.floor(m / 60);
  if (hh < 48) return `${hh}h${pad(m % 60)}m`;
  return `${Math.floor(hh / 24)}d${hh % 24}h`;
}
function fmtCount(n) {
  if (n == null) return '—';
  if (n >= 1e9) return (n / 1e9).toFixed(2) + ' B';
  if (n >= 1e6) return (n / 1e6).toFixed(1) + ' M';
  if (n >= 1e4) return (n / 1e3).toFixed(0) + ' K';
  return n.toLocaleString('en-US');
}
function fmtNum(v) {
  if (v == null || Number.isNaN(v)) return '—';
  const a = Math.abs(v);
  if (a !== 0 && (a < 1e-4 || a >= 1e15)) return v.toExponential(4);
  if (a >= 1e9) return (v / 1e9).toFixed(2) + 'B';
  if (a >= 1e6) return (v / 1e6).toFixed(2) + 'M';
  if (a >= 1e4) return v.toFixed(0);
  if (a >= 1) return String(+v.toFixed(4));
  return String(+v.toPrecision(5));
}
function fmtPeriod(s) { return s ? bucketLabel(s) : '—'; }

function cssVar(name) { return getComputedStyle(document.documentElement).getPropertyValue(name).trim(); }

function errorBox(e) { return h('div', { class: 'error' }, String(e && e.message || e)); }

function downloadCsv(filename, header, rows) {
  const esc = (v) => {
    if (v == null) return '';
    const s = String(v);
    return /[",\n\r]/.test(s) ? '"' + s.replace(/"/g, '""') + '"' : s;
  };
  const text = [header, ...rows].map((r) => r.map(esc).join(',')).join('\n') + '\n';
  const url = URL.createObjectURL(new Blob(['﻿' + text], { type: 'text/csv;charset=utf-8' }));
  const a = h('a', { href: url, download: filename });
  document.body.append(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(url), 1000);
}

// ─── routing ────────────────────────────────────────────────────────────────

function parseHash() {
  const raw = location.hash.replace(/^#/, '') || '/';
  const [path, qs] = raw.split('?');
  const parts = path.split('/').filter(Boolean).map(decodeURIComponent);
  return { view: parts[0] || 'overview', name: parts[1] || null, params: Object.fromEntries(new URLSearchParams(qs || '')) };
}
function hashFor(view, name, params) {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params || {})) if (v != null && v !== '') qs.set(k, v);
  return '#/' + view + (name ? '/' + encodeURIComponent(name) : '') + (qs.toString() ? '?' + qs : '');
}
function go(view, name, params) {
  const target = hashFor(view, name, params);
  if (location.hash === target) render(); else location.hash = target;
}

let renderToken = 0;
let activeChart = null;
function destroyChart() { if (activeChart) { activeChart.destroy(); activeChart = null; } }

async function render() {
  const token = ++renderToken;
  destroyChart();
  const r = parseHash();
  for (const a of document.querySelectorAll('#nav a')) a.classList.toggle('on', a.dataset.v === r.view);
  $view.replaceChildren(h('div', { class: 'loading' }, '加载中…'));
  try {
    if (r.view === 'table') await renderTable(token, r.name, r.params);
    else if (r.view === 'chart') await renderChart(token, r.name, r.params);
    else await renderOverview(token);
  } catch (e) {
    if (token === renderToken) $view.replaceChildren(errorBox(e));
  }
}
window.addEventListener('hashchange', render);

// ─── catalog (overview payload, cached for a minute) ────────────────────────

let overviewCache = null;
async function overview(force) {
  if (!force && overviewCache && Date.now() - overviewCache.at < 60000) return overviewCache.data;
  const data = await api('/api/overview', force ? { refresh: 1 } : {});
  overviewCache = { at: Date.now(), data };
  updateHealth(data);
  return data;
}

function markState(w, table, now) {
  if (w.duck_ms == null) return 'na';
  const lag = now - w.duck_ms;
  const limit = w.max_lag_seconds ? w.max_lag_seconds * 1000
    : table && table.period_seconds ? (3 * table.period_seconds + 300) * 1000 : 86400000;
  return lag <= limit ? 'ok' : 'bad';
}

function updateHealth(data) {
  const byName = Object.fromEntries(data.tables.map((t) => [t.name, t]));
  const states = data.watermarks.map((w) => markState(w, byName[w.table], data.now_ms));
  const ok = states.filter((s) => s === 'ok').length;
  const sv = data.server && data.server.server_version;
  $health.replaceChildren(
    data.server && data.server.error
      ? h('span', { class: 'bad' }, '● 服务端不可达')
      : h('span', { class: ok === states.length ? 'ok' : 'bad' }, `● 水位 ${ok}/${states.length} 正常`),
    sv ? `  ·  server v${sv}` : '',
  );
}
setInterval(() => { overview(true).catch(() => {}); }, 60000);

function tableSide(tables, current, view, filter, badge) {
  const list = tables.filter(filter || (() => true));
  return h('aside', { class: 'side' },
    h('div', { class: 'head' }, view === 'chart' ? '可画图的表' : '表（data）'),
    list.length ? list.map((t) => h('a', { href: hashFor(view, t.name), class: t.name === current ? 'on' : null },
      h('span', null, t.name), badge ? h('span', { class: 'badge' }, badge(t)) : null))
      : h('div', { class: 'head' }, '（无）'));
}

// ─── overview ───────────────────────────────────────────────────────────────

async function renderOverview(token) {
  const data = await overview(true);
  if (token !== renderToken) return;
  const byName = Object.fromEntries(data.tables.map((t) => [t.name, t]));
  const sv = data.server || {};

  const marks = h('div', { class: 'plain' }, h('table', null,
    h('thead', null, h('tr', null, ['表', '写入方', '水位 (UTC)', '滞后', '状态'].map((x) => h('th', null, x)))),
    h('tbody', null, data.watermarks.map((w) => {
      const st = markState(w, byName[w.table], data.now_ms);
      return h('tr', null,
        h('td', null, byName[w.table] ? h('a', { href: hashFor('table', w.table) }, w.table) : w.table),
        h('td', null, w.ingestor || '—'),
        h('td', { class: 'mono' }, fmtTime(w.duck_ms)),
        h('td', { class: 'num' }, w.duck_ms == null ? '—' : fmtAgo(data.now_ms - w.duck_ms)),
        h('td', null, h('span', { class: 'tag ' + st }, st === 'ok' ? '正常' : st === 'bad' ? '滞后' : '无')));
    }))));

  const tables = h('div', { class: 'plain' }, h('table', null,
    h('thead', null, h('tr', null, ['表', '估计行数', '列', '写入插件', '版本', '周期', '时间列', ''].map((x) => h('th', null, x)))),
    h('tbody', null, data.tables.map((t) => h('tr', null,
      h('td', null, h('a', { href: hashFor('table', t.name) }, t.name)),
      h('td', { class: 'num' }, fmtCount(t.est_rows)),
      h('td', { class: 'num' }, t.columns.length),
      h('td', null, t.writer || '—'),
      h('td', null, t.writer_version || '—'),
      h('td', null, fmtPeriod(t.period_seconds)),
      h('td', { class: 'mono' }, t.time_column || '—'),
      h('td', null, chartable(t) ? h('a', { href: hashFor('chart', t.name) }, t.ohlc ? 'K 线' : '折线') : ''))))));

  $view.replaceChildren(
    h('h2', null, '服务'),
    h('div', { class: 'panel' },
      sv.error ? errorBox('duckport-server 不可达：' + sv.error)
        : h('div', null, `duckport-server v${sv.server_version || '?'}`,
          sv.catalog ? h('span', { class: 'muted' }, `  ·  catalog ${sv.catalog}`) : ''),
      h('div', { class: 'note' }, `viewer v${data.viewer_version} · 只读 · 页面时间均为 UTC · 刷新于 ${fmtTime(data.now_ms, true)}`)),
    h('h2', null, '水位'), marks,
    h('h2', null, `表（${data.tables.length}）`), tables);
}

function chartable(t) { return !!t.time_column && (t.ohlc || t.numeric_columns.length > 0); }

// ─── table browser ──────────────────────────────────────────────────────────

async function symbolList(table, el) {
  try {
    const r = await api('/api/symbols', { table });
    el.replaceChildren(...r.symbols.map((s) => h('option', { value: s })));
    return r.symbols;
  } catch (_) { return []; }
}

async function renderTable(token, name, p) {
  const data = await overview(false);
  if (token !== renderToken) return;
  const side = tableSide(data.tables, name, 'table', null, (t) => fmtCount(t.est_rows));
  const t = data.tables.find((x) => x.name === name);
  if (!t) {
    $view.replaceChildren(h('div', { class: 'layout' }, side,
      h('div', null, name ? errorBox(`没有这张表：data.${name}`) : h('div', { class: 'note' }, '从左侧选一张表。'))));
    return;
  }

  const listId = 'syms-' + Math.random().toString(36).slice(2);
  const datalist = h('datalist', { id: listId });
  const symIn = t.has_symbol ? h('input', { class: 'sym', list: listId, value: p.symbol || '', placeholder: '全部', autocomplete: 'off' }) : null;
  const fromIn = t.time_column ? h('input', { type: 'datetime-local', value: toInput(p.from ? +p.from : null) }) : null;
  const toIn = t.time_column ? h('input', { type: 'datetime-local', value: toInput(p.to ? +p.to : null) }) : null;
  const limitSel = h('select', null, [200, 500, 2000].map((n) => h('option', { value: n, selected: String(n) === (p.limit || '200') }, n)));
  const result = h('div', null, h('div', { class: 'loading' }, '查询中…'));
  let last = null;

  const submit = (e) => {
    if (e) e.preventDefault();
    go('table', t.name, {
      symbol: symIn ? symIn.value.trim().toUpperCase() : '',
      from: fromIn ? fromInput(fromIn.value) : '',
      to: toIn ? fromInput(toIn.value) : '',
      limit: limitSel.value,
    });
  };
  const exportCsv = () => {
    if (!last) return;
    downloadCsv(`${t.name}.csv`, last.columns.map((c) => c.name), last.rows);
  };

  const form = h('form', { class: 'controls', onsubmit: submit },
    symIn ? h('label', null, 'symbol', symIn) : null,
    fromIn ? h('label', null, '起（UTC）', fromIn) : null,
    toIn ? h('label', null, '止（UTC）', toIn) : null,
    h('label', null, '行数', limitSel),
    h('button', { class: 'primary', type: 'submit' }, '查询'),
    h('button', { type: 'button', onclick: exportCsv }, '导出 CSV'),
    chartable(t) ? h('a', { href: hashFor('chart', t.name, p.symbol ? (t.ohlc ? { symbol: p.symbol } : { symbols: p.symbol }) : {}) }, t.ohlc ? '看 K 线 →' : '画折线 →') : null,
    datalist);

  const schema = h('details', null, h('summary', null, `列（${t.columns.length}）`),
    h('div', { class: 'plain' }, h('table', null,
      h('thead', null, h('tr', null, h('th', null, '列名'), h('th', null, '类型'))),
      h('tbody', null, t.columns.map((c) => h('tr', null, h('td', { class: 'mono' }, c.name), h('td', { class: 'mono' }, c.ty)))))));

  $view.replaceChildren(h('div', { class: 'layout' }, side, h('div', null,
    h('div', { class: 'panel' },
      h('div', { class: 'title' }, h('h1', null, 'data.' + t.name),
        h('span', { class: 'muted small' }, `约 ${fmtCount(t.est_rows)} 行` + (t.time_column ? ` · 时间列 ${t.time_column}` : '') +
          (t.watermark_ms ? ` · 水位 ${fmtTime(t.watermark_ms)}` : ''))),
      form,
      t.time_column && t.est_rows > 5e6 ? h('div', { class: 'note' }, '大表：不带 symbol 时区间最长 1 天，带 symbol 时最长 31 天。默认显示水位前一小时。') : null,
      schema),
    result)));
  if (symIn) symbolList(t.name, datalist);

  try {
    const r = await api('/api/rows', { table: t.name, symbol: p.symbol, from: p.from, to: p.to, limit: p.limit });
    if (token !== renderToken) return;
    last = r;
    if (fromIn && r.from_ms != null) fromIn.value = toInput(r.from_ms);
    if (toIn && r.to_ms != null) toIn.value = toInput(r.to_ms);
    const types = r.columns.map((c) => c.type || '');
    const numeric = types.map((ty) => /INT|DOUBLE|FLOAT|DECIMAL|REAL/i.test(ty));
    const longText = r.columns.map((c, i) => !numeric[i] && r.rows.some((row) => row[i] && row[i].length > 60));
    result.replaceChildren(
      h('div', { class: 'note' }, `${r.rows.length} 行${r.truncated ? '（已截断）' : ''} · ${r.elapsed_ms} ms` + (t.time_column ? ' · 按时间倒序' : '')),
      r.rows.length === 0 ? h('div', { class: 'note' }, '这个条件下没有数据。') :
        h('div', { class: 'tbl-wrap' }, h('table', null,
          h('thead', null, h('tr', null, r.columns.map((c) => h('th', null, c.name, h('span', { class: 'ty' }, c.type || ''))))),
          h('tbody', null, r.rows.map((row) => h('tr', null, row.map((v, i) =>
            h('td', { class: v == null ? 'null' : numeric[i] ? 'num' : longText[i] ? 'wrap' : null }, v == null ? 'NULL' : v))))))));
  } catch (e) {
    if (token === renderToken) result.replaceChildren(errorBox(e));
  }
}

// ─── charts ─────────────────────────────────────────────────────────────────

const RANGES = [['1d', '1 天', 1], ['7d', '7 天', 7], ['30d', '30 天', 30], ['90d', '90 天', 90], ['1y', '1 年', 365], ['all', '全部', 3653]];
const PREFERRED = ['BTCUSDT', 'BTCUSDC', 'ETHUSDT'];

function chartRange(t, p) {
  if (p.from && p.to) return { from: +p.from, to: +p.to, preset: null };
  const key = p.range || '7d';
  const days = (RANGES.find((r) => r[0] === key) || RANGES[1])[2];
  const to = (t.watermark_ms || Date.now()) + 60000;
  return { from: to - days * 86400000, to, preset: key };
}

async function renderChart(token, name, p) {
  const data = await overview(false);
  if (token !== renderToken) return;
  const tables = data.tables.filter(chartable);
  const side = tableSide(tables, name, 'chart', null, (t) => (t.ohlc ? 'K 线' : '折线'));
  const t = tables.find((x) => x.name === name);
  if (!t) {
    $view.replaceChildren(h('div', { class: 'layout' }, side,
      h('div', null, name ? errorBox(`data.${name} 不能画图（没有时间列或数值列）`) : h('div', { class: 'note' }, '从左侧选一张表。'))));
    return;
  }

  const listId = 'syms-' + Math.random().toString(36).slice(2);
  const datalist = h('datalist', { id: listId });
  const range = chartRange(t, p);
  const base = t.period_seconds || 60;
  const set = (patch) => go('chart', t.name, Object.assign({}, p, patch));

  // symbol / column inputs
  let symIn = null, colSel = null;
  if (t.ohlc) {
    if (t.has_symbol) symIn = h('input', { class: 'sym', list: listId, value: p.symbol || '', placeholder: 'symbol', autocomplete: 'off' });
  } else {
    colSel = h('select', null, t.numeric_columns.map((c) => h('option', { value: c, selected: c === p.col }, c)));
    if (t.has_symbol) symIn = h('input', { class: 'syms', list: listId, value: p.symbols || '', placeholder: '最多 3 个，逗号分隔', autocomplete: 'off' });
  }
  const fromIn = h('input', { type: 'datetime-local', value: toInput(range.from) });
  const toIn = h('input', { type: 'datetime-local', value: toInput(range.to) });
  const bucketSel = h('select', null,
    h('option', { value: '' }, '自动'),
    Object.keys(BUCKETS).map(Number).filter((s) => s >= base && s % base === 0)
      .map((s) => h('option', { value: s, selected: String(s) === p.bucket }, bucketLabel(s))));

  const symValue = () => (symIn ? symIn.value.trim().toUpperCase() : '');
  const submit = (e) => {
    if (e) e.preventDefault();
    const patch = { bucket: bucketSel.value };
    if (t.ohlc) patch.symbol = symValue(); else { patch.symbols = symValue().replace(/\s+/g, ''); patch.col = colSel.value; }
    set(patch);
  };
  const applyDates = () => {
    const f = fromInput(fromIn.value), to = fromInput(toIn.value);
    if (f != null && to != null && f < to) set({ from: f, to, range: '' });
  };
  const presets = h('div', { class: 'seg' }, RANGES.map(([k, label]) =>
    h('button', { type: 'button', class: range.preset === k ? 'on' : null, onclick: () => set({ range: k, from: '', to: '' }) }, label)));

  const info = h('div', { class: 'note' });
  const box = h('div', { class: 'chart' }, h('div', { class: 'loading' }, '加载中…'));
  let lastData = null;
  const exportCsv = () => {
    const d = lastData;
    if (!d) return;
    if (t.ohlc) {
      const head = ['time_utc', 'open', 'high', 'low', 'close'].concat(d.v ? [d.volume_column || 'volume'] : []);
      downloadCsv(`${t.name}_${p.symbol || ''}_${bucketLabel(d.bucket)}.csv`, head,
        d.t.map((x, i) => [fmtTime(x, true), d.o[i], d.h[i], d.l[i], d.c[i]].concat(d.v ? [d.v[i]] : [])));
    } else {
      downloadCsv(`${t.name}_${d.column}_${bucketLabel(d.bucket)}.csv`, ['time_utc'].concat(d.series.map((s) => s.name)),
        d.t.map((x, i) => [fmtTime(x, true)].concat(d.series.map((s) => s.values[i]))));
    }
  };

  $view.replaceChildren(h('div', { class: 'layout' }, side, h('div', null,
    h('div', { class: 'panel' },
      h('div', { class: 'title' }, h('h1', null, 'data.' + t.name),
        h('span', { class: 'muted small' }, (t.ohlc ? 'K 线' : '折线') + ` · 基础周期 ${bucketLabel(base)}` +
          (t.watermark_ms ? ` · 水位 ${fmtTime(t.watermark_ms)}` : ''))),
      h('form', { class: 'controls', onsubmit: submit },
        colSel ? h('label', null, '列', colSel) : null,
        symIn ? h('label', null, t.ohlc ? 'symbol' : 'symbols', symIn) : null,
        h('label', null, '周期', bucketSel),
        h('button', { class: 'primary', type: 'submit' }, '画图'),
        h('label', null, '区间', presets),
        h('label', null, '起（UTC）', fromIn),
        h('label', null, '止（UTC）', toIn),
        h('button', { type: 'button', onclick: applyDates }, '应用区间'),
        h('button', { type: 'button', onclick: exportCsv }, '导出 CSV'),
        datalist),
      h('div', { class: 'note' }, '在图上横向拖选可以放大到所选区间（会按新区间重新取数）。')),
    h('div', { class: 'panel' }, info, box))));

  // A symbol is needed before anything can be drawn: pick a sensible default.
  let symbols = [];
  if (symIn) symbols = await symbolList(t.name, datalist);
  if (token !== renderToken) return;
  const need = t.has_symbol && !(t.ohlc ? p.symbol : p.symbols);
  if (need) {
    const pick = PREFERRED.find((s) => symbols.includes(s)) || symbols[0];
    if (pick) { set(t.ohlc ? { symbol: pick } : { symbols: pick, col: colSel.value }); return; }
    box.replaceChildren(h('div', { class: 'note' }, '输入一个 symbol 后点“画图”。'));
    return;
  }

  const query = { table: t.name, from: range.from, to: range.to, bucket: p.bucket };
  const onZoom = (fromMs, toMs) => set({ from: Math.floor(fromMs), to: Math.ceil(toMs), range: '' });
  try {
    if (t.ohlc) {
      const d = await api('/api/kline', Object.assign(query, { symbol: p.symbol }));
      if (token !== renderToken) return;
      lastData = d;
      info.replaceChildren(`${p.symbol || ''} · ${d.t.length} 根 · 周期 ${bucketLabel(d.bucket)}` +
        (p.bucket && +p.bucket !== d.bucket ? `（所选周期点数超过上限，已放大）` : '') +
        ` · ${fmtTime(d.from_ms)} → ${fmtTime(d.to_ms)} UTC · ${d.elapsed_ms} ms` + (d.truncated ? ' · 已截断' : ''));
      if (!d.t.length) { box.replaceChildren(h('div', { class: 'note' }, '这个区间没有数据。')); return; }
      box.replaceChildren();
      activeChart = candleChart(box, d, onZoom);
    } else {
      const col = p.col || colSel.value;
      const d = await api('/api/series', Object.assign(query, { col, symbols: p.symbols }));
      if (token !== renderToken) return;
      lastData = d;
      info.replaceChildren(`${d.column} · ${d.t.length} 个点 · 周期 ${bucketLabel(d.bucket)}（每个周期取最后一个值）` +
        ` · ${fmtTime(d.from_ms)} → ${fmtTime(d.to_ms)} UTC · ${d.elapsed_ms} ms` + (d.truncated ? ' · 已截断' : ''));
      if (!d.t.length) { box.replaceChildren(h('div', { class: 'note' }, '这个区间没有数据。')); return; }
      box.replaceChildren();
      activeChart = lineChart(box, d, onZoom);
    }
  } catch (e) {
    if (token === renderToken) box.replaceChildren(errorBox(e));
  }
}

render();
