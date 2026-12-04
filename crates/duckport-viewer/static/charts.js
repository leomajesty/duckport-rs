// duckport viewer: chart drawing (uPlot). Loaded before app.js; app.js calls
// candleChart(el, data, onZoom) and lineChart(el, data, onZoom) and supplies the
// helpers used here (cssVar, fmtTime, fmtNum, pad).
//
// To iterate on charts without rebuilding the binary, run the viewer with
// DUCKPORT_VIEWER_STATIC_DIR=<checkout>/crates/duckport-viewer/static and reload the page.
//
// data shapes (times are epoch ms, values may be null):
//   kline:  { t, o, h, l, c, v|null, volume_column, bucket }
//   series: { t, series: [{ name, values }], column, bucket }
'use strict';

// x-axis labels in UTC, 24-hour; the date is shown at midnight and on the first tick.
function timeTicks(u, splits, axisIdx, space, incr) {
  return splits.map((sec, i) => {
    const d = new Date(sec * 1000);
    const y = d.getUTCFullYear(), md = `${pad(d.getUTCMonth() + 1)}-${pad(d.getUTCDate())}`;
    if (incr >= 86400 * 365) return String(y);
    if (incr >= 86400 * 28) return d.getUTCMonth() === 0 || i === 0 ? `${y}-${pad(d.getUTCMonth() + 1)}` : pad(d.getUTCMonth() + 1);
    if (incr >= 86400) return i === 0 || (d.getUTCMonth() === 0 && d.getUTCDate() === 1) ? `${y}-${md}` : md;
    const hm = `${pad(d.getUTCHours())}:${pad(d.getUTCMinutes())}`;
    return i === 0 || (d.getUTCHours() === 0 && d.getUTCMinutes() === 0) ? `${md}\n${hm}` : hm;
  });
}

function chartHeight() { return Math.max(320, Math.min(640, window.innerHeight - 330)); }

function baseOpts(el, onZoom, bucket) {
  const axis = cssVar('--axis'), grid = cssVar('--grid');
  return {
    width: el.clientWidth || 800,
    height: chartHeight(),
    tzDate: (ts) => uPlot.tzDate(new Date(ts * 1e3), 'Etc/UTC'),
    cursor: { drag: { x: true, y: false, setScale: false }, points: { show: false } },
    legend: { live: true },
    axes: [
      { stroke: axis, grid: { stroke: grid, width: 1 }, ticks: { stroke: grid, width: 1 }, values: timeTicks },
      { stroke: axis, grid: { stroke: grid, width: 1 }, ticks: { stroke: grid, width: 1 }, size: 72, values: (u, vals) => vals.map(fmtNum) },
    ],
    hooks: {
      setSelect: [(u) => {
        if (u.select.width < 8) return;
        const a = u.posToVal(u.select.left, 'x'), b = u.posToVal(u.select.left + u.select.width, 'x');
        u.setSelect({ left: 0, width: 0, top: 0, height: 0 }, false);
        onZoom(a * 1000, b * 1000 + bucket * 1000);
      }],
    },
  };
}

function candleChart(el, d, onZoom) {
  const up = cssVar('--up'), down = cssVar('--down');
  const xs = d.t.map((ms) => ms / 1000);
  const vol = d.v || d.t.map(() => null);
  const opts = baseOpts(el, onZoom, d.bucket);
  const hidden = (label, scale) => ({ label, scale, paths: () => null, points: { show: false }, value: (u, v) => fmtNum(v) });
  opts.scales = {
    x: { time: true },
    px: { range: (u, min, max) => {
      if (min == null) return [0, 1];
      const span = (max - min) || Math.abs(max) * 0.01 || 1;
      return [min - span * 0.38, max + span * 0.06];
    } },
    vol: { range: (u, min, max) => [0, (max || 1) * 4.2] },
  };
  opts.series = [
    { label: '时间 (UTC)', value: (u, v) => (v == null ? '—' : fmtTime(v * 1000)) },
    hidden('开', 'px'), hidden('高', 'px'), hidden('低', 'px'), hidden('收', 'px'),
    hidden(d.volume_column || '量', 'vol'),
  ];
  opts.axes[1].scale = 'px';
  opts.hooks.draw = [(u) => {
    const ctx = u.ctx;
    const [X, O, H, L, C, V] = u.data;
    const { left, top, width, height } = u.bbox;
    const xmin = u.scales.x.min, xmax = u.scales.x.max;
    let n = 0;
    for (let i = 0; i < X.length; i++) if (X[i] >= xmin && X[i] <= xmax) n++;
    const px = uPlot.pxRatio;
    const bw = Math.max(px, Math.min((width / Math.max(n, 1)) * 0.7, 18 * px));
    const y0 = u.valToPos(0, 'vol', true);
    ctx.save();
    ctx.beginPath();
    ctx.rect(left, top, width, height);
    ctx.clip();
    for (let i = 0; i < X.length; i++) {
      if (X[i] < xmin || X[i] > xmax || O[i] == null || C[i] == null) continue;
      const x = u.valToPos(X[i], 'x', true);
      ctx.fillStyle = C[i] >= O[i] ? up : down;
      if (V[i] != null) {
        const yv = u.valToPos(V[i], 'vol', true);
        ctx.globalAlpha = 0.3;
        ctx.fillRect(x - bw / 2, yv, bw, Math.max(0, y0 - yv));
        ctx.globalAlpha = 1;
      }
      const yh = u.valToPos(H[i], 'px', true), yl = u.valToPos(L[i], 'px', true);
      ctx.fillRect(Math.round(x - px / 2), yh, px, Math.max(px, yl - yh));
      const yo = u.valToPos(O[i], 'px', true), yc = u.valToPos(C[i], 'px', true);
      ctx.fillRect(x - bw / 2, Math.min(yo, yc), bw, Math.max(px, Math.abs(yc - yo)));
    }
    ctx.restore();
  }];
  const u = new uPlot(opts, [xs, d.o, d.h, d.l, d.c, vol], el);
  watchResize(u, el);
  return u;
}

function lineChart(el, d, onZoom) {
  const colors = [cssVar('--s1'), cssVar('--s2'), cssVar('--s3')];
  const opts = baseOpts(el, onZoom, d.bucket);
  opts.scales = { x: { time: true } };
  opts.series = [{ label: '时间 (UTC)', value: (u, v) => (v == null ? '—' : fmtTime(v * 1000)) }]
    .concat(d.series.map((s, i) => ({ label: s.name, stroke: colors[i % 3], width: 1.5, spanGaps: true, points: { show: false }, value: (u, v) => fmtNum(v) })));
  const u = new uPlot(opts, [d.t.map((ms) => ms / 1000)].concat(d.series.map((s) => s.values)), el);
  watchResize(u, el);
  return u;
}

function watchResize(u, el) {
  const ro = new ResizeObserver(() => {
    const w = el.clientWidth;
    if (w && Math.abs(w - u.width) > 2) u.setSize({ width: w, height: chartHeight() });
  });
  ro.observe(el);
  const destroy = u.destroy.bind(u);
  u.destroy = () => { ro.disconnect(); destroy(); };
}
