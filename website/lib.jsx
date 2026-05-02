// lib.jsx — shared data loading, formatting, and chart primitives
// for the athletics dashboard. No external chart libs — we draw with SVG.

// ── Data loading ────────────────────────────────────────────────────────────
const DataCtx = React.createContext(null);

function DataProvider({ children }) {
  const [data, setData] = React.useState(null);
  const [error, setError] = React.useState(null);

  React.useEffect(() => {
    Promise.all([
      fetch('./data/athletes.json').then((r) => r.json()),
      fetch('./data/sprint_trials.json').then((r) => r.json()),
      fetch('./data/adr_encoder.json').then((r) => r.json()),
      fetch('./data/adr_jumping.json').then((r) => r.json()),
    ]).then(([athletes, sprint, encoder, jumping]) => {
      const byAth = Object.fromEntries(athletes.map((a) => [`ATH-${String(a.id).padStart(3, '0')}`, a]));
      setData({
        athletes,
        byAth,
        tables: {
          sprint_trials_gold: sprint,
          adr_encoder_gold: encoder,
          adr_jumping_gold: jumping,
          athletes_gold: athletes,
        },
      });
    }).catch((e) => setError(String(e)));
  }, []);

  if (error) return <div style={{ padding: 40, color: '#b91c1c', fontFamily: 'ui-monospace, monospace' }}>Failed to load data: {error}</div>;
  if (!data) return <div style={{ padding: 40, color: '#888' }}>Loading…</div>;
  return <DataCtx.Provider value={data}>{children}</DataCtx.Provider>;
}

const useData = () => React.useContext(DataCtx);

// ── Formatters ──────────────────────────────────────────────────────────────
const fmt = {
  num: (v, d = 2) => (v == null || Number.isNaN(v) ? '—' : Number(v).toFixed(d)),
  int: (v) => (v == null ? '—' : Math.round(v).toLocaleString()),
  pct: (v, d = 1) => (v == null ? '—' : Number(v).toFixed(d) + '%'),
  date: (s) => {
    if (!s) return '—';
    const d = typeof s === 'string' ? s.slice(0, 10) : s;
    return d;
  },
  shortDate: (s) => {
    if (!s) return '—';
    const d = new Date(typeof s === 'string' ? s : s);
    return d.toLocaleDateString('en-US', { month: 'short', day: 'numeric' });
  },
};

// ── Stats helpers ───────────────────────────────────────────────────────────
const stats = {
  mean: (a) => {
    const v = a.filter((x) => x != null && !Number.isNaN(x));
    return v.length ? v.reduce((s, x) => s + x, 0) / v.length : null;
  },
  median: (a) => {
    const v = a.filter((x) => x != null && !Number.isNaN(x)).sort((p, q) => p - q);
    if (!v.length) return null;
    const m = Math.floor(v.length / 2);
    return v.length % 2 ? v[m] : (v[m - 1] + v[m]) / 2;
  },
  min: (a) => {
    const v = a.filter((x) => x != null && !Number.isNaN(x));
    return v.length ? Math.min(...v) : null;
  },
  max: (a) => {
    const v = a.filter((x) => x != null && !Number.isNaN(x));
    return v.length ? Math.max(...v) : null;
  },
  std: (a) => {
    const v = a.filter((x) => x != null && !Number.isNaN(x));
    if (v.length < 2) return null;
    const m = v.reduce((s, x) => s + x, 0) / v.length;
    return Math.sqrt(v.reduce((s, x) => s + (x - m) ** 2, 0) / (v.length - 1));
  },
  nullPct: (a) => {
    if (!a.length) return 0;
    const n = a.filter((x) => x == null || (typeof x === 'number' && Number.isNaN(x))).length;
    return (n / a.length) * 100;
  },
};

// ── Sparkline ────────────────────────────────────────────────────────────────
function Sparkline({ points, width = 120, height = 32, color = 'currentColor', showDots = false, fill = false, lowerBetter = false }) {
  if (!points || points.length < 2) {
    return <svg width={width} height={height} />;
  }
  const xs = points.map((_, i) => i);
  const ys = points.map((p) => (typeof p === 'number' ? p : p.y));
  const xMin = 0, xMax = xs.length - 1;
  const yMin = Math.min(...ys), yMax = Math.max(...ys);
  const yPad = (yMax - yMin) * 0.15 || 1;
  const yLo = yMin - yPad, yHi = yMax + yPad;
  const sx = (i) => (xMax === xMin ? width / 2 : ((i - xMin) / (xMax - xMin)) * (width - 4) + 2);
  const sy = (y) => height - 2 - ((y - yLo) / (yHi - yLo)) * (height - 4);
  const path = ys.map((y, i) => `${i === 0 ? 'M' : 'L'} ${sx(i).toFixed(1)} ${sy(y).toFixed(1)}`).join(' ');
  const lastIdx = ys.length - 1;
  const trend = ys[lastIdx] - ys[0];
  const goodTrend = lowerBetter ? trend < 0 : trend > 0;

  return (
    <svg width={width} height={height} style={{ display: 'block' }}>
      {fill && (
        <path
          d={`${path} L ${sx(lastIdx)} ${height} L ${sx(0)} ${height} Z`}
          fill={color}
          opacity="0.08"
        />
      )}
      <path d={path} fill="none" stroke={color} strokeWidth="1.5" strokeLinecap="round" strokeLinejoin="round" />
      {showDots && ys.map((y, i) => (
        <circle key={i} cx={sx(i)} cy={sy(y)} r={i === lastIdx ? 2.5 : 1.5} fill={color} />
      ))}
      {showDots && (
        <circle cx={sx(lastIdx)} cy={sy(ys[lastIdx])} r="3.5" fill="none" stroke={color} strokeWidth="1" opacity="0.4" />
      )}
    </svg>
  );
}

// ── Bigger trend chart with axes ────────────────────────────────────────────
function TrendChart({ series, width = 720, height = 240, lowerBetter = false, accent = '#10b981', label = '', unit = '' }) {
  if (!series || series.length < 2) {
    return (
      <div style={{ width, height, display: 'flex', alignItems: 'center', justifyContent: 'center', color: '#9ca3af', fontSize: 13 }}>
        Not enough data points
      </div>
    );
  }
  const padL = 44, padR = 16, padT = 16, padB = 28;
  const w = width - padL - padR, h = height - padT - padB;
  const xs = series.map((p) => +new Date(p.date));
  const ys = series.map((p) => p.y);
  const xMin = Math.min(...xs), xMax = Math.max(...xs);
  const yMin = Math.min(...ys), yMax = Math.max(...ys);
  const yPad = (yMax - yMin) * 0.12 || Math.abs(yMin) * 0.05 || 1;
  const yLo = yMin - yPad, yHi = yMax + yPad;
  const sx = (x) => (xMax === xMin ? w / 2 : ((x - xMin) / (xMax - xMin)) * w) + padL;
  const sy = (y) => padT + h - ((y - yLo) / (yHi - yLo)) * h;
  const path = series.map((p, i) => `${i === 0 ? 'M' : 'L'} ${sx(+new Date(p.date)).toFixed(1)} ${sy(p.y).toFixed(1)}`).join(' ');
  // y-axis ticks
  const tickCount = 4;
  const yTicks = Array.from({ length: tickCount + 1 }, (_, i) => yLo + (i / tickCount) * (yHi - yLo));
  // x-axis ticks (~ 5)
  const xTicks = [0, 0.25, 0.5, 0.75, 1].map((f) => xMin + f * (xMax - xMin));
  return (
    <svg width={width} height={height} style={{ display: 'block' }}>
      {/* gridlines */}
      {yTicks.map((t, i) => (
        <line key={i} x1={padL} x2={padL + w} y1={sy(t)} y2={sy(t)} stroke="currentColor" opacity="0.07" />
      ))}
      {/* y labels */}
      {yTicks.map((t, i) => (
        <text key={i} x={padL - 8} y={sy(t) + 3} textAnchor="end" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
          {t.toFixed(Math.abs(t) < 10 ? 2 : 1)}
        </text>
      ))}
      {/* x labels */}
      {xTicks.map((t, i) => (
        <text key={i} x={sx(t)} y={padT + h + 16} textAnchor="middle" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
          {new Date(t).toLocaleDateString('en-US', { month: 'short', day: 'numeric' })}
        </text>
      ))}
      {/* fill */}
      <path
        d={`${path} L ${sx(xs[xs.length - 1]).toFixed(1)} ${padT + h} L ${sx(xs[0]).toFixed(1)} ${padT + h} Z`}
        fill={accent} opacity="0.08"
      />
      {/* line */}
      <path d={path} fill="none" stroke={accent} strokeWidth="1.75" strokeLinejoin="round" strokeLinecap="round" />
      {/* dots */}
      {series.map((p, i) => (
        <circle key={i} cx={sx(+new Date(p.date))} cy={sy(p.y)} r={i === series.length - 1 ? 3.5 : 2} fill={accent} />
      ))}
      {/* end point ring */}
      <circle cx={sx(+new Date(series[series.length - 1].date))} cy={sy(series[series.length - 1].y)} r="6" fill="none" stroke={accent} strokeWidth="1" opacity="0.4" />
    </svg>
  );
}

// ── Bar / histogram ─────────────────────────────────────────────────────────
function Histogram({ values, bins = 16, width = 320, height = 90, accent = '#10b981' }) {
  const v = values.filter((x) => x != null && !Number.isNaN(x));
  if (v.length < 2) return <svg width={width} height={height} />;
  const lo = Math.min(...v), hi = Math.max(...v);
  const range = hi - lo || 1;
  const counts = new Array(bins).fill(0);
  v.forEach((x) => {
    const b = Math.min(bins - 1, Math.floor(((x - lo) / range) * bins));
    counts[b]++;
  });
  const maxC = Math.max(...counts);
  const barW = width / bins;
  return (
    <svg width={width} height={height}>
      {counts.map((c, i) => {
        const h = (c / maxC) * (height - 4);
        return (
          <rect key={i} x={i * barW + 1} y={height - h} width={barW - 2} height={h} fill={accent} opacity={c === 0 ? 0.1 : 0.7} rx="1" />
        );
      })}
    </svg>
  );
}

// ── Stat tile ───────────────────────────────────────────────────────────────
function Stat({ label, value, unit, hint, delta, deltaUnit = '', lowerBetter = false }) {
  let deltaColor = 'var(--muted)', deltaSym = '';
  if (delta != null && !Number.isNaN(delta)) {
    const good = lowerBetter ? delta < 0 : delta > 0;
    deltaColor = delta === 0 ? 'var(--muted)' : good ? 'var(--good)' : 'var(--bad)';
    deltaSym = delta > 0 ? '↑' : delta < 0 ? '↓' : '→';
  }
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 2 }}>
      <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.04em', fontWeight: 500 }}>
        {label}
      </div>
      <div style={{ display: 'flex', alignItems: 'baseline', gap: 6 }}>
        <span style={{ fontSize: 22, fontWeight: 600, fontVariantNumeric: 'tabular-nums', letterSpacing: '-0.01em' }}>{value}</span>
        {unit && <span style={{ fontSize: 11, color: 'var(--muted)' }}>{unit}</span>}
        {delta != null && !Number.isNaN(delta) && (
          <span style={{ fontSize: 11, color: deltaColor, fontVariantNumeric: 'tabular-nums', marginLeft: 'auto' }}>
            {deltaSym} {Math.abs(delta).toFixed(2)}{deltaUnit}
          </span>
        )}
      </div>
      {hint && <div style={{ fontSize: 11, color: 'var(--muted)' }}>{hint}</div>}
    </div>
  );
}

// ── Schemas — shipped here so views can introspect column types ─────────────
const SCHEMAS = {
  sprint_trials_gold: {
    rows: 93,
    keyMetrics: ['finish_time', 'velocity_finish', 'velocity_average', 'acceleration', 'velocity_gain_pct'],
    timeCol: 'date',
    athleteCol: 'athlete_id',
    cols: [
      ['date', 'string'], ['split_time', 'double'], ['finish_time', 'double'],
      ['test_name', 'string'], ['start_distance', 'double'], ['split_distance', 'double'],
      ['end_distance', 'double'], ['second_split_time', 'double'],
      ['first_segment_distance', 'double'], ['second_segment_distance', 'double'],
      ['total_distance', 'double'], ['velocity_split', 'double'], ['velocity_finish', 'double'],
      ['velocity_average', 'double'], ['acceleration', 'double'], ['split_ratio', 'double'],
      ['velocity_gain', 'double'], ['velocity_gain_pct', 'double'],
      ['acceleration_from_rest_split', 'double'], ['acceleration_from_rest_full', 'double'],
      ['athlete_id', 'string'],
    ],
  },
  adr_encoder_gold: {
    rows: 1196,
    keyMetrics: ['vm', 'vmp', 'vmax', 'power', 'load', 'pct_1rm', 'fatigue'],
    timeCol: 'test_date',
    athleteCol: 'athlete_id',
    cols: [
      ['session_id', 'string'], ['session_name', 'string'], ['test_date', 'timestamp'],
      ['global_rep', 'integer'], ['set', 'integer'], ['rep', 'integer'],
      ['set_rep_label', 'string'], ['vm', 'double'], ['vmp', 'double'], ['vmax', 'double'],
      ['rom', 'double'], ['one_rm', 'double'], ['power', 'double'], ['load', 'double'],
      ['exercise', 'string'], ['fatigue', 'double'], ['pct_1rm', 'double'],
      ['exercise_id', 'string'], ['athlete_id', 'string'],
    ],
  },
  adr_jumping_gold: {
    rows: 685,
    keyMetrics: ['height_cm', 'flight_time_ms', 'contact_time_ms', 'rsi'],
    timeCol: 'test_date',
    athleteCol: 'athlete_id',
    cols: [
      ['session_id', 'string'], ['session_name', 'string'], ['test_date', 'timestamp'],
      ['index', 'integer'], ['jump_type', 'string'], ['flight_time_ms', 'double'],
      ['height_cm', 'double'], ['contact_time_ms', 'double'], ['rsi', 'double'],
      ['box_height_cm', 'double'], ['load', 'double'], ['exercise', 'string'],
      ['exercise_id', 'string'], ['athlete_id', 'string'],
    ],
  },
  athletes_gold: {
    rows: 17,
    keyMetrics: [],
    timeCol: null,
    athleteCol: 'id',
    cols: [
      ['id', 'integer'], ['name_viz', 'string'], ['full_name', 'string'],
      ['name', 'string'], ['lastname', 'string'], ['gender_short', 'string'],
      ['gender', 'string'], ['year', 'integer'], ['profile', 'string'],
    ],
  },
};

// Pretty labels for known metrics
const METRIC_LABELS = {
  finish_time: 'Finish time (s)',
  split_time: 'Split time (s)',
  velocity_split: 'Split velocity (m/s)',
  velocity_finish: 'Finish velocity (m/s)',
  velocity_average: 'Avg velocity (m/s)',
  acceleration: 'Acceleration (m/s²)',
  velocity_gain_pct: 'Velocity gain (%)',
  vm: 'Mean velocity (m/s)',
  vmp: 'Peak velocity (m/s)',
  vmax: 'Max velocity (m/s)',
  power: 'Power (W)',
  load: 'Load (kg)',
  pct_1rm: '% 1RM',
  fatigue: 'Fatigue (%)',
  one_rm: '1RM (kg)',
  height_cm: 'Jump height (cm)',
  flight_time_ms: 'Flight time (ms)',
  contact_time_ms: 'Contact time (ms)',
  rsi: 'RSI',
};
const labelFor = (k) => METRIC_LABELS[k] || k.replace(/_/g, ' ');
const lowerIsBetter = (k) => /^(finish_time|split_time|second_split_time|fatigue|contact_time_ms)$/.test(k);

Object.assign(window, {
  DataProvider, useData, fmt, stats, Sparkline, TrendChart, Histogram, Stat,
  SCHEMAS, METRIC_LABELS, labelFor, lowerIsBetter,
});
