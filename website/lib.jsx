// lib.jsx — shared data loading, formatting, and chart primitives
// for the athletics dashboard. No external chart libs — we draw with SVG.

// ── Data loading ────────────────────────────────────────────────────────────
const DataCtx = React.createContext(null);
const JSON_FETCH_OPTIONS = { cache: 'no-store' };

const loadJson = (path) => fetch(path, JSON_FETCH_OPTIONS).then((r) => {
  if (!r.ok) throw new Error(`${path}: ${r.status}`);
  return r.json();
});

const loadOptionalJson = (path) => fetch(path, JSON_FETCH_OPTIONS).then((r) => (r.ok ? r.json() : []))
  .catch(() => []);

function DataProvider({ children }) {
  const [data, setData] = React.useState(null);
  const [error, setError] = React.useState(null);

  React.useEffect(() => {
    Promise.all([
      loadJson('./data/athletes.json'),
      loadJson('./data/sprint_trials.json'),
      loadOptionalJson('./data/sprint_segments.json'),
      loadJson('./data/adr_encoder.json'),
      loadJson('./data/exercises.json'),
      loadOptionalJson('./data/jump_results.json'),
      loadOptionalJson('./data/jump_types.json'),
    ]).then(([athletes, sprintTrials, sprintSegments, encoder, exercises, jumpResults, jumpTypes]) => {
      const byAth = Object.fromEntries(athletes.flatMap((a) => [
        [`ATH-${String(a.id).padStart(3, '0')}`, a],
        [String(a.id), a],
      ]));
      const exercisesById = Object.fromEntries(exercises.map((exercise) => [exercise.exercise_id, exercise]));
      const resolvedEncoder = encoder.map((row) => ({
        ...row,
        exercise: exercisesById[row.exercise_id]?.name || row.exercise || 'Unknown',
      }));
      const jumpTypesById = Object.fromEntries(jumpTypes.map((jumpType) => [jumpType.jump_type_id, jumpType]));
      const sprintTrialsById = Object.fromEntries(
        sprintTrials.map((trial) => [trial.trial_id, trial]),
      );
      const resolvedSprintSegments = sprintSegments.map((segment) => ({
        ...sprintTrialsById[segment.trial_id],
        ...segment,
      }));
      setData({
        athletes,
        byAth,
        exercisesById,
        jumpTypesById,
        tables: {
          sprint_trials_gold: sprintTrials,
          sprint_segments_gold: resolvedSprintSegments,
          adr_encoder_gold: resolvedEncoder,
          exercises_gold: exercises,
          jump_results_gold: jumpResults,
          jump_types_gold: jumpTypes,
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
function parseDateValue(value) {
  if (value == null || value === '') return null;
  let normalized = value;
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (!trimmed) return null;
    const chronojumpMatch = trimmed.match(/^(\d{4}-\d{2}-\d{2})_(\d{2})-(\d{2})-(\d{2})$/);
    normalized = /^\d+$/.test(trimmed)
      ? Number(trimmed)
      : chronojumpMatch
        ? `${chronojumpMatch[1]}T${chronojumpMatch[2]}:${chronojumpMatch[3]}:${chronojumpMatch[4]}`
        : trimmed;
  }
  const d = new Date(normalized);
  if (!Number.isFinite(+d)) return null;
  if (d.getFullYear() < 1900 || d.getFullYear() > 2100) return null;
  return d;
}

function readableDateValue(value) {
  const d = parseDateValue(value);
  return d ? d.getTime() : null;
}

function firstReadableDate(row, candidates) {
  for (const col of candidates) {
    const value = readableDateValue(row[col]);
    if (value != null) return value;
  }
  return null;
}

function withChronojumpDisplayDate(row) {
  const displayDate = firstReadableDate(row, ['test_datetime', 'test_date', 'session_date']);
  if (displayDate == null) return null;
  return { ...row, display_date: displayDate };
}

const fmt = {
  num: (v, d = 2) => (v == null || Number.isNaN(v) ? '—' : Number(v).toFixed(d)),
  int: (v) => (v == null ? '—' : Math.round(v).toLocaleString()),
  pct: (v, d = 1) => (v == null ? '—' : Number(v).toFixed(d) + '%'),
  date: (s) => {
    const d = parseDateValue(s);
    if (!d) return '—';
    return d.toLocaleDateString('en-GB', {
      day: '2-digit',
      month: 'short',
      year: '2-digit',
    });
  },
  shortDate: (s) => {
    const d = parseDateValue(s);
    if (!d) return '—';
    return d.toLocaleDateString('en-GB', { day: '2-digit', month: 'short' });
  },
};

// ── Stats helpers ───────────────────────────────────────────────────────────
function formatSprintDistanceRange(row) {
  if (row?.start_distance == null || row?.end_distance == null) return '';
  const start = Number(row?.start_distance);
  const end = Number(row?.end_distance);
  if (!Number.isFinite(start) || !Number.isFinite(end)) return '';
  const formatDistance = (value) => Number(value.toFixed(2)).toString();
  return `Distance: ${formatDistance(start)} m → ${formatDistance(end)} m`;
}

function normalizeSearchText(value) {
  return String(value || '')
    .trim()
    .toLowerCase()
    .normalize('NFD')
    .replace(/[\u0300-\u036f]/g, '');
}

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
function TrendChart({ series, width = 720, height = 240, lowerBetter = false, accent = '#10b981', label = '', unit = '', xMode = 'calendar', benchmarks = [] }) {
  const [hoveredPoint, setHoveredPoint] = React.useState(null);
  if (!series || series.length < 2) {
    return (
      <div style={{ width, height, display: 'flex', alignItems: 'center', justifyContent: 'center', color: '#9ca3af', fontSize: 13 }}>
        Not enough data points
      </div>
    );
  }
  const axisW = 44, padR = 72, padT = 16, padB = 54, padX = 42;
  const plotW = Math.max(240, width - axisW - padX - padR);
  const contentW = plotW + padX + padR;
  const h = height - padT - padB;
  const xs = series.map((p, i) => xMode === 'sequence' ? i : readableDateValue(p.date));
  const ys = series.map((p) => p.y);
  const xMin = Math.min(...xs), xMax = Math.max(...xs);
  const yMin = Math.min(...ys), yMax = Math.max(...ys);
  const yPad = (yMax - yMin) * 0.12 || Math.abs(yMin) * 0.05 || 1;
  const naturalYLo = yMin - yPad;
  const yLo = yMin >= 0 ? Math.max(0, naturalYLo) : naturalYLo;
  const yHi = yMax + yPad;
  const sx = (x) => padX + (xMax === xMin ? plotW / 2 : ((x - xMin) / (xMax - xMin)) * plotW);
  const pointX = (p) => xMode === 'sequence' ? sx(series.indexOf(p)) : sx(readableDateValue(p.date));
  const sy = (y) => padT + h - ((y - yLo) / (yHi - yLo)) * h;
  const sources = Array.from(new Set(series.map((p) => p.source).filter(Boolean)));
  const groupedSeries = sources.length > 1
    ? sources.map((source, index) => ({
        source,
        color: sourceColor(index, accent),
        points: series.filter((p) => p.source === source),
      }))
    : [{ source: '', color: accent, points: series }];
  // y-axis ticks
  const tickCount = 4;
  const yTicks = Array.from({ length: tickCount + 1 }, (_, i) => yLo + (i / tickCount) * (yHi - yLo));
  // x-axis ticks (~ 5)
  const xTicks = [0, 0.25, 0.5, 0.75, 1].map((f) => xMin + f * (xMax - xMin));
  const allPoints = groupedSeries.flatMap((group) => group.points.map((p) => ({
    ...p,
    color: group.color,
    x: pointX(p),
    yy: sy(p.y),
  })));
  const tooltipComparisons = hoveredPoint
    ? benchmarks
        .map((b) => {
          if (!b) return null;
          const value = typeof b.valueFor === 'function' ? b.valueFor(hoveredPoint) : b.value;
          const detail = typeof b.detailFor === 'function' ? b.detailFor(hoveredPoint) : b.detail;
          return { ...b, value, detail };
        })
        .filter((b) => b && b.value != null)
        .map((b) => ({
          label: b.label,
          comparison: comparisonGap(hoveredPoint.y, b.value, lowerBetter),
          detail: b.detail,
        }))
        .filter((b) => b.comparison)
    : [];
  const tooltip = hoveredPoint ? chartTooltip(hoveredPoint, contentW, height, tooltipComparisons.length) : null;
  return (
    <div style={{ width: '100%', height, display: 'grid', gridTemplateColumns: `${axisW}px minmax(0, 1fr)` }}>
      <svg width={axisW} height={height} style={{ display: 'block', overflow: 'visible' }}>
        {yTicks.map((t, i) => (
          <text key={i} x={axisW - 8} y={sy(t) + 3} textAnchor="end" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
            {t.toFixed(Math.abs(t) < 10 ? 2 : 1)}
          </text>
        ))}
      </svg>
      <div className="chart-scroll" style={{ overflowX: 'auto', overflowY: 'hidden', minWidth: 0, paddingBottom: 2 }}>
        <svg width={contentW} height={height} style={{ display: 'block' }}>
          {/* gridlines */}
          {yTicks.map((t, i) => (
            <line key={i} x1={padX} x2={padX + plotW} y1={sy(t)} y2={sy(t)} stroke="currentColor" opacity="0.07" />
          ))}
          {/* x labels */}
          {xTicks.map((t, i) => (
            <text key={i} x={sx(t)} y={padT + h + 24} textAnchor="middle" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
              {xMode === 'sequence'
                ? fmtChartDate(series[Math.min(series.length - 1, Math.max(0, Math.round(t)))].date)
                : fmtChartDate(t)}
            </text>
          ))}
          {groupedSeries.map((group) => {
            const points = group.points.slice().sort((a, b) => readableDateValue(a.date) - readableDateValue(b.date));
            if (points.length < 2) return null;
            const groupPath = points.map((p, i) => `${i === 0 ? 'M' : 'L'} ${pointX(p).toFixed(1)} ${sy(p.y).toFixed(1)}`).join(' ');
            return (
              <g key={group.source || 'series'}>
                {groupedSeries.length === 1 && (
                  <path
                    d={`${groupPath} L ${pointX(points.at(-1)).toFixed(1)} ${padT + h} L ${pointX(points[0]).toFixed(1)} ${padT + h} Z`}
                    fill={group.color} opacity="0.08"
                  />
                )}
                <path d={groupPath} fill="none" stroke={group.color} strokeWidth="1.75" strokeLinejoin="round" strokeLinecap="round" />
                {points.map((p, i) => (
                  <circle key={i} cx={pointX(p)} cy={sy(p.y)} r={i === points.length - 1 ? 3.5 : 2} fill={group.color} />
                ))}
                <circle cx={pointX(points.at(-1))} cy={sy(points.at(-1).y)} r="6" fill="none" stroke={group.color} strokeWidth="1" opacity="0.4" />
              </g>
            );
          })}
          {groupedSeries.length > 1 && groupedSeries.map((group, i) => (
            <g key={group.source} transform={`translate(${i * 118}, ${padT - 4})`}>
              <circle cx="0" cy="0" r="3" fill={group.color} />
              <text x="8" y="3" fontSize="10" fill="currentColor" opacity="0.65" fontFamily="ui-monospace, monospace">
                {group.source}
              </text>
            </g>
          ))}
          {allPoints.map((p, i) => (
            <circle
              key={`hit-${i}`}
              cx={p.x}
              cy={p.yy}
              r="10"
              fill="transparent"
              style={{ cursor: 'crosshair' }}
              onMouseEnter={() => setHoveredPoint(p)}
              onMouseMove={() => setHoveredPoint(p)}
              onMouseLeave={() => setHoveredPoint(null)}
            />
          ))}
          {tooltip && (
            <g pointerEvents="none" transform={`translate(${tooltip.x}, ${tooltip.y})`}>
              <rect width={tooltip.width} height={tooltip.height} rx="6" fill="var(--bg)" stroke="var(--border)" />
              <circle cx="12" cy="15" r="3" fill={hoveredPoint.color} />
              <text x="22" y="18" fontSize="11" fontWeight="600" fill="currentColor" fontFamily="var(--font)">
                {fmt.num(hoveredPoint.y, Math.abs(hoveredPoint.y) < 10 ? 2 : 1)}{unit ? ` ${unit}` : ''}
              </text>
              <text x="12" y="36" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">
                {fmtChartDate(hoveredPoint.date)}
              </text>
              <text x="12" y="52" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">
                {hoveredPoint.source || label || 'selection'}
              </text>
              {hoveredPoint.detail && (
                <text x="12" y="68" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">
                  {String(hoveredPoint.detail).slice(0, 28)}
                </text>
              )}
              {tooltipComparisons.map((b, i) => (
                <g key={b.label} transform={`translate(0, ${88 + i * 14})`}>
                  <text x="12" y="0" fontSize="10" fill={b.comparison.good ? 'var(--good)' : 'var(--bad)'} opacity="0.85" fontFamily="ui-monospace, monospace">
                    {b.label}: {b.comparison.text}
                  </text>
                </g>
              ))}
            </g>
          )}
        </svg>
      </div>
    </div>
  );
}

function SprintTimesTrendChart({ rows, width = 720, height = 280, xMode = 'calendar', benchmarks = [] }) {
  const [hoveredPoint, setHoveredPoint] = React.useState(null);
  const metrics = [
    { key: 'finish_time', label: 'Finish', unit: 's', color: '#8b5cf6' },
    { key: 'split_time', label: 'Split 1', unit: 's', color: '#d946ef' },
    { key: 'second_split_time', label: 'Split 2', unit: 's', color: '#f59e0b' },
  ];
  const usableRows = (rows || []).filter((row) =>
    readableDateValue(row._metric_time) != null && metrics.some((metric) => row[metric.key] != null)
  );
  if (usableRows.length < 2) {
    return (
      <div style={{ width, height, display: 'flex', alignItems: 'center', justifyContent: 'center', color: '#9ca3af', fontSize: 13 }}>
        Not enough data points
      </div>
    );
  }

  const axisW = 48, padR = 48, padT = 28, padB = 54, padX = 42;
  const plotW = Math.max(240, width - axisW - padX - padR);
  const contentW = plotW + padX + padR;
  const h = height - padT - padB;
  const xs = usableRows.map((row, i) => xMode === 'sequence' ? i : readableDateValue(row._metric_time));
  const xMin = Math.min(...xs), xMax = Math.max(...xs);
  const timeValues = usableRows.flatMap((row) => metrics.map((metric) => row[metric.key]))
    .filter((value) => value != null && Number.isFinite(Number(value)))
    .map(Number);
  const timeMax = Math.max(...timeValues, 0);
  const timeStep = niceAxisStep(timeMax / 5);
  const timeHi = Math.max(timeStep, Math.ceil(timeMax / timeStep) * timeStep);
  const timeTicks = steppedTicks(0, timeHi, timeStep);
  const sx = (x) => padX + (xMax === xMin ? plotW / 2 : ((x - xMin) / (xMax - xMin)) * plotW);
  const pointX = (row) => xMode === 'sequence' ? sx(usableRows.indexOf(row)) : sx(readableDateValue(row._metric_time));
  const timeY = (value) => padT + h - (Number(value) / timeHi) * h;
  const xTicks = [0, 0.25, 0.5, 0.75, 1].map((fraction) => xMin + fraction * (xMax - xMin));
  const tooltipComparisons = hoveredPoint
    ? benchmarks.map((benchmark) => {
        if (!benchmark) return null;
        const value = typeof benchmark.valueFor === 'function' ? benchmark.valueFor(hoveredPoint) : benchmark.value;
        return { label: benchmark.label, comparison: comparisonGap(hoveredPoint.finish_time, value, true) };
      }).filter((benchmark) => benchmark?.comparison)
    : [];
  const tooltipLines = hoveredPoint ? [
    fmtChartDate(hoveredPoint._metric_time),
    ...metrics.map((metric) => (
      `${metric.label}: ${hoveredPoint[metric.key] == null ? '-' : `${fmt.num(hoveredPoint[metric.key], 2)} ${metric.unit}`}`
    )),
    [
      hoveredPoint.test_name,
      hoveredPoint.total_distance != null ? `${fmt.num(hoveredPoint.total_distance, 0)} m` : '',
    ].filter(Boolean).join(' | ').slice(0, 38),
    ...tooltipComparisons.map((benchmark) => `${benchmark.label} (Finish): ${benchmark.comparison.text}`),
  ] : [];
  const tooltip = hoveredPoint
    ? compactRowsTooltip(pointX(hoveredPoint), contentW, height, tooltipLines.length, tooltipLines)
    : null;

  return (
    <div style={{ width: '100%', height, display: 'grid', gridTemplateColumns: `${axisW}px minmax(0, 1fr)` }}>
      <svg width={axisW} height={height} style={{ display: 'block', overflow: 'visible' }}>
        <text x={axisW - 8} y="13" textAnchor="end" fontSize="9" fill="currentColor" opacity="0.55" fontFamily="ui-monospace, monospace">s</text>
        {timeTicks.map((tick, i) => (
          <text key={i} x={axisW - 8} y={timeY(tick) + 3} textAnchor="end" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
            {fmt.num(tick, timeStep < 1 ? 2 : 1)}
          </text>
        ))}
      </svg>
      <div className="chart-scroll" style={{ overflowX: 'auto', overflowY: 'hidden', minWidth: 0, paddingBottom: 2 }}>
        <svg width={contentW} height={height} style={{ display: 'block' }}>
          {timeTicks.map((tick, i) => (
            <line key={i} x1={padX} x2={padX + plotW} y1={timeY(tick)} y2={timeY(tick)} stroke="currentColor" opacity="0.07" />
          ))}
          {xTicks.map((tick, i) => (
            <text key={i} x={sx(tick)} y={padT + h + 24} textAnchor="middle" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
              {xMode === 'sequence'
                ? fmtChartDate(usableRows[Math.min(usableRows.length - 1, Math.max(0, Math.round(tick)))]._metric_time)
                : fmtChartDate(tick)}
            </text>
          ))}
          {metrics.map((metric) => {
            const points = usableRows.filter((row) => row[metric.key] != null);
            if (points.length < 2) return null;
            const path = points.map((row, i) => `${i === 0 ? 'M' : 'L'} ${pointX(row).toFixed(1)} ${timeY(row[metric.key]).toFixed(1)}`).join(' ');
            return (
              <g key={metric.key}>
                <path d={path} fill="none" stroke={metric.color} strokeWidth="1.75" strokeLinejoin="round" strokeLinecap="round" />
                {points.map((row, i) => (
                  <circle key={i} cx={pointX(row)} cy={timeY(row[metric.key])} r={i === points.length - 1 ? 3.5 : 2} fill={metric.color} />
                ))}
              </g>
            );
          })}
          {metrics.map((metric, i) => (
            <g key={metric.key} transform={`translate(${i * 92}, ${padT - 12})`}>
              <circle cx="0" cy="0" r="3" fill={metric.color} />
              <text x="8" y="3" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">{metric.label}</text>
            </g>
          ))}
          {usableRows.map((row, i) => (
            <rect key={`hit-${i}`} x={pointX(row) - 9} y={padT} width="18" height={h} fill="transparent" style={{ cursor: 'crosshair' }}
              onMouseEnter={() => setHoveredPoint(row)} onMouseMove={() => setHoveredPoint(row)} onMouseLeave={() => setHoveredPoint(null)} />
          ))}
          {hoveredPoint && <line x1={pointX(hoveredPoint)} x2={pointX(hoveredPoint)} y1={padT} y2={padT + h} stroke="currentColor" opacity="0.3" strokeDasharray="3 3" />}
          {tooltip && (
            <g pointerEvents="none" transform={`translate(${tooltip.x}, ${tooltip.y})`}>
              <rect width={tooltip.width} height={tooltip.height} rx="6" fill="var(--bg)" stroke="var(--border)" />
              <text x="12" y="18" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">{fmtChartDate(hoveredPoint._metric_time)}</text>
              {metrics.map((metric, i) => (
                <g key={metric.key} transform={`translate(0, ${38 + i * 17})`}>
                  <circle cx="12" cy="-3" r="3" fill={metric.color} />
                  <text x="22" y="0" fontSize="10" fill="currentColor" fontFamily="ui-monospace, monospace">
                    {metric.label}: {hoveredPoint[metric.key] == null ? '-' : `${fmt.num(hoveredPoint[metric.key], 2)} ${metric.unit}`}
                  </text>
                </g>
              ))}
              <text x="12" y="93" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">
                {[hoveredPoint.test_name, hoveredPoint.total_distance != null ? `${fmt.num(hoveredPoint.total_distance, 0)} m` : ''].filter(Boolean).join(' | ').slice(0, 38)}
              </text>
              {tooltipComparisons.map((benchmark, i) => (
                <text key={benchmark.label} x="12" y={113 + i * 14} fontSize="10" fill={benchmark.comparison.good ? 'var(--good)' : 'var(--bad)'} opacity="0.85" fontFamily="ui-monospace, monospace">
                  {benchmark.label} (Finish): {benchmark.comparison.text}
                </text>
              ))}
            </g>
          )}
        </svg>
      </div>
    </div>
  );
}

function MultiMetricTrendChart({ rows, width = 720, height = 280, xMode = 'calendar', benchmarks = [], comparisonMetric = 'vm' }) {
  const [hoveredPoint, setHoveredPoint] = React.useState(null);
  const metrics = [
    { key: 'vm', label: 'Mean velocity', unit: 'm/s', color: '#8b5cf6', axis: 'left' },
    { key: 'vmp', label: 'MPV', unit: 'm/s', color: '#d946ef', axis: 'left' },
    { key: 'vmax', label: 'Max velocity', unit: 'm/s', color: '#f59e0b', axis: 'left' },
    { key: 'fatigue', label: 'Fatigue', unit: '%', color: '#ef4444', axis: 'right' },
  ];
  const usableRows = (rows || []).filter((row) =>
    readableDateValue(row._metric_time) != null && metrics.some((metric) => row[metric.key] != null)
  );
  if (usableRows.length < 2) {
    return (
      <div style={{ width, height, display: 'flex', alignItems: 'center', justifyContent: 'center', color: '#9ca3af', fontSize: 13 }}>
        Not enough data points
      </div>
    );
  }

  const axisW = 44, rightAxisW = 48, padR = 48, padT = 28, padB = 54, padX = 42;
  const plotW = Math.max(240, width - axisW - rightAxisW - padX - padR);
  const contentW = plotW + padX + padR;
  const h = height - padT - padB;
  const xs = usableRows.map((row, i) => xMode === 'sequence' ? i : readableDateValue(row._metric_time));
  const xMin = Math.min(...xs), xMax = Math.max(...xs);
  const velocityValues = usableRows.flatMap((row) => [row.vm, row.vmp, row.vmax]).filter((value) => value != null).map(Number);
  const velocityMin = Math.min(...velocityValues, 0);
  const velocityMax = Math.max(...velocityValues, 0);
  const velocityStep = velocityMax <= 1.6 ? 0.2 : 0.25;
  const velocityLo = velocityMin >= 0 ? 0 : Math.floor(velocityMin / velocityStep) * velocityStep;
  const velocityHi = Math.max(velocityStep, Math.ceil(velocityMax / velocityStep) * velocityStep);
  const velocityTicks = steppedTicks(velocityLo, velocityHi, velocityStep);
  const fatigueSegments = Math.max(1, velocityTicks.length - 1);
  const fatigueLo = 0;
  const fatigueHi = 100;
  const sx = (x) => padX + (xMax === xMin ? plotW / 2 : ((x - xMin) / (xMax - xMin)) * plotW);
  const pointX = (row) => xMode === 'sequence' ? sx(usableRows.indexOf(row)) : sx(readableDateValue(row._metric_time));
  const velocityY = (value) => padT + h - ((Number(value) - velocityLo) / (velocityHi - velocityLo)) * h;
  const fatigueY = (value) => padT + h - ((Number(value) - fatigueLo) / (fatigueHi - fatigueLo)) * h;
  const fatigueTicks = Array.from({ length: fatigueSegments + 1 }, (_, i) => fatigueLo + (i / fatigueSegments) * fatigueHi);
  const xTicks = [0, 0.25, 0.5, 0.75, 1].map((fraction) => xMin + fraction * (xMax - xMin));
  const tooltipComparisons = hoveredPoint
    ? benchmarks
        .map((benchmark) => {
          if (!benchmark) return null;
          const value = typeof benchmark.valueFor === 'function' ? benchmark.valueFor(hoveredPoint) : benchmark.value;
          return {
            label: benchmark.label,
            comparison: comparisonGap(hoveredPoint[comparisonMetric], value, lowerIsBetter(comparisonMetric)),
          };
        })
        .filter((benchmark) => benchmark?.comparison)
    : [];
  const metricDetailY = 38 + metrics.length * 17;
  const comparisonStartY = metricDetailY + 20;
  const compactComparisonMetric = compactMetricLabel(comparisonMetric);
  const tooltipLines = hoveredPoint ? [
    `${fmtChartDate(hoveredPoint._metric_time)}${hoveredPoint.set_rep_label ? ` | ${hoveredPoint.set_rep_label}` : ''}`,
    ...metrics.map((metric) => (
      `${metric.label}: ${hoveredPoint[metric.key] == null ? '-' : `${fmt.num(hoveredPoint[metric.key], 2)} ${metric.unit}`}`
    )),
    [hoveredPoint.exercise, hoveredPoint.load != null ? `${fmt.num(hoveredPoint.load, 1)} kg` : ''].filter(Boolean).join(' | ').slice(0, 34),
    ...tooltipComparisons.map((benchmark) => `${benchmark.label} (${compactComparisonMetric}): ${benchmark.comparison.text}`),
  ] : [];
  const tooltip = hoveredPoint
    ? multiMetricTooltip(pointX(hoveredPoint), contentW, height, tooltipLines, tooltipComparisons.length)
    : null;

  return (
    <div style={{ width: '100%', height, display: 'grid', gridTemplateColumns: `${axisW}px minmax(0, 1fr) ${rightAxisW}px` }}>
      <svg width={axisW} height={height} style={{ display: 'block', overflow: 'visible' }}>
        <text x={axisW - 8} y="13" textAnchor="end" fontSize="9" fill="currentColor" opacity="0.55" fontFamily="ui-monospace, monospace">m/s</text>
        {velocityTicks.map((tick, i) => (
          <text key={i} x={axisW - 8} y={velocityY(tick) + 3} textAnchor="end" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
            {tick.toFixed(2)}
          </text>
        ))}
      </svg>
      <div className="chart-scroll" style={{ overflowX: 'auto', overflowY: 'hidden', minWidth: 0, paddingBottom: 2 }}>
        <svg width={contentW} height={height} style={{ display: 'block' }}>
          {velocityTicks.map((tick, i) => (
            <line key={i} x1={padX} x2={padX + plotW} y1={velocityY(tick)} y2={velocityY(tick)} stroke="currentColor" opacity="0.07" />
          ))}
          {xTicks.map((tick, i) => (
            <text key={i} x={sx(tick)} y={padT + h + 24} textAnchor="middle" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
              {xMode === 'sequence'
                ? fmtChartDate(usableRows[Math.min(usableRows.length - 1, Math.max(0, Math.round(tick)))]._metric_time)
                : fmtChartDate(tick)}
            </text>
          ))}
          {metrics.map((metric) => {
            const points = usableRows.filter((row) => row[metric.key] != null);
            if (points.length < 2) return null;
            const yFor = metric.axis === 'right' ? fatigueY : velocityY;
            const path = points.map((row, i) => `${i === 0 ? 'M' : 'L'} ${pointX(row).toFixed(1)} ${yFor(row[metric.key]).toFixed(1)}`).join(' ');
            return (
              <g key={metric.key}>
                <path d={path} fill="none" stroke={metric.color} strokeWidth="1.75" strokeLinejoin="round" strokeLinecap="round" />
                {points.map((row, i) => (
                  <circle key={i} cx={pointX(row)} cy={yFor(row[metric.key])} r={i === points.length - 1 ? 3.5 : 2} fill={metric.color} />
                ))}
              </g>
            );
          })}
          {metrics.map((metric, i) => (
            <g key={metric.key} transform={`translate(${i * 132}, ${padT - 12})`}>
              <circle cx="0" cy="0" r="3" fill={metric.color} />
              <text x="8" y="3" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">{metric.label}</text>
            </g>
          ))}
          {usableRows.map((row, i) => (
            <rect
              key={`hit-${i}`}
              x={pointX(row) - 9}
              y={padT}
              width="18"
              height={h}
              fill="transparent"
              style={{ cursor: 'crosshair' }}
              onMouseEnter={() => setHoveredPoint(row)}
              onMouseMove={() => setHoveredPoint(row)}
              onMouseLeave={() => setHoveredPoint(null)}
            />
          ))}
          {hoveredPoint && (
            <line x1={pointX(hoveredPoint)} x2={pointX(hoveredPoint)} y1={padT} y2={padT + h} stroke="currentColor" opacity="0.3" strokeDasharray="3 3" />
          )}
          {tooltip && (
            <g pointerEvents="none" transform={`translate(${tooltip.x}, ${tooltip.y})`}>
              <rect width={tooltip.width} height={tooltip.height} rx="6" fill="var(--bg)" stroke="var(--border)" />
              <text x="12" y="18" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">
                {fmtChartDate(hoveredPoint._metric_time)}{hoveredPoint.set_rep_label ? ` | ${hoveredPoint.set_rep_label}` : ''}
              </text>
              {metrics.map((metric, i) => (
                <g key={metric.key} transform={`translate(0, ${38 + i * 17})`}>
                  <circle cx="12" cy="-3" r="3" fill={metric.color} />
                  <text x="22" y="0" fontSize="10" fill="currentColor" fontFamily="ui-monospace, monospace">
                    {metric.label}: {hoveredPoint[metric.key] == null ? '-' : `${fmt.num(hoveredPoint[metric.key], 2)} ${metric.unit}`}
                  </text>
                </g>
              ))}
              <text x="12" y={metricDetailY} fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">
                {[hoveredPoint.exercise, hoveredPoint.load != null ? `${fmt.num(hoveredPoint.load, 1)} kg` : ''].filter(Boolean).join(' | ').slice(0, 34)}
              </text>
              {tooltipComparisons.map((benchmark, i) => (
                <text key={benchmark.label} x="12" y={comparisonStartY + i * 14} fontSize="10" fill={benchmark.comparison.good ? 'var(--good)' : 'var(--bad)'} opacity="0.85" fontFamily="ui-monospace, monospace">
                  {benchmark.label} ({compactComparisonMetric}): {benchmark.comparison.text}
                </text>
              ))}
            </g>
          )}
        </svg>
      </div>
      <svg width={rightAxisW} height={height} style={{ display: 'block', overflow: 'visible' }}>
        <text x="8" y="13" textAnchor="start" fontSize="9" fill="#ef4444" opacity="0.75" fontFamily="ui-monospace, monospace">%</text>
        {fatigueTicks.map((tick, i) => (
          <text key={i} x="8" y={velocityY(velocityTicks[i]) + 3} textAnchor="start" fontSize="10" fill="#ef4444" opacity="0.65" fontFamily="ui-monospace, monospace">
            {tick.toFixed(1)}
          </text>
        ))}
      </svg>
    </div>
  );
}

function PowerLoadTrendChart({ rows, width = 720, height = 280, xMode = 'calendar', benchmarks = [] }) {
  const [hoveredPoint, setHoveredPoint] = React.useState(null);
  const usableRows = (rows || []).filter((row) => readableDateValue(row._metric_time) != null && row.power != null);
  if (usableRows.length < 2) {
    return (
      <div style={{ width, height, display: 'flex', alignItems: 'center', justifyContent: 'center', color: '#9ca3af', fontSize: 13 }}>
        Not enough data points
      </div>
    );
  }

  const axisW = 50, rightAxisW = 48, padR = 48, padT = 28, padB = 54, padX = 42;
  const plotW = Math.max(240, width - axisW - rightAxisW - padX - padR);
  const contentW = plotW + padX + padR;
  const h = height - padT - padB;
  const xs = usableRows.map((row, i) => xMode === 'sequence' ? i : readableDateValue(row._metric_time));
  const xMin = Math.min(...xs), xMax = Math.max(...xs);
  const powerMax = Math.max(...usableRows.map((row) => Number(row.power) || 0), 0);
  const kgValues = usableRows.flatMap((row) => [row.load, row.one_rm])
    .filter((value) => value != null && Number.isFinite(Number(value)))
    .map(Number);
  const kgMin = kgValues.length ? Math.min(...kgValues) : 0;
  const kgMax = kgValues.length ? Math.max(...kgValues) : 0;
  const powerStep = niceAxisStep(powerMax / 5);
  const powerHi = Math.max(powerStep, Math.ceil(powerMax / powerStep) * powerStep);
  const powerTicks = steppedTicks(0, powerHi, powerStep);
  const loadSegments = Math.max(1, powerTicks.length - 1);
  const kgSpan = Math.max(kgMax - kgMin, kgMax * 0.1, 10);
  const kgPaddedLo = kgMin - kgSpan * 0.08;
  const kgPaddedHi = kgMax + kgSpan * 0.08;
  const kgStep = niceAxisStep((kgPaddedHi - kgPaddedLo) / loadSegments);
  const kgCandidateLo = Math.max(0, Math.floor(kgPaddedLo / kgStep) * kgStep);
  const kgLo = kgCandidateLo + kgStep * loadSegments >= kgMax
    ? kgCandidateLo
    : Math.max(0, Math.ceil((kgMax - kgStep * loadSegments) / kgStep) * kgStep);
  const kgHi = kgLo + kgStep * loadSegments;
  const kgTicks = steppedTicks(kgLo, kgHi, kgStep);
  const sx = (x) => padX + (xMax === xMin ? plotW / 2 : ((x - xMin) / (xMax - xMin)) * plotW);
  const pointX = (row) => xMode === 'sequence' ? sx(usableRows.indexOf(row)) : sx(readableDateValue(row._metric_time));
  const powerY = (value) => padT + h - (Number(value) / powerHi) * h;
  const kgY = (value) => padT + h - ((Number(value) - kgLo) / (kgHi - kgLo)) * h;
  const xTicks = [0, 0.25, 0.5, 0.75, 1].map((fraction) => xMin + fraction * (xMax - xMin));
  const tooltipComparisons = hoveredPoint
    ? benchmarks.map((benchmark) => {
        if (!benchmark) return null;
        const value = typeof benchmark.valueFor === 'function' ? benchmark.valueFor(hoveredPoint) : benchmark.value;
        return { label: benchmark.label, comparison: comparisonGap(hoveredPoint.power, value, false) };
      }).filter((benchmark) => benchmark?.comparison)
    : [];
  const tooltipLines = hoveredPoint ? [
    `${fmtChartDate(hoveredPoint._metric_time)}${hoveredPoint.set_rep_label ? ` | ${hoveredPoint.set_rep_label}` : ''}`,
    `Power: ${fmt.num(hoveredPoint.power, 1)} W`,
    `Load: ${hoveredPoint.load == null ? '-' : `${fmt.num(hoveredPoint.load, 1)} kg`}`,
    `1RM: ${hoveredPoint.one_rm == null ? '-' : `${fmt.num(hoveredPoint.one_rm, 1)} kg`}`,
    hoveredPoint.exercise || '',
    ...tooltipComparisons.map((benchmark) => `${benchmark.label} (Power): ${benchmark.comparison.text}`),
  ] : [];
  const tooltip = hoveredPoint
    ? compactRowsTooltip(pointX(hoveredPoint), contentW, height, tooltipLines.length, tooltipLines)
    : null;
  const powerPath = usableRows.map((row, i) => `${i === 0 ? 'M' : 'L'} ${pointX(row).toFixed(1)} ${powerY(row.power).toFixed(1)}`).join(' ');
  const loadRows = usableRows.filter((row) => row.load != null);
  const oneRmRows = usableRows.filter((row) => row.one_rm != null);
  const loadPath = loadRows.map((row, i) => `${i === 0 ? 'M' : 'L'} ${pointX(row).toFixed(1)} ${kgY(row.load).toFixed(1)}`).join(' ');
  const oneRmPath = oneRmRows.map((row, i) => `${i === 0 ? 'M' : 'L'} ${pointX(row).toFixed(1)} ${kgY(row.one_rm).toFixed(1)}`).join(' ');

  return (
    <div style={{ width: '100%', height, display: 'grid', gridTemplateColumns: `${axisW}px minmax(0, 1fr) ${rightAxisW}px` }}>
      <svg width={axisW} height={height} style={{ display: 'block', overflow: 'visible' }}>
        <text x={axisW - 8} y="13" textAnchor="end" fontSize="9" fill="currentColor" opacity="0.55" fontFamily="ui-monospace, monospace">W</text>
        {powerTicks.map((tick, i) => (
          <text key={i} x={axisW - 8} y={powerY(tick) + 3} textAnchor="end" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">{fmt.int(tick)}</text>
        ))}
      </svg>
      <div className="chart-scroll" style={{ overflowX: 'auto', overflowY: 'hidden', minWidth: 0, paddingBottom: 2 }}>
        <svg width={contentW} height={height} style={{ display: 'block' }}>
          {powerTicks.map((tick, i) => (
            <line key={i} x1={padX} x2={padX + plotW} y1={powerY(tick)} y2={powerY(tick)} stroke="currentColor" opacity="0.07" />
          ))}
          {xTicks.map((tick, i) => (
            <text key={i} x={sx(tick)} y={padT + h + 24} textAnchor="middle" fontSize="10" fill="currentColor" opacity="0.5" fontFamily="ui-monospace, monospace">
              {xMode === 'sequence' ? fmtChartDate(usableRows[Math.min(usableRows.length - 1, Math.max(0, Math.round(tick)))]._metric_time) : fmtChartDate(tick)}
            </text>
          ))}
          <path d={powerPath} fill="none" stroke="#8b5cf6" strokeWidth="1.75" strokeLinejoin="round" strokeLinecap="round" />
          <path d={loadPath} fill="none" stroke="#f59e0b" strokeWidth="1.5" strokeDasharray="4 3" strokeLinejoin="round" strokeLinecap="round" />
          <path d={oneRmPath} fill="none" stroke="#d946ef" strokeWidth="1.5" strokeDasharray="1 4" strokeLinejoin="round" strokeLinecap="round" />
          {usableRows.map((row, i) => <circle key={`power-${i}`} cx={pointX(row)} cy={powerY(row.power)} r="2.5" fill="#8b5cf6" />)}
          {loadRows.map((row, i) => <circle key={`load-${i}`} cx={pointX(row)} cy={kgY(row.load)} r="2" fill="#f59e0b" />)}
          {oneRmRows.map((row, i) => <circle key={`one-rm-${i}`} cx={pointX(row)} cy={kgY(row.one_rm)} r="2" fill="#d946ef" />)}
          {[['Power', '#8b5cf6'], ['Load', '#f59e0b'], ['1RM', '#d946ef']].map(([label, color], i) => (
            <g key={label} transform={`translate(${i * 88}, ${padT - 12})`}>
              <circle cx="0" cy="0" r="3" fill={color} />
              <text x="8" y="3" fontSize="10" fill="currentColor" opacity="0.68" fontFamily="ui-monospace, monospace">{label}</text>
            </g>
          ))}
          {usableRows.map((row, i) => (
            <rect key={`hit-${i}`} x={pointX(row) - 9} y={padT} width="18" height={h} fill="transparent" style={{ cursor: 'crosshair' }}
              onMouseEnter={() => setHoveredPoint(row)} onMouseMove={() => setHoveredPoint(row)} onMouseLeave={() => setHoveredPoint(null)} />
          ))}
          {hoveredPoint && <line x1={pointX(hoveredPoint)} x2={pointX(hoveredPoint)} y1={padT} y2={padT + h} stroke="currentColor" opacity="0.3" strokeDasharray="3 3" />}
          {tooltip && (
            <g pointerEvents="none" transform={`translate(${tooltip.x}, ${tooltip.y})`}>
              <rect width={tooltip.width} height={tooltip.height} rx="6" fill="var(--bg)" stroke="var(--border)" />
              {tooltipLines.map((line, i) => (
                <text key={i} x="12" y={18 + i * 16} fontSize="10" fill={i >= 5 ? (tooltipComparisons[i - 5]?.comparison.good ? 'var(--good)' : 'var(--bad)') : 'currentColor'}
                  opacity={i === 0 || i === 4 ? 0.68 : 0.9} fontFamily="ui-monospace, monospace">{line}</text>
              ))}
            </g>
          )}
        </svg>
      </div>
      <svg width={rightAxisW} height={height} style={{ display: 'block', overflow: 'visible' }}>
        <text x="8" y="13" textAnchor="start" fontSize="9" fill="#f59e0b" opacity="0.75" fontFamily="ui-monospace, monospace">kg</text>
        {kgTicks.map((tick, i) => (
          <text key={i} x="8" y={powerY(powerTicks[i]) + 3} textAnchor="start" fontSize="10" fill="#f59e0b" opacity="0.65" fontFamily="ui-monospace, monospace">{fmt.int(tick)}</text>
        ))}
      </svg>
    </div>
  );
}

function chartTooltip(point, contentW, height, comparisonCount = 0) {
  const width = 216;
  const contentBottom = point.detail ? 80 : 64;
  const lastComparisonBottom = comparisonCount > 0 ? 88 + (comparisonCount - 1) * 14 + 12 : 0;
  const heightBox = Math.max(contentBottom, lastComparisonBottom) + 8;
  const x = Math.max(4, Math.min(contentW - width - 4, point.x + 12));
  const y = Math.max(4, Math.min(height - heightBox - 4, point.yy - heightBox - 10));
  return { x, y, width, height: heightBox };
}

function multiMetricTooltip(pointX, contentW, height, lines = [], comparisonCount = 0) {
  const longestLine = Math.max(...lines.map((line) => String(line || '').length), 0);
  const width = Math.min(280, Math.max(150, longestLine * 6 + 34));
  const heightBox = 130 + comparisonCount * 14;
  const x = Math.max(4, Math.min(contentW - width - 4, pointX + 12));
  const y = Math.max(4, Math.min(height - heightBox - 4, 8));
  return { x, y, width, height: heightBox };
}

function compactRowsTooltip(pointX, contentW, height, rowCount, lines = []) {
  const longestLine = Math.max(...lines.map((line) => String(line || '').length), 0);
  const width = Math.min(280, Math.max(150, longestLine * 6 + 24));
  const heightBox = rowCount * 16 + 10;
  const x = Math.max(4, Math.min(contentW - width - 4, pointX + 12));
  const y = Math.max(4, Math.min(height - heightBox - 4, 8));
  return { x, y, width, height: heightBox };
}

function steppedTicks(lo, hi, step) {
  const count = Math.max(1, Math.round((hi - lo) / step));
  return Array.from({ length: count + 1 }, (_, i) => Number((lo + i * step).toFixed(10)));
}

function niceAxisStep(rawStep) {
  if (!Number.isFinite(rawStep) || rawStep <= 0) return 1;
  const magnitude = 10 ** Math.floor(Math.log10(rawStep));
  const normalized = rawStep / magnitude;
  const niceNormalized = normalized <= 1 ? 1 : normalized <= 2 ? 2 : normalized <= 5 ? 5 : 10;
  return niceNormalized * magnitude;
}

function compactMetricLabel(metric) {
  return {
    vm: 'MV',
    vmp: 'MPV',
    vmax: 'Max Vel.',
    fatigue: 'Fatigue',
  }[metric] || labelFor(metric).split(' (')[0];
}

function comparisonGap(current, benchmark, lowerBetter) {
  if (current == null || benchmark == null) return null;
  const gap = Number(current) - Number(benchmark);
  if (!Number.isFinite(gap)) return null;
  const good = lowerBetter ? gap <= 0 : gap >= 0;
  const absGap = Math.abs(gap);
  const signed = `${gap >= 0 ? '+' : '-'}${fmt.num(absGap, 2)}`;
  return { text: signed, good };
}

// ── Bar / histogram ─────────────────────────────────────────────────────────
function sourceColor(index, accent) {
  const colors = [accent, '#f59e0b', '#3b82f6', '#ef4444', '#22c55e'];
  return colors[index % colors.length];
}

function fmtChartDate(value) {
  const d = parseDateValue(value);
  if (!d) return '—';
  return d.toLocaleDateString('en-GB', {
    month: 'short',
    day: 'numeric',
    year: '2-digit',
  });
}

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
    rows: 0,
    keyMetrics: [],
    timeCol: 'date',
    athleteCol: 'athlete_id',
    cols: [
      ['trial_id', 'string'], ['athlete_id', 'integer'], ['date', 'timestamp'],
      ['test_name', 'string'], ['start_distance', 'double'], ['end_distance', 'double'],
      ['checkpoint_count', 'integer'],
    ],
  },
  sprint_segments_gold: {
    rows: 0,
    keyMetrics: [
      'segment_time', 'average_velocity', 'acceleration_from_rest',
      'velocity_gain_previous', 'velocity_gain_previous_pct',
      'velocity_gain_prior_average',
    ],
    timeCol: 'date',
    athleteCol: 'athlete_id',
    cols: [
      ['segment_id', 'string'], ['trial_id', 'string'], ['athlete_id', 'integer'],
      ['date', 'timestamp'], ['test_name', 'string'],
      ['start_checkpoint_index', 'integer'], ['end_checkpoint_index', 'integer'],
      ['segment_index', 'integer'], ['start_distance', 'double'], ['end_distance', 'double'],
      ['segment_distance', 'double'], ['segment_time', 'double'],
      ['segment_type', 'string'], ['average_velocity', 'double'],
      ['acceleration_from_rest', 'double'], ['velocity_gain_previous', 'double'],
      ['velocity_gain_previous_pct', 'double'], ['velocity_gain_prior_average', 'double'],
      ['is_adjacent', 'boolean'], ['is_full_trial', 'boolean'],
    ],
  },
  adr_encoder_gold: {
    rows: 1196,
    keyMetrics: ['vm', 'vmp', 'vmax', 'power', 'load', 'pct_1rm', 'fatigue'],
    timeCol: 'test_date',
    athleteCol: 'athlete_id',
    cols: [
      ['session_id', 'string'], ['session_name', 'string'], ['test_date', 'timestamp'],
      ['global_rep', 'integer'], ['set_rep_label', 'string'],
      ['vm', 'double'], ['vmp', 'double'], ['vmax', 'double'],
      ['rom', 'double'], ['one_rm', 'double'], ['power', 'double'], ['load', 'double'],
      ['exercise', 'string'], ['fatigue', 'double'], ['pct_1rm', 'double'],
      ['exercise_id', 'integer'], ['athlete_id', 'integer'],
    ],
  },
  exercises_gold: {
    rows: 0,
    keyMetrics: [],
    cols: [
      ['exercise_id', 'integer'], ['name', 'string'],
      ['device_type', 'string'], ['description', 'string'],
    ],
  },
  jump_results_gold: {
    rows: 0,
    keyMetrics: ['jump_height_cm', 'rsi', 'flight_time', 'contact_time', 'normalized_power_w_kg', 'jump_power_w'],
    timeCol: 'date',
    athleteCol: 'athlete_id',
    cols: [
      ['jump_id', 'string'], ['athlete_id', 'integer'], ['source_system', 'string'],
      ['source_record_id', 'string'], ['session_id', 'string'], ['session_name', 'string'],
      ['date', 'timestamp'], ['jump_type_id', 'integer'],
      ['series_jump_number', 'integer'],
      ['flight_time', 'double'], ['contact_time', 'double'],
      ['jump_height_cm', 'double'], ['rsi', 'double'], ['body_weight_kg', 'double'],
      ['extra_weight_kg', 'double'], ['extra_weight_percent', 'double'], ['initial_speed_ms', 'double'],
      ['q_index', 'double'], ['dj_index', 'double'], ['dynamic_rebound_index', 'double'],
      ['stiffness', 'double'], ['jump_power_w', 'double'], ['jump_power_formula', 'string'],
      ['normalized_power_w_kg', 'double'],
      ['box_height_cm', 'double'], ['fall_height_cm', 'double'],
      ['series_id', 'integer'], ['series_jump_count', 'integer'], ['series_total_time', 'double'],
      ['series_avg_flight_time', 'double'], ['series_max_flight_time', 'double'],
      ['series_avg_contact_time', 'double'], ['series_max_contact_time', 'double'],
      ['series_reactive_bosco_power_w', 'double'],
      ['series_normalized_reactive_bosco_power_w_kg', 'double'],
    ],
  },
  jump_types_gold: {
    rows: 23,
    keyMetrics: [],
    timeCol: null,
    athleteCol: null,
    cols: [
      ['jump_type_id', 'integer'], ['name', 'string'], ['variant', 'string'],
      ['description', 'string'], ['description_long', 'string'],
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
      ['is_active', 'boolean'],
    ],
  },
};

// Pretty labels for known metrics
const METRIC_LABELS = {
  segment_time: 'Segment time (s)',
  average_velocity: 'Average velocity (m/s)',
  acceleration_from_rest: 'Acceleration from rest (m/s²)',
  velocity_gain_previous: 'Velocity gain vs previous (m/s)',
  velocity_gain_previous_pct: 'Velocity gain vs previous (%)',
  velocity_gain_prior_average: 'Velocity gain vs prior average (m/s)',
  acceleration: 'Acceleration (m/s²)',
  velocity_gain_pct: 'Velocity gain (%)',
  vm: 'Mean velocity (m/s)',
  vmp: 'Mean propulsive velocity (m/s)',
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
  jump_height_cm: 'Jump height (cm)',
  jump_height_m: 'Jump height (m)',
  flight_time: 'Flight time (s)',
  contact_time: 'Contact time (s)',
  max_flight_time: 'Max flight time (s)',
  max_contact_time: 'Max contact time (s)',
  avg_flight_time: 'Avg flight time (s)',
  avg_contact_time: 'Avg contact time (s)',
  jump_power_w: 'Jump power (W)',
  normalized_power_w_kg: 'Normalized power (W/kg)',
  reactive_bosco_power_w: 'Reactive Bosco power (W)',
  normalized_reactive_bosco_power_w_kg: 'Normalized reactive Bosco power (W/kg)',
  reactive_strength_index: 'Reactive strength index',
  dynamic_rebound_index: 'Dynamic rebound index',
  q_index: 'Q index',
  dj_index: 'DJ index',
  stiffness: 'Stiffness',
  session_max_jump_height_cm: 'Session max jump height (cm)',
  session_min_jump_height_cm: 'Session min jump height (cm)',
  session_avg_jump_height_cm: 'Session avg jump height (cm)',
  session_max_normalized_power_w_kg: 'Session max normalized power (W/kg)',
  session_min_normalized_power_w_kg: 'Session min normalized power (W/kg)',
  session_avg_normalized_power_w_kg: 'Session avg normalized power (W/kg)',
  session_max_reactive_strength_index: 'Session max RSI',
  session_min_reactive_strength_index: 'Session min RSI',
  session_avg_reactive_strength_index: 'Session avg RSI',
  season_to_date_max_jump_height_cm: 'Season max jump height (cm)',
  season_to_date_min_jump_height_cm: 'Season min jump height (cm)',
  season_to_date_max_normalized_power_w_kg: 'Season max normalized power (W/kg)',
  season_to_date_min_normalized_power_w_kg: 'Season min normalized power (W/kg)',
  season_to_date_max_reactive_strength_index: 'Season max RSI',
  season_to_date_min_reactive_strength_index: 'Season min RSI',
};
const labelFor = (k) => METRIC_LABELS[k] || k.replace(/_/g, ' ');
const lowerIsBetter = (k) => /^(segment_time|finish_time|split_time|second_split_time|fatigue|contact_time_ms|contact_time|max_contact_time|avg_contact_time)$/.test(k);

Object.assign(window, {
  DataProvider, useData, fmt, stats, Sparkline, TrendChart, MultiMetricTrendChart, PowerLoadTrendChart, Histogram, Stat,
  SCHEMAS, METRIC_LABELS, labelFor, lowerIsBetter, formatSprintDistanceRange,
});
