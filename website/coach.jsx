// coach.jsx — Variation A: Coach Dashboard
// Single-column, athlete-focused. Pick athlete + metric → trend, recent
// sessions, distribution, data quality. Optimized for "how is X progressing".

function CoachDashboard({ accent = '#10b981', density = 'regular' }) {
  const data = useData();
  const [athleteId, setAthleteId] = React.useState('ATH-001');
  const [metric, setMetric] = React.useState('finish_time');
  const [range, setRange] = React.useState('all'); // 30d, 90d, all
  const [testType, setTestType] = React.useState('all');
  const [distanceFilter, setDistanceFilter] = React.useState('all');
  const [segmentMode, setSegmentMode] = React.useState('all');
  const athleteNumericId = Number(athleteId.replace('ATH-', ''));

  const ath = data.byAth[athleteId];
  const pad = density === 'compact' ? 16 : density === 'comfy' ? 28 : 22;
  const gap = density === 'compact' ? 12 : density === 'comfy' ? 20 : 16;

  // Pick which table this metric lives in
  const metricTable = React.useMemo(() => {
    for (const [t, schema] of Object.entries(SCHEMAS)) {
      if (schema.keyMetrics.includes(metric)) return t;
    }
    return 'sprint_trials_gold';
  }, [metric]);

  const allRows = data.tables[metricTable] || [];
  const timeCol = SCHEMAS[metricTable].timeCol;
  const testTypeCol = metricTable === 'adr_encoder_gold' ? 'exercise'
                    : metricTable === 'adr_jumping_gold' ? 'jump_type'
                    : 'test_name';
  const isSprint = metricTable === 'sprint_trials_gold';

  const sprintMetricOptions = React.useMemo(() => {
    if (!isSprint) return [];
    if (segmentMode === 'start_split') return ['split_time', 'velocity_split', 'acceleration_from_rest_split'];
    if (segmentMode === 'split_end') return ['second_split_time', 'velocity_finish', 'acceleration', 'velocity_gain_pct'];
    return ['finish_time', 'split_time', 'second_split_time', 'velocity_split', 'velocity_finish', 'velocity_average', 'acceleration', 'velocity_gain_pct', 'acceleration_from_rest_split'];
  }, [isSprint, segmentMode]);

  const metricOptions = React.useMemo(() => {
    if (isSprint) return sprintMetricOptions;
    return ['finish_time','split_time','velocity_finish','velocity_average','acceleration','velocity_gain_pct','vm','vmp','vmax','power','load','pct_1rm','fatigue','height_cm','flight_time_ms','contact_time_ms','rsi'];
  }, [isSprint, sprintMetricOptions]);

  const testTypeOptions = React.useMemo(() => {
    const vals = new Set();
    allRows
      .filter((r) => Number(r.athlete_id) === athleteNumericId)
      .forEach((r) => {
        const value = r[testTypeCol];
        if (value != null && String(value).trim() !== '') vals.add(String(value));
      });
    return ['all', ...Array.from(vals).sort((a, b) => a.localeCompare(b))];
  }, [allRows, athleteNumericId, testTypeCol]);

  React.useEffect(() => {
    if (!testTypeOptions.includes(testType)) setTestType('all');
  }, [testTypeOptions, testType]);

  const distanceOptions = React.useMemo(() => {
    if (!isSprint) return ['all'];
    const vals = new Set();
    allRows
      .filter((r) => Number(r.athlete_id) === athleteNumericId)
      .forEach((r) => {
        if (r.total_distance != null && !Number.isNaN(Number(r.total_distance))) vals.add(Number(r.total_distance));
      });
    return ['all', ...Array.from(vals).sort((a, b) => a - b).map((v) => String(v))];
  }, [isSprint, allRows, athleteNumericId]);

  React.useEffect(() => {
    if (!distanceOptions.includes(distanceFilter)) setDistanceFilter('all');
  }, [distanceOptions, distanceFilter]);

  React.useEffect(() => {
    if (!metricOptions.includes(metric)) setMetric(metricOptions[0] || 'finish_time');
  }, [metricOptions, metric]);

  // Filter to selected athlete + range
  const athRows = React.useMemo(() => {
    let rows = allRows.filter((r) => Number(r.athlete_id) === athleteNumericId);
    if (testType !== 'all') {
      rows = rows.filter((r) => String(r[testTypeCol] || '') === testType);
    }
    if (isSprint && distanceFilter !== 'all') {
      rows = rows.filter((r) => String(r.total_distance) === distanceFilter);
    }
    if (range !== 'all') {
      const days = range === '30d' ? 30 : 90;
      const dates = rows.map((r) => +new Date(r[timeCol])).sort((a, b) => b - a);
      if (dates.length) {
        const cutoff = dates[0] - days * 86400000;
        rows = rows.filter((r) => +new Date(r[timeCol]) >= cutoff);
      }
    }
    return rows.slice().sort((a, b) => +new Date(a[timeCol]) - +new Date(b[timeCol]));
  }, [allRows, athleteNumericId, testType, testTypeCol, isSprint, distanceFilter, range, timeCol]);

  // Series for the trend chart
  const series = athRows
    .filter((r) => r[metric] != null)
    .map((r) => ({ date: r[timeCol], y: r[metric] }));

  const values = series.map((p) => p.y);
  const lower = lowerIsBetter(metric);
  const latest = values.at(-1);
  const previous = values.length > 1 ? values.at(-2) : null;
  const delta = latest != null && previous != null ? latest - previous : null;
  const best = lower ? stats.min(values) : stats.max(values);
  const mean = stats.mean(values);
  const std = stats.std(values);
  const totalAcrossAll = allRows.filter((r) => Number(r.athlete_id) === athleteNumericId).length;

  // Other key metrics for compact sparkline strip
  const otherMetrics = ['finish_time', 'velocity_finish', 'vm', 'power', 'height_cm', 'rsi'];
  const sparkData = otherMetrics.map((m) => {
    let table;
    for (const [t, s] of Object.entries(SCHEMAS)) if (s.keyMetrics.includes(m)) { table = t; break; }
    if (!table) return null;
    const rows = (data.tables[table] || []).filter((r) => Number(r.athlete_id) === athleteNumericId && r[m] != null)
      .sort((a, b) => +new Date(a[SCHEMAS[table].timeCol]) - +new Date(b[SCHEMAS[table].timeCol]));
    if (rows.length < 2) return { metric: m, points: [], n: rows.length };
    const ts = SCHEMAS[table].timeCol;
    return { metric: m, points: rows.map((r) => ({ y: r[m] })), n: rows.length, last: rows.at(-1)[m], first: rows[0][m] };
  }).filter(Boolean);

  // Recent sessions (last 8 across all tables for this athlete)
  const recentSessions = React.useMemo(() => {
    const items = [];
    Object.entries(data.tables).forEach(([table, rows]) => {
      if (table === 'athletes_gold') return;
      const tc = SCHEMAS[table].timeCol;
      rows.filter((r) => Number(r.athlete_id) === athleteNumericId).forEach((r) => {
        items.push({ table, date: r[tc], row: r });
      });
    });
    return items.sort((a, b) => +new Date(b.date) - +new Date(a.date)).slice(0, 8);
  }, [data, athleteNumericId]);

  // Data quality flags for this athlete
  const dq = React.useMemo(() => {
    const issues = [];
    Object.entries(data.tables).forEach(([table, rows]) => {
      if (table === 'athletes_gold') return;
      const myRows = rows.filter((r) => Number(r.athlete_id) === athleteNumericId);
      if (!myRows.length) return;
      SCHEMAS[table].keyMetrics.forEach((m) => {
        const nullPct = stats.nullPct(myRows.map((r) => r[m]));
        if (nullPct > 0) issues.push({ table, metric: m, nullPct, n: myRows.length });
      });
    });
    return issues;
  }, [data, athleteNumericId]);

  // Group by — bar chart for selected metric grouped by exercise/test_name
  const groupCol = metricTable === 'adr_encoder_gold' ? 'exercise'
                : metricTable === 'adr_jumping_gold' ? 'jump_type'
                : 'test_name';
  const grouped = React.useMemo(() => {
    const buckets = {};
    athRows.forEach((r) => {
      if (r[metric] == null) return;
      const k = r[groupCol] || '—';
      (buckets[k] ||= []).push(r[metric]);
    });
    return Object.entries(buckets).map(([k, v]) => ({
      key: k, mean: stats.mean(v), best: lower ? stats.min(v) : stats.max(v), n: v.length,
    })).sort((a, b) => b.n - a.n);
  }, [athRows, metric, groupCol, lower]);

  return (
    <div style={{ height: '100%', display: 'flex', flexDirection: 'column', background: 'var(--bg)', color: 'var(--fg)', fontFamily: 'var(--font)', overflow: 'hidden' }}>
      {/* Header */}
      <header style={{ padding: `${pad - 4}px ${pad}px`, borderBottom: '1px solid var(--border)', display: 'flex', alignItems: 'center', gap: 12, flexShrink: 0 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <div style={{ width: 22, height: 22, borderRadius: 5, background: accent, position: 'relative' }}>
            <div style={{ position: 'absolute', inset: 4, background: 'var(--bg)', borderRadius: 2 }} />
            <div style={{ position: 'absolute', inset: 7, background: accent, borderRadius: 1 }} />
          </div>
          <div style={{ fontSize: 14, fontWeight: 600, letterSpacing: '-0.01em' }}>Athletics</div>
          <div style={{ fontSize: 12, color: 'var(--muted)', padding: '2px 8px', border: '1px solid var(--border)', borderRadius: 4 }}>v0.1 · gold</div>
        </div>
        <div style={{ flex: 1 }} />
        <div style={{ fontSize: 11, color: 'var(--muted)', fontFamily: 'var(--mono)' }}>
          {Object.values(data.tables).reduce((s, t) => s + t.length, 0).toLocaleString()} rows · 4 tables
        </div>
      </header>

      <div style={{ flex: 1, overflow: 'auto' }}>
        <div style={{ maxWidth: 1100, margin: '0 auto', padding: pad }}>
          {/* Athlete picker row */}
          <div style={{ display: 'flex', alignItems: 'flex-start', gap: 16, marginBottom: gap * 1.5 }}>
            <AthleteAvatar ath={ath} accent={accent} />
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 4 }}>Athlete</div>
              <select value={athleteId} onChange={(e) => setAthleteId(e.target.value)}
                style={{
                  appearance: 'none', border: 'none', background: 'transparent', color: 'var(--fg)',
                  fontSize: 28, fontWeight: 600, letterSpacing: '-0.02em', padding: 0, cursor: 'pointer',
                  fontFamily: 'inherit', outline: 'none', maxWidth: '100%',
                }}>
                {data.athletes.map((a) => (
                  <option key={a.id} value={`ATH-${String(a.id).padStart(3, '0')}`}>{a.full_name}</option>
                ))}
              </select>
              <div style={{ fontSize: 13, color: 'var(--muted)', marginTop: 2, display: 'flex', gap: 14, flexWrap: 'wrap' }}>
                <span><span style={{ fontFamily: 'var(--mono)' }}>{`ATH-${String(ath.id).padStart(3, '0')}`}</span></span>
                <span>·</span>
                <span>{ath.profile} · {ath.gender} · b. {ath.year}</span>
                <span>·</span>
                <span style={{ fontFamily: 'var(--mono)' }}>{totalAcrossAll} records in {labelFor(metric).split(' (')[0]}</span>
              </div>
            </div>
          </div>

          {/* Sparkline strip */}
          <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))', gap, marginBottom: gap * 1.5 }}>
            {sparkData.map((s) => {
              const lb = lowerIsBetter(s.metric);
              const trend = s.points.length > 1 ? s.points.at(-1).y - s.points[0].y : 0;
              const isMe = s.metric === metric;
              return (
                <button key={s.metric}
                  onClick={() => setMetric(s.metric)}
                  style={{
                    textAlign: 'left', border: '1px solid', borderColor: isMe ? accent : 'var(--border)',
                    borderRadius: 8, padding: '10px 12px', background: isMe ? 'var(--bg-soft)' : 'transparent',
                    cursor: 'pointer', fontFamily: 'inherit', color: 'var(--fg)',
                  }}>
                  <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.04em', marginBottom: 4 }}>
                    {labelFor(s.metric).split(' (')[0]}
                  </div>
                  <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-end' }}>
                    <span style={{ fontSize: 18, fontWeight: 600, fontVariantNumeric: 'tabular-nums' }}>
                      {s.last != null ? fmt.num(s.last, 2) : '—'}
                    </span>
                    {s.points.length > 1 && (
                      <Sparkline points={s.points} width={70} height={24} color={accent} />
                    )}
                  </div>
                  <div style={{ fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)', marginTop: 2 }}>
                    n={s.n}{trend !== 0 && (
                      <span style={{ color: (lb ? trend < 0 : trend > 0) ? 'var(--good)' : 'var(--bad)', marginLeft: 6 }}>
                        {trend > 0 ? '+' : ''}{trend.toFixed(2)}
                      </span>
                    )}
                  </div>
                </button>
              );
            })}
          </div>

          {/* Main trend card */}
          <section style={{ border: '1px solid var(--border)', borderRadius: 10, marginBottom: gap }}>
            <div style={{ display: 'flex', alignItems: 'center', padding: `${pad - 6}px ${pad}px`, borderBottom: '1px solid var(--border)', gap: 12 }}>
              <div style={{ flex: 1 }}>
                <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em' }}>Trend</div>
                <div style={{ fontSize: 16, fontWeight: 600, marginTop: 2 }}>{labelFor(metric)}</div>
              </div>
              <select value={testType} onChange={(e) => setTestType(e.target.value)}
                style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                  backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                {testTypeOptions.map((value) => (
                  <option key={value} value={value}>{value === 'all' ? `All ${testTypeCol.replace('_', ' ')}` : value}</option>
                ))}
              </select>
              {isSprint && (
                <>
                  <select value={distanceFilter} onChange={(e) => setDistanceFilter(e.target.value)}
                    style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                      backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                    {distanceOptions.map((value) => (
                      <option key={value} value={value}>{value === 'all' ? 'All distances' : `${value} m`}</option>
                    ))}
                  </select>
                  <select value={segmentMode} onChange={(e) => setSegmentMode(e.target.value)}
                    style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                      backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                    <option value="all">All segments</option>
                    <option value="start_split">Start-&gt;Split</option>
                    <option value="split_end">Split-&gt;End</option>
                  </select>
                </>
              )}
              <select value={metric} onChange={(e) => setMetric(e.target.value)}
                style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                  backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                {metricOptions.map((m) =>
                  <option key={m} value={m}>{labelFor(m)}</option>
                )}
              </select>
              <div style={{ display: 'flex', border: '1px solid var(--border)', borderRadius: 6, overflow: 'hidden' }}>
                {['30d','90d','all'].map((r) => (
                  <button key={r} onClick={() => setRange(r)}
                    style={{ border: 'none', background: range === r ? 'var(--bg-soft)' : 'transparent',
                      color: range === r ? 'var(--fg)' : 'var(--muted)',
                      fontSize: 11, padding: '5px 10px', cursor: 'pointer', fontFamily: 'inherit',
                      borderRight: r !== 'all' ? '1px solid var(--border)' : 'none' }}>
                    {r}
                  </button>
                ))}
              </div>
            </div>
            <div style={{ display: 'grid', gridTemplateColumns: '180px 1fr', gap: 0 }}>
              {/* Stats column */}
              <div style={{ padding: pad, borderRight: '1px solid var(--border)', display: 'flex', flexDirection: 'column', gap: 14 }}>
                <Stat label="Latest" value={latest != null ? fmt.num(latest, 2) : '—'} delta={delta} lowerBetter={lower} />
                <Stat label="Best" value={best != null ? fmt.num(best, 2) : '—'} hint={lower ? 'lowest' : 'highest'} />
                <Stat label="Mean" value={mean != null ? fmt.num(mean, 2) : '—'} hint={`σ ${std != null ? fmt.num(std, 2) : '—'}`} />
                <Stat label="Records" value={fmt.int(values.length)} hint={range === 'all' ? 'all time' : `last ${range}`} />
              </div>
              {/* Chart */}
              <div style={{ padding: pad, minHeight: 260 }}>
                <TrendChart series={series} width={680} height={240} accent={accent} lowerBetter={lower} />
              </div>
            </div>
          </section>

          {/* Two-column row: distribution + by group */}
          <div style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap, marginBottom: gap }}>
            <section style={{ border: '1px solid var(--border)', borderRadius: 10, padding: pad }}>
              <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 10 }}>Distribution</div>
              <Histogram values={values} width={400} height={100} accent={accent} />
              <div style={{ display: 'flex', justifyContent: 'space-between', fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)', marginTop: 6 }}>
                <span>min {stats.min(values) != null ? fmt.num(stats.min(values), 2) : '—'}</span>
                <span>median {stats.median(values) != null ? fmt.num(stats.median(values), 2) : '—'}</span>
                <span>max {stats.max(values) != null ? fmt.num(stats.max(values), 2) : '—'}</span>
              </div>
            </section>
            <section style={{ border: '1px solid var(--border)', borderRadius: 10, padding: pad }}>
              <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 10 }}>By {groupCol.replace('_', ' ')}</div>
              {grouped.length === 0 ? (
                <div style={{ fontSize: 12, color: 'var(--muted)' }}>No groups in selection.</div>
              ) : (
                <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                  {grouped.map((g) => {
                    const maxVal = Math.max(...grouped.map((x) => Math.abs(x.mean || 0)));
                    return (
                      <div key={g.key} style={{ display: 'grid', gridTemplateColumns: '110px 1fr 70px 30px', alignItems: 'center', gap: 8, fontSize: 12 }}>
                        <span style={{ color: 'var(--fg)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{g.key}</span>
                        <div style={{ height: 14, background: 'var(--bg-soft)', borderRadius: 3, position: 'relative', overflow: 'hidden' }}>
                          <div style={{ width: `${maxVal > 0 ? Math.abs(g.mean) / maxVal * 100 : 0}%`, height: '100%', background: accent, opacity: 0.7, borderRadius: 3 }} />
                        </div>
                        <span style={{ fontFamily: 'var(--mono)', textAlign: 'right' }}>{fmt.num(g.mean, 2)}</span>
                        <span style={{ fontFamily: 'var(--mono)', color: 'var(--muted)', fontSize: 10, textAlign: 'right' }}>{g.n}</span>
                      </div>
                    );
                  })}
                </div>
              )}
            </section>
          </div>

          {/* Recent sessions table */}
          <section style={{ border: '1px solid var(--border)', borderRadius: 10, marginBottom: gap }}>
            <div style={{ padding: `${pad - 6}px ${pad}px`, borderBottom: '1px solid var(--border)' }}>
              <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em' }}>Recent sessions</div>
              <div style={{ fontSize: 13, color: 'var(--muted)', marginTop: 2 }}>Last 8 records across all tables</div>
            </div>
            <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 12, fontFamily: 'var(--mono)' }}>
              <thead>
                <tr style={{ color: 'var(--muted)', textAlign: 'left' }}>
                  <th style={{ padding: '8px 16px', fontWeight: 500 }}>Date</th>
                  <th style={{ padding: '8px 16px', fontWeight: 500 }}>Table</th>
                  <th style={{ padding: '8px 16px', fontWeight: 500 }}>Detail</th>
                  <th style={{ padding: '8px 16px', fontWeight: 500, textAlign: 'right' }}>Key value</th>
                </tr>
              </thead>
              <tbody>
                {recentSessions.map((s, i) => {
                  const km = SCHEMAS[s.table].keyMetrics[0];
                  const detail = s.row.exercise || s.row.jump_type || s.row.test_name || s.row.session_name || '';
                  return (
                    <tr key={i} style={{ borderTop: '1px solid var(--border)' }}>
                      <td style={{ padding: '8px 16px' }}>{fmt.date(s.date)}</td>
                      <td style={{ padding: '8px 16px', color: 'var(--muted)' }}>{s.table.replace('_gold', '')}</td>
                      <td style={{ padding: '8px 16px', fontFamily: 'var(--font)' }}>{detail}</td>
                      <td style={{ padding: '8px 16px', textAlign: 'right' }}>
                        {labelFor(km).split(' (')[0]}: {fmt.num(s.row[km], 2)}
                      </td>
                    </tr>
                  );
                })}
                {recentSessions.length === 0 && (
                  <tr><td colSpan={4} style={{ padding: 20, textAlign: 'center', color: 'var(--muted)' }}>No sessions yet.</td></tr>
                )}
              </tbody>
            </table>
          </section>

          {/* Data quality */}
          <section style={{ border: '1px solid var(--border)', borderRadius: 10, padding: pad, marginBottom: pad }}>
            <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 10 }}>Data quality</div>
            {dq.length === 0 ? (
              <div style={{ fontSize: 13, color: 'var(--good)' }}>✓ No null values in key metrics for this athlete.</div>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                {dq.map((d, i) => (
                  <div key={i} style={{ display: 'grid', gridTemplateColumns: '160px 180px 1fr 60px', gap: 12, fontSize: 12, alignItems: 'center', fontFamily: 'var(--mono)' }}>
                    <span style={{ color: 'var(--muted)' }}>{d.table.replace('_gold', '')}</span>
                    <span>{labelFor(d.metric).split(' (')[0]}</span>
                    <div style={{ height: 6, background: 'var(--bg-soft)', borderRadius: 3, overflow: 'hidden' }}>
                      <div style={{ width: `${Math.min(100, d.nullPct)}%`, height: '100%', background: 'var(--bad)', opacity: 0.7 }} />
                    </div>
                    <span style={{ textAlign: 'right', color: 'var(--bad)' }}>{fmt.pct(d.nullPct)}</span>
                  </div>
                ))}
              </div>
            )}
          </section>
        </div>
      </div>
    </div>
  );
}

function AthleteAvatar({ ath, accent }) {
  const first = (ath?.name || '').trim();
  const last = (ath?.lastname || '').trim();
  const initials = ((first[0] || '') + (last[0] || '') || (first.slice(0, 2) || '?')).toUpperCase();
  return (
    <div style={{
      width: 56, height: 56, borderRadius: 8,
      background: 'var(--bg-soft)', border: '1px solid var(--border)',
      display: 'flex', alignItems: 'center', justifyContent: 'center',
      fontSize: 18, fontWeight: 600, fontFamily: 'var(--mono)',
      color: accent, flexShrink: 0,
    }}>
      {initials}
    </div>
  );
}

Object.assign(window, { CoachDashboard });
