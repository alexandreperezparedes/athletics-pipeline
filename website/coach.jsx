// coach.jsx - Variation A: Coach Dashboard
// Single-column, athlete-focused. Pick athlete + metric -> trend, recent
// sessions, distribution, data quality. Optimized for "how is X progressing".

const METRIC_GROUPS = {
  sprint: [
    'segment_time', 'average_velocity', 'acceleration_from_rest',
    'velocity_gain_previous', 'velocity_gain_previous_pct', 'velocity_gain_prior_average',
  ],
  encoder: ['vm', 'vmp', 'vmax', 'power', 'load', 'pct_1rm', 'fatigue'],
  jumping: [
    'jump_height_cm', 'rsi', 'normalized_power_w_kg', 'jump_power_w', 'flight_time', 'contact_time',
  ],
};

const METRIC_ALIASES = {};

function CoachDashboard({ accent = '#10b981', density = 'regular' }) {
  const data = useData();
  const [athleteId, setAthleteId] = React.useState('ATH-001');
  const [metric, setMetric] = React.useState('average_velocity');
  const [range, setRange] = React.useState('all'); // 30d, 90d, all
  const [testType, setTestType] = React.useState('all');
  const [distanceFilter, setDistanceFilter] = React.useState('all');
  const [sprintScope, setSprintScope] = React.useState('all');
  const [segmentType, setSegmentType] = React.useState('all');
  const [comparisonGroup, setComparisonGroup] = React.useState('test');
  const [loadFilter, setLoadFilter] = React.useState('all');
  const [xScaleMode, setXScaleMode] = React.useState('sequence');
  const [showInactive, setShowInactive] = React.useState(false);
  const [athleteQuery, setAthleteQuery] = React.useState('');
  const [metricSources, setMetricSources] = React.useState([]);
  const [chartPaneWidth, setChartPaneWidth] = React.useState(0);
  const chartPaneRef = React.useRef(null);
  const athleteNumericId = Number(athleteId.replace('ATH-', ''));

  const ath = data.byAth[athleteId];
  const pad = density === 'compact' ? 16 : density === 'comfy' ? 28 : 22;
  const gap = density === 'compact' ? 12 : density === 'comfy' ? 20 : 16;

  const metricSourceOptions = React.useMemo(() => (
    metricSourcesFor(metric).filter((option) => athleteHasMetricInSource(data, athleteNumericId, metric, option.table))
  ), [data, athleteNumericId, metric]);
  const activeMetricSources = React.useMemo(() => {
    const selected = metricSources.filter((table) =>
      metricSourceOptions.some((option) => option.table === table)
    );
    return selected.length ? selected : metricSourceOptions.map((option) => option.table);
  }, [metricSources, metricSourceOptions]);
  const primaryMetricTable = activeMetricSources[0] || metricSourceOptions[0]?.table || 'sprint_segments_gold';

  React.useEffect(() => {
    setMetricSources(metricSourceOptions.map((option) => option.table));
  }, [metric]);

  const sourceRows = React.useMemo(() => (
    activeMetricSources.flatMap((table) => {
      const schema = SCHEMAS[table];
      if (!schema) return [];
      const metricColumn = metricColumnFor(metric, table);
      return (data.tables[table] || []).map((row) => {
        const jumpTypeName = table === 'jump_results_gold'
          ? data.jumpTypesById[row.jump_type_id]?.name
          : null;
        return {
          ...row,
          _jump_type_name: jumpTypeName,
          _metric_source_table: table,
          _metric_source: sourceLabel(table),
          _metric_time_col: schema.timeCol,
          _metric_value: row[metricColumn],
        };
      });
    })
  ), [activeMetricSources, data.tables, metric]);
  const allRows = sourceRows;
  const timeCol = '_metric_time';
  const testTypeCol = primaryMetricTable === 'adr_encoder_gold' ? 'exercise'
                    : primaryMetricTable === 'jump_results_gold' ? '_jump_type_name'
                    : 'test_name';
  const allTestTypeLabel = primaryMetricTable === 'jump_results_gold' ? 'All jumps'
                         : primaryMetricTable === 'adr_encoder_gold' ? 'All exercises'
                         : 'All tests';
  const isSprint = primaryMetricTable === 'sprint_segments_gold';
  const isEncoder = primaryMetricTable === 'adr_encoder_gold';
  const canFilterByLoad = isEncoder && metric !== 'load';
  const showSprintTimesChart = false;
  const showVelocityFatigueChart = isEncoder && ['vm', 'vmp', 'vmax', 'fatigue'].includes(metric);
  const showPowerLoadChart = isEncoder && metric === 'power';

  const activeMetricGroup = metricGroupFor(metric);
  const metricOptions = React.useMemo(() => (
    METRIC_GROUPS[activeMetricGroup].filter((candidate) =>
      athleteHasMetric(data, athleteNumericId, candidate)
    )
  ), [data, athleteNumericId, activeMetricGroup]);
  const firstAvailableMetric = Object.values(METRIC_GROUPS)
    .flat()
    .find((candidate) => athleteHasMetric(data, athleteNumericId, candidate));

  const athleteOptions = React.useMemo(() => (
    data.athletes.filter((a) => showInactive || a.is_active !== false || Number(a.id) === athleteNumericId)
  ), [data.athletes, showInactive, athleteNumericId]);

  React.useEffect(() => {
    if (!athleteOptions.some((a) => `ATH-${String(a.id).padStart(3, '0')}` === athleteId)) {
      const firstActive = data.athletes.find((a) => a.is_active !== false) || data.athletes[0];
      if (firstActive) setAthleteId(`ATH-${String(firstActive.id).padStart(3, '0')}`);
    }
  }, [athleteOptions, athleteId, data.athletes]);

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
        if (r.segment_distance != null && !Number.isNaN(Number(r.segment_distance))) vals.add(Number(r.segment_distance));
      });
    return ['all', ...Array.from(vals).sort((a, b) => a - b).map((v) => String(v))];
  }, [isSprint, allRows, athleteNumericId]);

  React.useEffect(() => {
    if (!distanceOptions.includes(distanceFilter)) setDistanceFilter('all');
  }, [distanceOptions, distanceFilter]);

  const loadOptions = React.useMemo(() => {
    if (!canFilterByLoad) return ['all'];
    const vals = new Set();
    allRows
      .filter((r) => Number(r.athlete_id) === athleteNumericId)
      .filter((r) => testType === 'all' || String(r[testTypeCol] || '') === testType)
      .forEach((r) => {
        if (r.load != null && !Number.isNaN(Number(r.load))) vals.add(Number(r.load));
      });
    return ['all', ...Array.from(vals).sort((a, b) => a - b).map((v) => String(v))];
  }, [canFilterByLoad, allRows, athleteNumericId, testType, testTypeCol]);

  React.useEffect(() => {
    if (!loadOptions.includes(loadFilter)) setLoadFilter('all');
  }, [loadOptions, loadFilter]);

  React.useEffect(() => {
    if (!metricOptions.includes(metric)) {
      const canonical = canonicalMetric(metric);
      setMetric(metricOptions.includes(canonical) ? canonical : metricOptions[0] || firstAvailableMetric || 'average_velocity');
    }
  }, [metricOptions, metric, firstAvailableMetric]);

  // Filter to selected athlete + range
  const athRows = React.useMemo(() => {
    let rows = allRows
      .filter((r) => Number(r.athlete_id) === athleteNumericId)
      .map((r) => ({ ...r, _metric_time: r[r._metric_time_col] }))
      .filter((r) => readableDateValue(r._metric_time) != null);
    if (testType !== 'all') {
      rows = rows.filter((r) => String(r[testTypeCol] || '') === testType);
    }
    if (isSprint && distanceFilter !== 'all') {
      rows = rows.filter((r) => String(r.segment_distance) === distanceFilter);
    }
    if (isSprint && sprintScope !== 'all') {
      rows = rows.filter((r) => sprintScope === 'full' ? r.is_full_trial : !r.is_full_trial);
    }
    if (isSprint && segmentType !== 'all') {
      rows = rows.filter((r) => r.segment_type === segmentType);
    }
    if (canFilterByLoad && loadFilter !== 'all') {
      rows = rows.filter((r) => Number(r.load) === Number(loadFilter));
    }
    if (range !== 'all') {
      const days = range === '30d' ? 30 : 90;
      const dates = rows.map((r) => readableDateValue(r[timeCol])).sort((a, b) => b - a);
      if (dates.length) {
        const cutoff = dates[0] - days * 86400000;
        rows = rows.filter((r) => readableDateValue(r[timeCol]) >= cutoff);
      }
    }
    return rows.slice().sort((a, b) => readableDateValue(a[timeCol]) - readableDateValue(b[timeCol]));
  }, [allRows, athleteNumericId, testType, testTypeCol, isSprint, distanceFilter, sprintScope, segmentType, canFilterByLoad, loadFilter, range, timeCol]);

  // Series for the trend chart
  const series = athRows
    .filter((r) => r._metric_value != null && readableDateValue(r[timeCol]) != null)
    .map((r) => ({
      date: r[timeCol],
      y: r._metric_value,
      source: r._metric_source,
      detail: [
        formatSprintDistanceRange(r),
        r.exercise || r._jump_type_name || r.test_name || r.session_name || '',
        r.load != null ? `${fmt.num(r.load, 1)} kg` : '',
      ].filter(Boolean).join(' | '),
    }));

  const values = series.map((p) => p.y);
  const lower = lowerIsBetter(metric);
  const latest = values.at(-1);
  const previous = values.length > 1 ? values.at(-2) : null;
  const delta = latest != null && previous != null ? latest - previous : null;
  const best = lower ? stats.min(values) : stats.max(values);
  const mean = stats.mean(values);
  const std = stats.std(values);
  const totalAcrossAll = allRows.filter((r) => Number(r.athlete_id) === athleteNumericId).length;
  const selectedBenchmarkRows = React.useMemo(() => comparableMetricRows(allRows, {
    testType, testTypeCol, isSprint, distanceFilter, sprintScope, segmentType, canFilterByLoad, loadFilter, range,
  }), [allRows, testType, testTypeCol, isSprint, distanceFilter, sprintScope, segmentType, canFilterByLoad, loadFilter, range]);
  const allTimeBenchmarkRows = React.useMemo(() => comparableMetricRows(allRows, {
    testType, testTypeCol, isSprint, distanceFilter, sprintScope, segmentType, canFilterByLoad, loadFilter, range: 'all',
  }), [allRows, testType, testTypeCol, isSprint, distanceFilter, sprintScope, segmentType, canFilterByLoad, loadFilter]);
  const sameGenderBest = React.useMemo(() => {
    const gender = normalizedGender(ath?.gender || ath?.gender_short);
    return bestMetricRow(selectedBenchmarkRows.filter((r) => {
      const rowAth = athleteForRow(data, r);
      return normalizedGender(rowAth?.gender || rowAth?.gender_short) === gender;
    }), lower);
  }, [selectedBenchmarkRows, data, ath, lower]);
  const athleteBestEver = React.useMemo(() => (
    bestMetricRow(allTimeBenchmarkRows.filter((r) => Number(r.athlete_id) === athleteNumericId), lower)
  ), [allTimeBenchmarkRows, athleteNumericId, lower]);
  const currentSeason = React.useMemo(() => seasonKeyForRow(athRows.at(-1)) || seasonKeyForRows(selectedBenchmarkRows), [athRows, selectedBenchmarkRows]);
  const seasonBest = React.useMemo(() => (
    bestMetricRow(
      allTimeBenchmarkRows.filter((r) =>
        Number(r.athlete_id) === athleteNumericId && seasonKeyForRow(r) === currentSeason
      ),
      lower
    )
  ), [allTimeBenchmarkRows, athleteNumericId, currentSeason, lower]);
  const benchmarkTooltips = React.useMemo(() => ([
    {
      label: 'G. Best',
      value: sameGenderBest?._metric_value,
      detail: benchmarkDetail(sameGenderBest, data, 'same gender'),
    },
    {
      label: 'PB',
      value: athleteBestEver?._metric_value,
      detail: benchmarkDetail(athleteBestEver, data, 'all time'),
    },
    {
      label: 'SB',
      value: seasonBest?._metric_value,
      detail: benchmarkDetail(seasonBest, data, currentSeason || 'current season'),
    },
    {
      label: 'Tr. Best',
      valueFor: (point) => sameDayBestForPoint(athRows, point, lower),
      detailFor: (point) => trainingBestDetailForPoint(athRows, point, data, lower),
    },
  ]), [sameGenderBest, athleteBestEver, seasonBest, currentSeason, athRows, data, lower]);
  const naturalChartWidth = Math.min(2800, series.length * (xScaleMode === 'sequence' ? 28 : 18));
  const chartWidth = Math.max(chartPaneWidth || 720, naturalChartWidth);

  React.useEffect(() => {
    const el = chartPaneRef.current;
    if (!el) return undefined;
    const update = () => setChartPaneWidth(Math.floor(el.clientWidth));
    update();
    if (typeof ResizeObserver === 'undefined') {
      window.addEventListener('resize', update);
      return () => window.removeEventListener('resize', update);
    }
    const observer = new ResizeObserver(update);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);

  // Other key metrics for compact sparkline strip
  const otherMetrics = ['segment_time', 'average_velocity', 'vm', 'vmp', 'power', 'jump_height_cm', 'normalized_power_w_kg', 'rsi'];
  const sparkData = otherMetrics.map((m) => {
    let table;
    for (const [t, s] of Object.entries(SCHEMAS)) if (s.keyMetrics.includes(m)) { table = t; break; }
    if (!table) return null;
    const rows = (data.tables[table] || []).filter((r) => Number(r.athlete_id) === athleteNumericId && r[m] != null)
      .filter((r) => readableDateValue(r[SCHEMAS[table].timeCol]) != null)
      .sort((a, b) => readableDateValue(a[SCHEMAS[table].timeCol]) - readableDateValue(b[SCHEMAS[table].timeCol]));
    if (rows.length < 2) return { metric: m, points: [], n: rows.length };
    const ts = SCHEMAS[table].timeCol;
    return { metric: m, points: rows.map((r) => ({ y: r[m] })), n: rows.length, last: rows.at(-1)[m], first: rows[0][m] };
  }).filter(Boolean);
  const focusExercises = [
    { id: 3, name: 'Half squat', legacyName: 'Media sentadilla', label: 'Half squat' },
    { id: 2, name: 'Deep squat', legacyName: 'Sentadilla profunda', label: 'Deep squat' },
  ];
  const sparkTiles = React.useMemo(() => sparkData.flatMap((s) => {
    const splitByExercise = ['vm', 'vmp', 'power'].includes(s.metric);
    if (!splitByExercise) {
      return [{ ...s, tileKey: s.metric, title: labelFor(s.metric).split(' (')[0], subtitle: null }];
    }
    return focusExercises.map((exercise) => {
      const rows = (data.tables.adr_encoder_gold || [])
        .filter((r) => Number(r.athlete_id) === athleteNumericId)
        .filter((r) => (
          Number(r.exercise_id) === exercise.id
          || normalizeSearchText(r.exercise) === normalizeSearchText(exercise.legacyName)
        ) && r[s.metric] != null)
        .sort((a, b) => readableDateValue(a[SCHEMAS.adr_encoder_gold.timeCol]) - readableDateValue(b[SCHEMAS.adr_encoder_gold.timeCol]));
      const points = rows.map((r) => ({ y: Number(r[s.metric]) }));
      return {
        tileKey: `${s.metric}:${exercise.name}`,
        metric: s.metric,
        title: s.metric === 'vm' ? 'Mean Vel.'
          : s.metric === 'vmp' ? 'Mean Propulsive Vel.'
          : 'Power',
        subtitle: exercise.label,
        points,
        n: rows.length,
        last: points.at(-1)?.y ?? null,
        trend: points.length > 1 ? points.at(-1).y - points[0].y : 0,
      };
    });
  }), [sparkData, data.tables.adr_encoder_gold, athleteNumericId]);
  const adrHeadlineMetrics = new Set(['vm', 'vmp', 'power']);
  const upperSparkTiles = sparkTiles.filter((tile) => !adrHeadlineMetrics.has(tile.metric));
  const adrSparkTiles = sparkTiles.filter((tile) => adrHeadlineMetrics.has(tile.metric));

  const renderSparkTiles = (tiles) => tiles.map((tile) => {
    const lb = lowerIsBetter(tile.metric);
    const trend = tile.trend ?? (tile.points.length > 1 ? tile.points.at(-1).y - tile.points[0].y : 0);
    const isMe = tile.metric === metric;
    return (
      <button key={tile.tileKey} className="headline-tile"
        onClick={() => setMetric(tile.metric)}
        style={{
          textAlign: 'left', border: '1px solid', borderColor: isMe ? accent : 'var(--border)',
          borderRadius: 8, padding: '10px 12px', background: isMe ? 'var(--bg-soft)' : 'transparent',
          cursor: 'pointer', fontFamily: 'inherit', color: 'var(--fg)',
        }}>
        <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.04em', marginBottom: 4 }}>
          {tile.title}
          {tile.subtitle && (
            <span style={{ display: 'block', fontSize: 9, color: 'var(--muted)', opacity: 0.72, marginTop: 1 }}>
              {tile.subtitle}
            </span>
          )}
        </div>
        <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'flex-end' }}>
          <span style={{ fontSize: 18, fontWeight: 600, fontVariantNumeric: 'tabular-nums' }}>
            {tile.last != null ? fmt.num(tile.last, 2) : '-'}
          </span>
          {tile.points.length > 1 && (
            <Sparkline points={tile.points} width={70} height={24} color={accent} />
          )}
        </div>
        <div style={{ fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)', marginTop: 2 }}>
          n={tile.n}{trend !== 0 && (
            <span style={{ color: (lb ? trend < 0 : trend > 0) ? 'var(--good)' : 'var(--bad)', marginLeft: 6 }}>
              {trend > 0 ? '+' : ''}{trend.toFixed(2)}
            </span>
          )}
        </div>
      </button>
    );
  });

  // Recent sessions (last 10 across all tables for this athlete)
  const recentSessions = React.useMemo(() => {
    const items = [];
    Object.entries(data.tables).forEach(([table, rows]) => {
      if (table === 'athletes_gold') return;
      const schema = SCHEMAS[table];
      if (!schema?.timeCol || !schema.keyMetrics.length) return;
      const tc = schema.timeCol;
      rows.filter((r) => Number(r.athlete_id) === athleteNumericId).forEach((r) => {
        if (readableDateValue(r[tc]) == null) return;
        items.push({ table, date: r[tc], row: r });
      });
    });
    return items.sort((a, b) => readableDateValue(b.date) - readableDateValue(a.date)).slice(0, 10);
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

  // Group by - latest training best as progress toward season best.
  const groupCol = primaryMetricTable === 'adr_encoder_gold' ? 'exercise'
                : primaryMetricTable === 'jump_results_gold' ? '_jump_type_name'
                : 'test_name';
  const grouped = React.useMemo(() => {
    const seasonRows = allTimeBenchmarkRows.filter((r) =>
      Number(r.athlete_id) === athleteNumericId && seasonKeyForRow(r) === currentSeason
    );
    const groupKeyForRow = isSprint && comparisonGroup === 'distance'
      ? sprintDistanceGroupKey
      : (row) => row[groupCol] || '-';
    return groupedSeasonProgress(seasonRows, groupKeyForRow, activeMetricSources.length > 1, lower);
  }, [allTimeBenchmarkRows, athleteNumericId, currentSeason, groupCol, isSprint, comparisonGroup, activeMetricSources.length, lower]);
  const consistencyHistory = React.useMemo(() => {
    const seasonRows = allTimeBenchmarkRows.filter((r) =>
      Number(r.athlete_id) === athleteNumericId && seasonKeyForRow(r) === currentSeason
    );
    return recentTrainingConsistency(seasonRows, lower, 11);
  }, [allTimeBenchmarkRows, athleteNumericId, currentSeason, lower]);
  const consistency = consistencyHistory.slice(-10);
  const consistencyProgress = consistency.map((point) => point.progress);
  const consistencyLatest = consistency.at(-1);
  const sprintConsistencySeries = showSprintTimesChart
    ? sprintTimesConsistency(
        allTimeBenchmarkRows.filter((r) =>
          Number(r.athlete_id) === athleteNumericId && seasonKeyForRow(r) === currentSeason
        ),
        11
      )
    : [];
  const improvementComparisons = [1, 2, 3, 5, 10]
    .map((periodsAgo) => ({
      periodsAgo,
      improvement: trainingImprovement(consistencyHistory, periodsAgo, lower),
    }))
    .filter((comparison) => comparison.improvement);

  return (
    <div className="coach-dashboard" style={{ height: '100%', display: 'flex', flexDirection: 'column', background: 'var(--bg)', color: 'var(--fg)', fontFamily: 'var(--font)', overflow: 'hidden' }}>
      {/* Header */}
      <header className="coach-header" style={{ padding: `${pad - 4}px ${pad}px`, borderBottom: '1px solid var(--border)', display: 'flex', alignItems: 'center', gap: 12, flexShrink: 0 }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <div style={{ width: 22, height: 22, borderRadius: 5, background: accent, position: 'relative' }}>
            <div style={{ position: 'absolute', inset: 4, background: 'var(--bg)', borderRadius: 2 }} />
            <div style={{ position: 'absolute', inset: 7, background: accent, borderRadius: 1 }} />
          </div>
          <div style={{ fontSize: 14, fontWeight: 600, letterSpacing: '-0.01em' }}>Athletics</div>
          <div style={{ fontSize: 12, color: 'var(--muted)', padding: '2px 8px', border: '1px solid var(--border)', borderRadius: 4 }}>v0.1 | gold</div>
        </div>
        <div style={{ flex: 1 }} />
        <label style={{ display: 'inline-flex', alignItems: 'center', gap: 6, color: 'var(--muted)', fontSize: 12, cursor: 'pointer' }}>
          <input type="checkbox" checked={showInactive} onChange={(e) => setShowInactive(e.target.checked)}
            style={{ accentColor: accent }} />
          show inactive
        </label>
        <div style={{ fontSize: 11, color: 'var(--muted)', fontFamily: 'var(--mono)' }}>
          {Object.values(data.tables).reduce((s, t) => s + t.length, 0).toLocaleString()} rows | {Object.keys(data.tables).length} tables
        </div>
      </header>

      <div className="coach-scroll" style={{ flex: 1, overflow: 'auto' }}>
        <div className="coach-inner" style={{ maxWidth: 1100, margin: '0 auto', padding: pad }}>
          {/* Athlete picker row */}
          <div style={{ display: 'flex', alignItems: 'flex-start', gap: 16, marginBottom: gap * 1.5 }}>
            <AthleteAvatar ath={ath} accent={accent} />
            <div style={{ flex: 1, minWidth: 0 }}>
              <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 4 }}>Athlete</div>
              <AthletePicker
                athleteId={athleteId}
                athletes={athleteOptions}
                query={athleteQuery}
                onQueryChange={setAthleteQuery}
                onChange={setAthleteId}
                accent={accent}
              />
              <div style={{ fontSize: 13, color: 'var(--muted)', marginTop: 2, display: 'flex', gap: 14, flexWrap: 'wrap' }}>
                <span><span style={{ fontFamily: 'var(--mono)' }}>{`ATH-${String(ath.id).padStart(3, '0')}`}</span></span>
                <span>|</span>
                <span>{ath.profile} | {ath.gender} | b. {ath.year}</span>
                {ath.is_active === false && (
                  <>
                    <span>|</span>
                    <span style={{ color: 'var(--bad)' }}>inactive</span>
                  </>
                )}
                <span>|</span>
                <span style={{ fontFamily: 'var(--mono)' }}>{totalAcrossAll} records in {labelFor(metric).split(' (')[0]}</span>
              </div>
            </div>
          </div>

          {/* Sparkline strip */}
          <div className="headline-grid" style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(150px, 1fr))', gap, marginBottom: gap * 1.5 }}>
            {renderSparkTiles(upperSparkTiles)}
            {renderSparkTiles(adrSparkTiles)}
          </div>
          {/* Main trend card */}
          <section style={{ border: '1px solid var(--border)', borderRadius: 10, marginBottom: gap }}>
            <div className="trend-toolbar" style={{ display: 'flex', alignItems: 'center', padding: `${pad - 6}px ${pad}px`, borderBottom: '1px solid var(--border)', gap: 12 }}>
              <div style={{ flex: 1 }}>
                <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em' }}>Trend</div>
                <div style={{ fontSize: 16, fontWeight: 600, marginTop: 2 }}>
                  {showSprintTimesChart ? 'Sprint Times' : showVelocityFatigueChart ? 'Encoder Velocity + Fatigue' : labelFor(metric)}
                </div>
              </div>
              <select value={testType} onChange={(e) => setTestType(e.target.value)}
                style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                  backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                {testTypeOptions.map((value) => (
                  <option key={value} value={value}>{value === 'all' ? allTestTypeLabel : value}</option>
                ))}
              </select>
              {isSprint && (
                <>
                  <select value={sprintScope} onChange={(e) => setSprintScope(e.target.value)}
                    style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                      backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                    <option value="all">All intervals</option>
                    <option value="full">Full tests</option>
                    <option value="segments">Segments</option>
                  </select>
                  <select value={distanceFilter} onChange={(e) => setDistanceFilter(e.target.value)}
                    style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                      backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                    {distanceOptions.map((value) => (
                      <option key={value} value={value}>{value === 'all' ? 'All distances' : `${value} m`}</option>
                    ))}
                  </select>
                  <select value={segmentType} onChange={(e) => setSegmentType(e.target.value)}
                    style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                      backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                    <option value="all">All segment types</option>
                    <option value="Standing">Standing</option>
                    <option value="Flying">Flying</option>
                  </select>
                </>
              )}
              {canFilterByLoad && (
                <select value={loadFilter} onChange={(e) => setLoadFilter(e.target.value)}
                  style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                    backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                  {loadOptions.map((value) => (
                    <option key={value} value={value}>{value === 'all' ? 'All loads' : `${fmt.num(value, 1)} kg`}</option>
                  ))}
                </select>
              )}
              {!showSprintTimesChart && (
                <select value={metric} onChange={(e) => setMetric(e.target.value)}
                  style={{ appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)', fontSize: 12, padding: '5px 24px 5px 10px', borderRadius: 6, fontFamily: 'inherit', cursor: 'pointer',
                    backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")", backgroundRepeat: 'no-repeat', backgroundPosition: 'right 8px center' }}>
                  {metricOptions.map((m) =>
                    <option key={m} value={m}>{labelFor(m)}</option>
                  )}
                </select>
              )}
              {metricSourceOptions.length > 1 && (
                <div style={{ display: 'flex', gap: 6, alignItems: 'center' }}>
                  {metricSourceOptions.map((option) => {
                    const selected = activeMetricSources.includes(option.table);
                    return (
                      <button key={option.table} onClick={() => {
                        setMetricSources((current) => {
                          const active = current.filter((table) =>
                            metricSourceOptions.some((item) => item.table === table)
                          );
                          if (active.includes(option.table)) {
                            return active.length > 1
                              ? active.filter((table) => table !== option.table)
                              : active;
                          }
                          return [...active, option.table];
                        });
                      }}
                        style={{
                          border: '1px solid',
                          borderColor: selected ? accent : 'var(--border)',
                          borderRadius: 8,
                          background: selected ? 'var(--bg-soft)' : 'transparent',
                          color: selected ? 'var(--fg)' : 'var(--muted)',
                          cursor: 'pointer',
                          fontFamily: 'inherit',
                          fontSize: 11,
                          fontWeight: 600,
                          padding: '6px 10px',
                        }}>
                        {option.label}
                      </button>
                    );
                  })}
                </div>
              )}
              <div style={{ display: 'flex', border: '1px solid var(--border)', borderRadius: 6, overflow: 'hidden' }}>
                {[
                  ['calendar', 'Calendar'],
                  ['sequence', 'Sequence'],
                ].map(([value, label]) => (
                  <button key={value} onClick={() => setXScaleMode(value)}
                    style={{ border: 'none', background: xScaleMode === value ? 'var(--bg-soft)' : 'transparent',
                      color: xScaleMode === value ? 'var(--fg)' : 'var(--muted)',
                      fontSize: 11, padding: '5px 10px', cursor: 'pointer', fontFamily: 'inherit',
                      borderRight: value !== 'sequence' ? '1px solid var(--border)' : 'none' }}>
                    {label}
                  </button>
                ))}
              </div>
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
            <div className="trend-layout" style={{ display: 'grid', gridTemplateColumns: '210px 1fr', gap: 0 }}>
              {/* Stats column */}
              <div className="trend-stats" style={{ padding: pad, borderRight: '1px solid var(--border)', display: 'flex', flexDirection: 'column', gap: 14 }}>
                <Stat label="Latest" value={latest != null ? fmt.num(latest, 2) : '-'} delta={delta} lowerBetter={lower} />
                <Stat label="Best" value={best != null ? fmt.num(best, 2) : '-'} hint={lower ? 'lowest' : 'highest'} />
                <Stat label="Mean" value={mean != null ? fmt.num(mean, 2) : '-'} hint={`std ${std != null ? fmt.num(std, 2) : '-'}`} />
                <Stat label="Records" value={fmt.int(values.length)} hint={range === 'all' ? 'all time' : `last ${range}`} />
              </div>
              {/* Chart */}
              <div ref={chartPaneRef} style={{ padding: pad, minHeight: 300, minWidth: 0 }}>
                {showSprintTimesChart ? (
                  <SprintTimesTrendChart
                    rows={athRows}
                    width={chartWidth}
                    height={280}
                    xMode={xScaleMode}
                    benchmarks={benchmarkTooltips}
                  />
                ) : showVelocityFatigueChart ? (
                  <MultiMetricTrendChart
                    rows={athRows}
                    width={chartWidth}
                    height={280}
                    xMode={xScaleMode}
                    benchmarks={benchmarkTooltips}
                    comparisonMetric={metric}
                  />
                ) : showPowerLoadChart ? (
                  <PowerLoadTrendChart
                    rows={athRows}
                    width={chartWidth}
                    height={280}
                    xMode={xScaleMode}
                    benchmarks={benchmarkTooltips}
                  />
                ) : (
                  <TrendChart
                    series={series}
                    width={chartWidth}
                    height={280}
                    accent={accent}
                    lowerBetter={lower}
                    xMode={xScaleMode}
                    benchmarks={benchmarkTooltips}
                  />
                )}
              </div>
            </div>
          </section>

          {/* Two-column row: recent consistency + by group */}
          <div className="training-comparison-grid" style={{ display: 'grid', gridTemplateColumns: '1fr 1fr', gap, marginBottom: gap }}>
            <section style={{ border: '1px solid var(--border)', borderRadius: 10, padding: pad }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', gap: 12, marginBottom: 8 }}>
                <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em' }}>Recent training consistency</div>
                <div style={{ fontSize: 9, color: 'var(--muted)', fontFamily: 'var(--mono)', textTransform: 'uppercase' }}>Raw value / SB</div>
              </div>
              {showSprintTimesChart ? (
                <SprintTimesConsistency series={sprintConsistencySeries} accent={accent} />
              ) : (
                <>
                  <ResponsiveTrainingConsistencyChart points={consistency} height={128} accent={accent} />
                  <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)', marginTop: 7 }}>
                    <span>Latest {consistencyLatest ? `${fmt.num(consistencyLatest.value, 2)} / ${fmt.num(consistencyLatest.seasonBest, 2)} (${fmt.num(consistencyLatest.progress, 1)}%)` : '-'}</span>
                    <span>Average {consistencyProgress.length ? `${fmt.num(stats.mean(consistencyProgress), 1)}%` : '-'}</span>
                    <span>Variation {consistencyProgress.length > 1 ? `${fmt.num(stats.std(consistencyProgress), 1)}%` : '-'}</span>
                  </div>
                  <ImprovementComparisons comparisons={improvementComparisons} />
                  <div style={{ display: 'flex', gap: 12, fontSize: 9, color: 'var(--muted)', fontFamily: 'var(--mono)', marginTop: 7 }}>
                    <span style={{ color: 'var(--good)' }}>95-100% SB</span>
                    <span style={{ color: '#f59e0b' }}>90-95% SB</span>
                    <span style={{ color: 'var(--bad)' }}>&lt;90% SB</span>
                  </div>
                </>
              )}
            </section>
            <section style={{ border: '1px solid var(--border)', borderRadius: 10, padding: pad }}>
              <div style={{ display: 'flex', justifyContent: 'space-between', alignItems: 'center', gap: 8, marginBottom: 10 }}>
                <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em' }}>
                  By {isSprint && comparisonGroup === 'distance' ? 'distance' : groupCol.replace('_', ' ')} | last training best / SB
                </div>
                {isSprint && (
                  <div style={{ display: 'flex', border: '1px solid var(--border)', borderRadius: 5, overflow: 'hidden', flexShrink: 0 }}>
                    <button type="button" onClick={() => setComparisonGroup('test')}
                      style={{ border: 0, borderRight: '1px solid var(--border)', background: comparisonGroup === 'test' ? accent : 'var(--bg)', color: comparisonGroup === 'test' ? '#fff' : 'var(--muted)', padding: '3px 7px', fontSize: 9, cursor: 'pointer' }}>Test name</button>
                    <button type="button" onClick={() => setComparisonGroup('distance')}
                      style={{ border: 0, background: comparisonGroup === 'distance' ? accent : 'var(--bg)', color: comparisonGroup === 'distance' ? '#fff' : 'var(--muted)', padding: '3px 7px', fontSize: 9, cursor: 'pointer' }}>Distance</button>
                  </div>
                )}
              </div>
              <div className="test-comparison-columns" style={{ display: 'grid', gridTemplateColumns: '110px 1fr 108px 58px', gap: 8, marginBottom: 5, color: 'var(--muted)', fontFamily: 'var(--mono)', fontSize: 9, textTransform: 'uppercase' }}>
                <span />
                <span />
                <span style={{ textAlign: 'right' }}>Last training best / SB</span>
                <span style={{ textAlign: 'right' }}>Progress</span>
              </div>
              {grouped.length === 0 ? (
                <div style={{ fontSize: 12, color: 'var(--muted)' }}>No groups in selection.</div>
              ) : (
                <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                  {grouped.map((g) => (
                    <div key={g.key} className="test-comparison-columns"
                      title={`Last training best ${fmt.date(g.latestDay)}: ${fmt.num(g.latestBest, 2)} | SB: ${fmt.num(g.seasonBest, 2)}`}
                      style={{ display: 'grid', gridTemplateColumns: '110px 1fr 108px 58px', alignItems: 'center', gap: 8, fontSize: 12 }}>
                      <span style={{ color: 'var(--fg)', overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{g.key}</span>
                      <div style={{ height: 14, background: 'var(--bg-soft)', borderRadius: 3, position: 'relative', overflow: 'hidden' }}>
                        <div style={{ width: `${Math.min(100, g.progress)}%`, height: '100%', background: accent, opacity: 0.7, borderRadius: 3 }} />
                      </div>
                      <span style={{ fontFamily: 'var(--mono)', textAlign: 'right', whiteSpace: 'nowrap' }}>
                        {fmt.num(g.latestBest, 2)} / {fmt.num(g.seasonBest, 2)}
                      </span>
                      <span style={{ fontFamily: 'var(--mono)', textAlign: 'right' }}>{fmt.num(g.progress, 1)}%</span>
                    </div>
                  ))}
                </div>
              )}
            </section>
          </div>

          {/* Recent sessions table */}
          <section className="recent-sessions" style={{ border: '1px solid var(--border)', borderRadius: 10, marginBottom: gap }}>
            <div style={{ padding: `${pad - 6}px ${pad}px`, borderBottom: '1px solid var(--border)' }}>
              <div style={{ fontSize: 11, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em' }}>Recent sessions</div>
              <div style={{ fontSize: 13, color: 'var(--muted)', marginTop: 2 }}>Last 10 records across all tables</div>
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
                  const detail = s.row.exercise || s.row._jump_type_name || s.row.test_name || s.row.session_name || '';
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
              <div style={{ fontSize: 13, color: 'var(--good)' }}>OK No null values in key metrics for this athlete.</div>
            ) : (
              <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
                {dq.map((d, i) => (
                  <div key={i} className="data-quality-row" style={{ display: 'grid', gridTemplateColumns: '160px 180px 1fr 60px', gap: 12, fontSize: 12, alignItems: 'center', fontFamily: 'var(--mono)' }}>
                    <span className="data-quality-source" style={{ color: 'var(--muted)' }}>{d.table.replace('_gold', '')}</span>
                    <span className="data-quality-metric">{labelFor(d.metric).split(' (')[0]}</span>
                    <div className="data-quality-bar" style={{ height: 6, background: 'var(--bg-soft)', borderRadius: 3, overflow: 'hidden' }}>
                      <div style={{ width: `${Math.min(100, d.nullPct)}%`, height: '100%', background: 'var(--bad)', opacity: 0.7 }} />
                    </div>
                    <span className="data-quality-value" style={{ textAlign: 'right', color: 'var(--bad)' }}>{fmt.pct(d.nullPct)}</span>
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

function AthletePicker({ athleteId, athletes, query, onQueryChange, onChange, accent }) {
  const [isOpen, setIsOpen] = React.useState(false);
  const [activeIndex, setActiveIndex] = React.useState(0);
  const selected = athletes.find((a) => athleteValue(a) === athleteId);
  const selectedLabel = selected ? athleteLabel(selected) : '';

  React.useEffect(() => {
    if (!isOpen) onQueryChange(selectedLabel);
  }, [isOpen, selectedLabel]);

  const filtered = React.useMemo(() => {
    const needle = normalizeSearchText(query);
    const rows = needle
      ? athletes.filter((a) => {
          const value = normalizeSearchText(`${athleteLabel(a)} ${a.full_name || ''} ${athleteValue(a)} ${a.profile || ''}`);
          return value.includes(needle);
        })
      : athletes;
    return rows;
  }, [athletes, query]);

  React.useEffect(() => {
    setActiveIndex(0);
  }, [query, athletes.length]);

  const selectAthlete = (athlete) => {
    onChange(athleteValue(athlete));
    onQueryChange(athleteLabel(athlete));
    setIsOpen(false);
  };

  return (
    <div style={{ position: 'relative', maxWidth: 520 }}>
      <input
        name="athlete-search"
        value={isOpen ? query : selectedLabel || query}
        onChange={(e) => {
          onQueryChange(e.target.value);
          setIsOpen(true);
        }}
        onFocus={() => {
          onQueryChange(selectedLabel);
          setIsOpen(true);
        }}
        onBlur={() => window.setTimeout(() => setIsOpen(false), 120)}
        onKeyDown={(e) => {
          if (e.key === 'ArrowDown') {
            e.preventDefault();
            setIsOpen(true);
            setActiveIndex((i) => Math.min(i + 1, filtered.length - 1));
          }
          if (e.key === 'ArrowUp') {
            e.preventDefault();
            setActiveIndex((i) => Math.max(i - 1, 0));
          }
          if (e.key === 'Enter' && isOpen && filtered[activeIndex]) {
            e.preventDefault();
            selectAthlete(filtered[activeIndex]);
          }
          if (e.key === 'Escape') {
            setIsOpen(false);
          }
        }}
        placeholder="Search athlete by name"
        aria-label="Search athlete by name"
        autoComplete="off"
        autoCorrect="off"
        autoCapitalize="off"
        spellCheck={false}
        style={{
          width: '100%',
          border: 'none',
          borderBottom: '1px solid var(--border)',
          background: 'var(--bg)',
          color: 'var(--fg)',
          fontSize: 28,
          fontWeight: 600,
          letterSpacing: '-0.02em',
          padding: '0 28px 4px 0',
          fontFamily: 'inherit',
          outline: 'none',
        }}
      />
      <span style={{
        position: 'absolute',
        right: 4,
        top: 12,
        color: 'var(--muted)',
        fontSize: 14,
        pointerEvents: 'none',
      }}>
        search
      </span>
      {isOpen && (
        <div style={{
          position: 'absolute',
          zIndex: 10,
          top: 'calc(100% + 8px)',
          left: 0,
          right: 0,
          maxHeight: 320,
          overflow: 'auto',
          border: '1px solid var(--border)',
          borderRadius: 10,
          background: 'var(--bg)',
          color: 'var(--fg)',
          boxShadow: '0 18px 40px rgba(0,0,0,.28)',
        }}>
          {filtered.length === 0 ? (
            <div style={{ padding: '12px 14px', color: 'var(--muted)', fontSize: 13 }}>
              No athletes match "{query}".
            </div>
          ) : filtered.map((a, index) => {
            const value = athleteValue(a);
            const isSelected = value === athleteId;
            const isActive = index === activeIndex;
            return (
              <button
                key={a.id}
                type="button"
                onMouseDown={(e) => e.preventDefault()}
                onMouseEnter={() => setActiveIndex(index)}
                onClick={() => selectAthlete(a)}
                style={{
                  width: '100%',
                  display: 'grid',
                  gridTemplateColumns: '1fr auto',
                  gap: 10,
                  alignItems: 'center',
                  border: 'none',
                  borderBottom: index === filtered.length - 1 ? 'none' : '1px solid var(--border)',
                  background: isSelected || isActive ? 'var(--bg-soft)' : 'var(--bg)',
                  color: 'var(--fg)',
                  padding: '10px 12px',
                  textAlign: 'left',
                  cursor: 'pointer',
                  fontFamily: 'inherit',
                }}
              >
                <span style={{ minWidth: 0 }}>
                  <span style={{ display: 'block', fontSize: 14, fontWeight: 600, overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>
                    {athleteLabel(a)}{a.is_active === false ? ' (inactive)' : ''}
                  </span>
                  <span style={{ display: 'block', color: 'var(--muted)', fontSize: 11, marginTop: 2 }}>
                    {a.profile || 'athlete'} | {a.gender || 'unknown'}
                  </span>
                </span>
                <span style={{
                  color: isSelected ? accent : 'var(--muted)',
                  fontFamily: 'var(--mono)',
                  fontSize: 11,
                }}>
                  {value}
                </span>
              </button>
            );
          })}
        </div>
      )}
    </div>
  );
}

function athleteValue(athlete) {
  return `ATH-${String(athlete.id).padStart(3, '0')}`;
}

function athleteLabel(athlete) {
  return athlete.name_viz || athlete.full_name || athleteValue(athlete);
}

function canonicalMetric(metric) {
  return Object.entries(METRIC_ALIASES).find(([, aliases]) => aliases.includes(metric))?.[0] || metric;
}

function metricGroupFor(metric) {
  const canonical = canonicalMetric(metric);
  return Object.entries(METRIC_GROUPS).find(([, metrics]) => metrics.includes(canonical))?.[0] || 'sprint';
}

function athleteHasMetricInSource(data, athleteNumericId, metric, table) {
  const metricColumn = metricColumnFor(metric, table);
  return (data.tables[table] || []).some((row) =>
    Number(row.athlete_id) === athleteNumericId
    && row[metricColumn] != null
    && !Number.isNaN(Number(row[metricColumn]))
  );
}

function athleteHasMetric(data, athleteNumericId, candidate) {
  return metricSourcesFor(candidate).some((option) => {
    const metricColumn = metricColumnFor(candidate, option.table);
    return (data.tables[option.table] || []).some((row) =>
      Number(row.athlete_id) === athleteNumericId
      && row[metricColumn] != null
      && !Number.isNaN(Number(row[metricColumn]))
    );
  });
}

function metricSourcesFor(metric) {
  return Object.entries(SCHEMAS)
    .filter(([, schema]) => schema.cols.some(([column]) => column === metric))
    .map(([table]) => ({ table, label: sourceLabel(table) }));
}

function metricColumnFor(metric, table) {
  return metric;
}

function sourceLabel(table) {
  return ({
    sprint_segments_gold: 'Sprint segments',
    adr_encoder_gold: 'ADR encoder',
    jump_results_gold: 'Jump results',
  })[table] || table.replace('_gold', '').replaceAll('_', ' ');
}

function comparableMetricRows(rows, { testType, testTypeCol, isSprint, distanceFilter, sprintScope, segmentType, canFilterByLoad, loadFilter, range }) {
  let out = rows
    .map((r) => ({ ...r, _metric_time: metricTime(r) }))
    .filter((r) => r._metric_value != null && readableDateValue(r._metric_time) != null);
  if (testType !== 'all') {
    out = out.filter((r) => String(r[testTypeCol] || '') === testType);
  }
  if (isSprint && distanceFilter !== 'all') {
    out = out.filter((r) => String(r.segment_distance) === distanceFilter);
  }
  if (isSprint && sprintScope !== 'all') {
    out = out.filter((r) => sprintScope === 'full' ? r.is_full_trial : !r.is_full_trial);
  }
  if (isSprint && segmentType !== 'all') {
    out = out.filter((r) => r.segment_type === segmentType);
  }
  if (canFilterByLoad && loadFilter !== 'all') {
    out = out.filter((r) => Number(r.load) === Number(loadFilter));
  }
  if (range !== 'all') {
    const days = range === '30d' ? 30 : 90;
    const dates = out.map((r) => readableDateValue(r._metric_time)).sort((a, b) => b - a);
    if (dates.length) {
      const cutoff = dates[0] - days * 86400000;
      out = out.filter((r) => readableDateValue(r._metric_time) >= cutoff);
    }
  }
  return out;
}

function bestMetricRow(rows, lowerBetter) {
  return rows.reduce((best, row) => {
    if (row._metric_value == null || Number.isNaN(Number(row._metric_value))) return best;
    if (!best) return row;
    return lowerBetter
      ? Number(row._metric_value) < Number(best._metric_value) ? row : best
      : Number(row._metric_value) > Number(best._metric_value) ? row : best;
  }, null);
}

function metricTime(row) {
  return row._metric_time != null ? row._metric_time : row[row._metric_time_col];
}

function athleteForRow(data, row) {
  const id = Number(row.athlete_id);
  return data.byAth[`ATH-${String(id).padStart(3, '0')}`] || data.byAth[String(id)];
}

function normalizedGender(value) {
  return String(value || '').trim().toLowerCase();
}

function seasonKeyForRows(rows) {
  const latest = rows
    .filter((r) => readableDateValue(metricTime(r)) != null)
    .sort((a, b) => readableDateValue(metricTime(b)) - readableDateValue(metricTime(a)))[0];
  return seasonKeyForRow(latest);
}

function seasonKeyForRow(row) {
  if (!row) return null;
  if (row.season != null && String(row.season).trim() !== '') return String(row.season);
  const d = parseDateValue(metricTime(row));
  return d ? String(d.getFullYear()) : null;
}

function dayKeyForValue(value) {
  const d = parseDateValue(value);
  if (!d) return null;
  const y = d.getFullYear();
  const m = String(d.getMonth() + 1).padStart(2, '0');
  const day = String(d.getDate()).padStart(2, '0');
  return `${y}-${m}-${day}`;
}

function latestDayKeyForRows(rows) {
  return rows.reduce((latest, row) => {
    const dayKey = dayKeyForValue(metricTime(row));
    return dayKey && (!latest || dayKey > latest) ? dayKey : latest;
  }, null);
}

function seasonProgress(latestBest, seasonBest, lowerBetter) {
  const latest = Number(latestBest);
  const best = Number(seasonBest);
  if (!Number.isFinite(latest) || !Number.isFinite(best) || latest <= 0 || best <= 0) return 0;
  const ratio = lowerBetter ? best / latest : latest / best;
  return Math.max(0, ratio * 100);
}

function recentTrainingConsistency(rows, lowerBetter, limit = 10) {
  const seasonBest = bestMetricRow(rows, lowerBetter);
  if (!seasonBest) return [];
  const days = {};
  rows.forEach((row) => {
    const day = dayKeyForValue(metricTime(row));
    if (day) (days[day] ||= []).push(row);
  });
  return Object.entries(days)
    .sort(([a], [b]) => a.localeCompare(b))
    .slice(-limit)
    .map(([day, dayRows]) => {
      const dailyBest = bestMetricRow(dayRows, lowerBetter);
      return {
        day,
        value: dailyBest?._metric_value ?? null,
        seasonBest: seasonBest?._metric_value ?? null,
        progress: seasonProgress(dailyBest?._metric_value, seasonBest?._metric_value, lowerBetter),
      };
    });
}

function sprintTimesConsistency(rows, limit = 11) {
  const seasonBestTrial = bestMetricRow(rows, true);
  if (!seasonBestTrial) return [];
  const definitions = [
    { key: 'finish_time', label: 'Finish', color: '#8b5cf6' },
    { key: 'split_time', label: 'Split 1', color: '#d946ef' },
    { key: 'second_split_time', label: 'Split 2', color: '#f59e0b' },
  ];
  const days = {};
  rows.forEach((row) => {
    const day = dayKeyForValue(metricTime(row));
    if (day) (days[day] ||= []).push(row);
  });
  const dailyBestTrials = Object.entries(days)
    .sort(([a], [b]) => a.localeCompare(b))
    .slice(-limit)
    .map(([day, dayRows]) => {
      const dailyBestTrial = bestMetricRow(dayRows, true);
      return { day, trial: dailyBestTrial };
    });
  return definitions.map((definition) => ({
    ...definition,
    history: dailyBestTrials
      .map(({ day, trial: dailyBestTrial }) => ({
        day,
        value: dailyBestTrial?.[definition.key] ?? null,
        seasonBest: seasonBestTrial?.[definition.key] ?? null,
        progress: seasonProgress(dailyBestTrial?.[definition.key], seasonBestTrial?.[definition.key], true),
      }))
      .filter((point) => Number.isFinite(Number(point.value)) && Number.isFinite(Number(point.seasonBest))),
  }));
}

function trainingImprovement(points, periodsAgo, lowerBetter) {
  const latestPoint = points.at(-1);
  const previousPoint = points.at(-1 - periodsAgo);
  const latest = Number(latestPoint?.value);
  const previous = Number(previousPoint?.value);
  if (!Number.isFinite(latest) || !Number.isFinite(previous) || previous === 0) return null;
  const ratio = lowerBetter ? (previous - latest) / previous : (latest - previous) / previous;
  return {
    percent: ratio * 100,
    latest,
    previous,
    latestDay: latestPoint.day,
    previousDay: previousPoint.day,
  };
}

function formatImprovement(improvement) {
  if (!improvement) return '-';
  const sign = improvement.percent > 0 ? '+' : '';
  return `${sign}${fmt.num(improvement.percent, 1)}%`;
}

function improvementColor(improvement) {
  if (!improvement || Math.abs(improvement.percent) < 0.05) return 'var(--muted)';
  return improvement.percent > 0 ? 'var(--good)' : 'var(--bad)';
}

function improvementDetail(improvement) {
  if (!improvement) return 'Not enough training history';
  return `${improvement.previousDay}: ${fmt.num(improvement.previous, 2)} -> ${improvement.latestDay}: ${fmt.num(improvement.latest, 2)}`;
}

function ImprovementComparisons({ comparisons }) {
  return (
    <div style={{ display: 'grid', gridTemplateColumns: 'repeat(auto-fit, minmax(90px, 1fr))', gap: 6, fontSize: 10, fontFamily: 'var(--mono)', marginTop: 7 }}>
      {comparisons.map((comparison) => (
        <span
          key={comparison.periodsAgo}
          title={improvementDetail(comparison.improvement)}
          style={{
            color: improvementColor(comparison.improvement),
            border: '1px solid var(--border)',
            borderRadius: 4,
            padding: '3px 5px',
            textAlign: 'center',
            whiteSpace: 'nowrap',
          }}
        >
          {comparison.periodsAgo === 1 ? 'Vs previous' : `Vs ${comparison.periodsAgo} Tr. ago`} {formatImprovement(comparison.improvement)}
        </span>
      ))}
    </div>
  );
}

function SprintTimesConsistency({ series, accent }) {
  return (
    <div style={{ display: 'flex', flexDirection: 'column', gap: 10 }}>
      {series.map((item) => {
        const points = item.history.slice(-10);
        const latest = points.at(-1);
        const comparisons = [1, 2, 3, 5, 10]
          .map((periodsAgo) => ({
            periodsAgo,
            improvement: trainingImprovement(item.history, periodsAgo, true),
          }))
          .filter((comparison) => comparison.improvement);
        return (
          <div key={item.key} style={{ borderTop: '1px solid var(--border)', paddingTop: 7 }}>
            <div style={{ display: 'flex', justifyContent: 'space-between', gap: 8, alignItems: 'baseline', fontFamily: 'var(--mono)', fontSize: 10 }}>
              <span style={{ color: item.color, fontWeight: 600 }}>{item.label}</span>
              <span style={{ color: 'var(--muted)' }}>
                Latest {latest ? `${fmt.num(latest.value, 2)} / ${fmt.num(latest.seasonBest, 2)} (${fmt.num(latest.progress, 1)}%)` : '-'}
              </span>
            </div>
            <ResponsiveTrainingConsistencyChart points={points} height={82} accent={item.color || accent} />
            <ImprovementComparisons comparisons={comparisons} />
          </div>
        );
      })}
    </div>
  );
}

function ResponsiveTrainingConsistencyChart({ points, height = 128, accent = '#10b981' }) {
  const containerRef = React.useRef(null);
  const [width, setWidth] = React.useState(0);
  React.useEffect(() => {
    const el = containerRef.current;
    if (!el) return undefined;
    const update = () => setWidth(Math.floor(el.clientWidth));
    update();
    const observer = new ResizeObserver(update);
    observer.observe(el);
    return () => observer.disconnect();
  }, []);
  return (
    <div ref={containerRef} style={{ width: '100%', minWidth: 0 }}>
      {width > 0 && <TrainingConsistencyChart points={points} width={width} height={height} accent={accent} />}
    </div>
  );
}

function TrainingConsistencyChart({ points, width = 400, height = 128, accent = '#10b981' }) {
  if (!points.length) {
    return <div style={{ height, display: 'grid', placeItems: 'center', color: 'var(--muted)', fontSize: 12 }}>No training sessions in this season.</div>;
  }
  const top = 20;
  const bottom = height - 22;
  const plotHeight = bottom - top;
  const xStep = width / points.length;
  const x = (index) => xStep * index + xStep / 2;
  const minProgress = Math.min(...points.map((point) => point.progress));
  const scaleMin = Math.min(80, Math.floor(minProgress / 5) * 5);
  const scaleRange = 100 - scaleMin || 1;
  const y = (progress) => bottom - ((Math.min(100, Math.max(scaleMin, progress)) - scaleMin) / scaleRange) * plotHeight;
  const color = (progress) => progress >= 95 ? accent : progress >= 90 ? '#f59e0b' : 'var(--bad)';
  const path = points.map((point, index) => `${index === 0 ? 'M' : 'L'} ${x(index)} ${y(point.progress)}`).join(' ');
  return (
    <svg width={width} height={height} style={{ display: 'block', overflow: 'visible' }}>
      <rect x="0" y={y(100)} width={width} height={y(95) - y(100)} fill="var(--good)" opacity="0.08" />
      <rect x="0" y={y(95)} width={width} height={y(90) - y(95)} fill="#f59e0b" opacity="0.08" />
      <rect x="0" y={y(90)} width={width} height={bottom - y(90)} fill="var(--bad)" opacity="0.06" />
      {[90, 95, 100].map((tick) => (
        <line key={tick} x1="0" x2={width} y1={y(tick)} y2={y(tick)} stroke="var(--border)" strokeDasharray="3 3" />
      ))}
      <path d={path} fill="none" stroke={accent} strokeWidth="1.5" opacity="0.55" />
      {points.map((point, index) => (
        <g key={point.day}>
          <title>{`${point.day}: ${fmt.num(point.value, 2)} / ${fmt.num(point.seasonBest, 2)} SB (${fmt.num(point.progress, 1)}%)`}</title>
          <text x={x(index)} y="11" textAnchor="middle" fontSize="9" fill="currentColor" fontFamily="ui-monospace, monospace">{fmt.num(point.value, 2)}</text>
          <circle cx={x(index)} cy={y(point.progress)} r="4" fill={color(point.progress)} />
          <text x={x(index)} y={height - 5} textAnchor="middle" fontSize="8" fill="var(--muted)" fontFamily="ui-monospace, monospace">{point.day.slice(5)}</text>
        </g>
      ))}
    </svg>
  );
}

function sprintDistanceGroupKey(row) {
  if (row?.start_distance == null || row?.end_distance == null) return null;
  const start = Number(row?.start_distance);
  const end = Number(row?.end_distance);
  if (!Number.isFinite(start) || !Number.isFinite(end)) return null;
  const formatDistance = (value) => Number(value.toFixed(2)).toString();
  return `${formatDistance(start)} → ${formatDistance(end)} m`;
}

function groupedSeasonProgress(rows, groupKeyForRow, includeSource, lowerBetter) {
  const buckets = {};
  rows.forEach((row) => {
    const group = groupKeyForRow(row);
    if (!group) return;
    const key = includeSource ? `${row._metric_source} | ${group}` : group;
    (buckets[key] ||= []).push(row);
  });
  return Object.entries(buckets).map(([key, rows]) => {
    const latestDay = latestDayKeyForRows(rows);
    const latestTrainingBest = bestMetricRow(
      rows.filter((row) => dayKeyForValue(metricTime(row)) === latestDay),
      lowerBetter
    );
    const seasonBest = bestMetricRow(rows, lowerBetter);
    return {
      key,
      latestDay,
      latestBest: latestTrainingBest?._metric_value ?? null,
      seasonBest: seasonBest?._metric_value ?? null,
      progress: seasonProgress(latestTrainingBest?._metric_value, seasonBest?._metric_value, lowerBetter),
      n: rows.length,
    };
  }).sort((a, b) => b.n - a.n);
}

function sameDayBestForPoint(rows, point, lowerBetter) {
  const dayKey = dayKeyForValue(point?.date ?? metricTime(point));
  if (!dayKey) return null;
  const sameDay = rows.filter((r) => dayKeyForValue(r._metric_time) === dayKey);
  const best = bestMetricRow(sameDay, lowerBetter);
  return best?._metric_value ?? null;
}

function trainingBestDetailForPoint(rows, point, data, lowerBetter) {
  const dayKey = dayKeyForValue(point?.date ?? metricTime(point));
  if (!dayKey) return 'same day';
  const sameDay = rows.filter((r) => dayKeyForValue(r._metric_time) === dayKey);
  const best = bestMetricRow(sameDay, lowerBetter);
  if (!best) return 'same day';
  const owner = athleteForRow(data, best);
  const athleteName = owner ? athleteLabel(owner) : 'same day';
  return [athleteName, fmt.date(metricTime(best)), best._metric_source].filter(Boolean).join(' | ');
}

function benchmarkDetail(row, data, fallback) {
  if (!row) return fallback;
  const rowAth = athleteForRow(data, row);
  const owner = rowAth ? athleteLabel(rowAth) : fallback;
  return [owner, fmt.date(metricTime(row)), row._metric_source].filter(Boolean).join(' | ');
}

function comparisonGap(latest, benchmark, lowerBetter) {
  if (latest == null || benchmark == null) return null;
  const gap = Number(latest) - Number(benchmark);
  if (!Number.isFinite(gap)) return null;
  const good = lowerBetter ? gap <= 0 : gap >= 0;
  const absGap = Math.abs(gap);
  const signed = `${gap >= 0 ? '+' : '-'}${fmt.num(absGap, 2)}`;
  return { text: signed, good };
}

Object.assign(window, { CoachDashboard });
