// explorer.jsx — Variation B: Data Explorer
// Table-first, notebook-y. Pick table → filter/sort/group-by, with a small
// chart strip that updates with the filtered set. For poking at the data.

function DataExplorer({ accent = '#10b981', density = 'regular' }) {
  const data = useData();
  const [table, setTable] = React.useState('sprint_trials_gold');
  const [filters, setFilters] = React.useState({}); // { col: { type:'in'|'range', value } }
  const [sort, setSort] = React.useState(null); // { col, dir }
  const [groupBy, setGroupBy] = React.useState('');
  const [aggMetric, setAggMetric] = React.useState('');

  const pad = density === 'compact' ? 12 : density === 'comfy' ? 22 : 16;
  const rowH = density === 'compact' ? 26 : density === 'comfy' ? 36 : 30;

  const schema = SCHEMAS[table];
  const allRows = data.tables[table] || [];
  const cols = schema.cols;

  // Reset filters/sort/group when table changes
  React.useEffect(() => {
    setFilters({});
    setSort(null);
    setGroupBy('');
    setAggMetric(schema.keyMetrics[0] || '');
  }, [table]);

  // Apply filters
  const filtered = React.useMemo(() => {
    return allRows.filter((r) => {
      for (const [col, f] of Object.entries(filters)) {
        if (!f) continue;
        const v = r[col];
        if (f.type === 'in' && f.value && f.value.size > 0 && !f.value.has(v)) return false;
        if (f.type === 'range') {
          if (v == null) return false;
          if (f.value.min != null && v < f.value.min) return false;
          if (f.value.max != null && v > f.value.max) return false;
        }
      }
      return true;
    });
  }, [allRows, filters]);

  const sorted = React.useMemo(() => {
    if (!sort) return filtered;
    const { col, dir } = sort;
    const m = dir === 'asc' ? 1 : -1;
    return filtered.slice().sort((a, b) => {
      const x = a[col], y = b[col];
      if (x == null && y == null) return 0;
      if (x == null) return 1;
      if (y == null) return -1;
      if (x < y) return -m;
      if (x > y) return m;
      return 0;
    });
  }, [filtered, sort]);

  // Group-by aggregation
  const groupedView = React.useMemo(() => {
    if (!groupBy || !aggMetric) return null;
    const buckets = {};
    sorted.forEach((r) => {
      const k = r[groupBy] ?? '∅';
      (buckets[k] ||= []).push(r[aggMetric]);
    });
    return Object.entries(buckets).map(([k, vs]) => ({
      key: k, n: vs.length,
      mean: stats.mean(vs), min: stats.min(vs), max: stats.max(vs),
      std: stats.std(vs), nullPct: stats.nullPct(vs),
    })).sort((a, b) => b.n - a.n);
  }, [sorted, groupBy, aggMetric]);

  // Distinct values for filterable string cols
  const distinct = React.useMemo(() => {
    const out = {};
    cols.forEach(([c, t]) => {
      if (t === 'string' || t === 'integer') {
        const set = new Set(allRows.map((r) => r[c]).filter((v) => v != null));
        if (set.size <= 30) out[c] = Array.from(set).sort();
      }
    });
    return out;
  }, [allRows, cols]);

  // Quick stats for numeric columns of the filtered set
  const numericCols = cols.filter(([c, t]) => t === 'double' || t === 'integer').map(([c]) => c);
  const colStats = React.useMemo(() => {
    const out = {};
    numericCols.forEach((c) => {
      const v = filtered.map((r) => r[c]);
      out[c] = {
        mean: stats.mean(v), min: stats.min(v), max: stats.max(v), nullPct: stats.nullPct(v),
      };
    });
    return out;
  }, [filtered, numericCols]);

  const toggleSort = (col) => {
    setSort((cur) => {
      if (!cur || cur.col !== col) return { col, dir: 'asc' };
      if (cur.dir === 'asc') return { col, dir: 'desc' };
      return null;
    });
  };

  const setRangeFilter = (col, side, value) => {
    setFilters((f) => {
      const cur = f[col] || { type: 'range', value: {} };
      const next = { ...cur, type: 'range', value: { ...cur.value, [side]: value === '' ? null : Number(value) } };
      return { ...f, [col]: next };
    });
  };

  const toggleInFilter = (col, value) => {
    setFilters((f) => {
      const cur = f[col] || { type: 'in', value: new Set() };
      const set = new Set(cur.value);
      if (set.has(value)) set.delete(value); else set.add(value);
      return { ...f, [col]: { type: 'in', value: set } };
    });
  };

  const clearFilter = (col) => setFilters((f) => { const n = { ...f }; delete n[col]; return n; });

  return (
    <div style={{ height: '100%', display: 'flex', background: 'var(--bg)', color: 'var(--fg)', fontFamily: 'var(--font)', overflow: 'hidden' }}>
      {/* Left rail — tables */}
      <aside style={{ width: 220, borderRight: '1px solid var(--border)', display: 'flex', flexDirection: 'column', flexShrink: 0 }}>
        <div style={{ padding: `${pad}px ${pad}px ${pad - 4}px`, display: 'flex', alignItems: 'center', gap: 8, borderBottom: '1px solid var(--border)' }}>
          <div style={{ width: 18, height: 18, borderRadius: 4, background: accent }} />
          <div style={{ fontSize: 13, fontWeight: 600 }}>gold tables</div>
        </div>
        <div style={{ padding: 8, display: 'flex', flexDirection: 'column', gap: 2, overflow: 'auto' }}>
          {Object.entries(SCHEMAS).map(([t, s]) => (
            <button key={t} onClick={() => setTable(t)}
              style={{
                textAlign: 'left', border: 'none', background: t === table ? 'var(--bg-soft)' : 'transparent',
                color: 'var(--fg)', cursor: 'pointer', fontFamily: 'inherit',
                padding: '6px 10px', borderRadius: 5, display: 'flex', flexDirection: 'column', gap: 2,
              }}>
              <span style={{ fontSize: 12, fontFamily: 'var(--mono)', display: 'flex', alignItems: 'center', gap: 6 }}>
                {t === table && <span style={{ color: accent }}>▸</span>}
                <span style={{ color: t === table ? 'var(--fg)' : 'var(--muted)' }}>{t}</span>
              </span>
              <span style={{ fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)', paddingLeft: t === table ? 14 : 0 }}>
                {data.tables[t]?.length.toLocaleString()} rows · {s.cols.length} cols
              </span>
            </button>
          ))}
        </div>

        <div style={{ padding: pad, borderTop: '1px solid var(--border)', marginTop: 'auto' }}>
          <div style={{ fontSize: 10, color: 'var(--muted)', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 6 }}>schema</div>
          <div style={{ fontSize: 11, fontFamily: 'var(--mono)', display: 'flex', flexDirection: 'column', gap: 2, maxHeight: 220, overflow: 'auto' }}>
            {cols.map(([c, t]) => (
              <div key={c} style={{ display: 'flex', justifyContent: 'space-between', gap: 8 }}>
                <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{c}</span>
                <span style={{ color: 'var(--muted)', flexShrink: 0 }}>{t}</span>
              </div>
            ))}
          </div>
        </div>
      </aside>

      {/* Main */}
      <div style={{ flex: 1, display: 'flex', flexDirection: 'column', overflow: 'hidden' }}>
        {/* Header */}
        <header style={{ padding: `${pad}px ${pad * 1.2}px`, borderBottom: '1px solid var(--border)', display: 'flex', alignItems: 'baseline', gap: 12, flexShrink: 0 }}>
          <div style={{ fontFamily: 'var(--mono)', fontSize: 18, fontWeight: 600, letterSpacing: '-0.01em' }}>{table}</div>
          <div style={{ fontSize: 12, color: 'var(--muted)', fontFamily: 'var(--mono)' }}>
            {filtered.length.toLocaleString()}
            {filtered.length !== allRows.length && <span> / {allRows.length.toLocaleString()}</span>}
            {' '}rows
          </div>
          <div style={{ flex: 1 }} />
          {/* Group by */}
          <label style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 11, color: 'var(--muted)' }}>
            group by
            <select value={groupBy} onChange={(e) => setGroupBy(e.target.value)}
              style={selectStyle}>
              <option value="">—</option>
              {cols.filter(([c, t]) => t === 'string' || t === 'integer').map(([c]) => (
                <option key={c} value={c}>{c}</option>
              ))}
            </select>
          </label>
          {groupBy && (
            <label style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 11, color: 'var(--muted)' }}>
              metric
              <select value={aggMetric} onChange={(e) => setAggMetric(e.target.value)}
                style={selectStyle}>
                {numericCols.map((c) => <option key={c} value={c}>{c}</option>)}
              </select>
            </label>
          )}
          {Object.keys(filters).length > 0 && (
            <button onClick={() => setFilters({})}
              style={{ background: 'transparent', border: '1px solid var(--border)', color: 'var(--muted)', fontSize: 11, padding: '4px 10px', borderRadius: 5, cursor: 'pointer', fontFamily: 'inherit' }}>
              clear filters ({Object.keys(filters).length})
            </button>
          )}
        </header>

        {/* Filter chips bar */}
        <div style={{ padding: `${pad - 4}px ${pad * 1.2}px`, borderBottom: '1px solid var(--border)', display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center', minHeight: 38 }}>
          <FilterBuilder cols={cols} distinct={distinct} colStats={colStats}
            filters={filters}
            onSetIn={toggleInFilter} onSetRange={setRangeFilter} onClear={clearFilter} accent={accent} />
        </div>

        {/* Body */}
        <div style={{ flex: 1, overflow: 'hidden', display: 'flex', flexDirection: 'column' }}>
          {groupedView ? (
            <GroupedView grouped={groupedView} groupBy={groupBy} metric={aggMetric} accent={accent} pad={pad} />
          ) : (
            <RowsView rows={sorted} cols={cols} colStats={colStats} schema={schema}
              sort={sort} onSort={toggleSort} accent={accent} byAth={data.byAth} rowH={rowH} />
          )}
        </div>
      </div>
    </div>
  );
}

const selectStyle = {
  appearance: 'none', border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)',
  fontSize: 11, padding: '3px 18px 3px 8px', borderRadius: 5, fontFamily: 'ui-monospace, monospace', cursor: 'pointer',
  backgroundImage: "url(\"data:image/svg+xml;utf8,<svg xmlns='http://www.w3.org/2000/svg' width='8' height='5'><path fill='gray' d='M0 0h8L4 5z'/></svg>\")",
  backgroundRepeat: 'no-repeat', backgroundPosition: 'right 6px center',
};

function FilterBuilder({ cols, distinct, filters, onSetIn, onSetRange, onClear, colStats, accent }) {
  const [open, setOpen] = React.useState(null);

  const activeChips = Object.entries(filters).map(([col, f]) => {
    if (f.type === 'in') {
      if (!f.value || f.value.size === 0) return null;
      const arr = Array.from(f.value);
      const label = arr.length <= 2 ? arr.join(', ') : `${arr.length} values`;
      return { col, text: `${col} ∈ ${label}` };
    }
    if (f.type === 'range') {
      const { min, max } = f.value || {};
      if (min == null && max == null) return null;
      return { col, text: `${col} ${min ?? '−∞'} … ${max ?? '+∞'}` };
    }
    return null;
  }).filter(Boolean);

  return (
    <>
      {activeChips.map((c) => (
        <span key={c.col} style={{ display: 'inline-flex', alignItems: 'center', gap: 6,
          background: 'var(--bg-soft)', border: '1px solid var(--border)',
          padding: '3px 4px 3px 10px', borderRadius: 5, fontSize: 11, fontFamily: 'var(--mono)' }}>
          {c.text}
          <button onClick={() => onClear(c.col)}
            style={{ border: 'none', background: 'transparent', color: 'var(--muted)', cursor: 'pointer', padding: '0 4px', fontSize: 13, lineHeight: 1 }}>×</button>
        </span>
      ))}
      <div style={{ position: 'relative' }}>
        <button onClick={() => setOpen((o) => o ? null : 'menu')}
          style={{ border: '1px dashed var(--border)', background: 'transparent', color: 'var(--muted)',
            fontSize: 11, padding: '4px 10px', borderRadius: 5, cursor: 'pointer', fontFamily: 'var(--mono)' }}>
          + filter
        </button>
        {open === 'menu' && (
          <div style={{ position: 'absolute', top: '100%', left: 0, marginTop: 4, background: 'var(--bg)',
            border: '1px solid var(--border)', borderRadius: 6, boxShadow: '0 6px 24px rgba(0,0,0,0.08)',
            padding: 4, minWidth: 180, zIndex: 10, maxHeight: 320, overflow: 'auto' }}>
            {cols.map(([c, t]) => (
              <button key={c} onClick={() => setOpen(c)}
                style={{ display: 'block', width: '100%', textAlign: 'left', border: 'none', cursor: 'pointer',
                  background: 'transparent', color: 'var(--fg)', padding: '5px 10px', borderRadius: 4,
                  fontSize: 11, fontFamily: 'var(--mono)' }}>
                {c} <span style={{ color: 'var(--muted)' }}>· {t}</span>
              </button>
            ))}
          </div>
        )}
        {open && open !== 'menu' && (
          <FilterEditor col={open} type={cols.find(([c]) => c === open)[1]}
            distinct={distinct[open]} stats={colStats[open]}
            current={filters[open]}
            onSetIn={(v) => onSetIn(open, v)}
            onSetRange={(side, v) => onSetRange(open, side, v)}
            onClose={() => setOpen(null)}
            accent={accent} />
        )}
      </div>
    </>
  );
}

function FilterEditor({ col, type, distinct, stats: cs, current, onSetIn, onSetRange, onClose, accent }) {
  const set = current && current.type === 'in' ? current.value : new Set();
  const range = current && current.type === 'range' ? current.value : {};
  return (
    <div style={{ position: 'absolute', top: '100%', left: 0, marginTop: 4, background: 'var(--bg)',
      border: '1px solid var(--border)', borderRadius: 6, boxShadow: '0 6px 24px rgba(0,0,0,0.08)',
      padding: 10, minWidth: 220, zIndex: 10 }}>
      <div style={{ fontSize: 11, fontFamily: 'var(--mono)', color: 'var(--muted)', marginBottom: 8 }}>{col}</div>
      {distinct ? (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 4, maxHeight: 240, overflow: 'auto' }}>
          {distinct.map((v) => (
            <label key={v} style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 11, fontFamily: 'var(--mono)', cursor: 'pointer' }}>
              <input type="checkbox" checked={set.has(v)} onChange={() => onSetIn(v)}
                style={{ accentColor: accent }} />
              {v}
            </label>
          ))}
        </div>
      ) : type === 'double' || type === 'integer' ? (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
          <div style={{ fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)' }}>
            range: {fmt.num(cs?.min, 2)} … {fmt.num(cs?.max, 2)}
          </div>
          <div style={{ display: 'flex', gap: 6 }}>
            <input type="number" placeholder="min" value={range.min ?? ''}
              onChange={(e) => onSetRange('min', e.target.value)}
              style={{ width: 80, padding: '4px 6px', border: '1px solid var(--border)', borderRadius: 4, background: 'var(--bg)', color: 'var(--fg)', fontSize: 11, fontFamily: 'var(--mono)' }} />
            <input type="number" placeholder="max" value={range.max ?? ''}
              onChange={(e) => onSetRange('max', e.target.value)}
              style={{ width: 80, padding: '4px 6px', border: '1px solid var(--border)', borderRadius: 4, background: 'var(--bg)', color: 'var(--fg)', fontSize: 11, fontFamily: 'var(--mono)' }} />
          </div>
        </div>
      ) : (
        <div style={{ fontSize: 11, color: 'var(--muted)' }}>too many distinct values to list — try a different column</div>
      )}
      <div style={{ display: 'flex', justifyContent: 'flex-end', marginTop: 10, gap: 6 }}>
        <button onClick={onClose} style={{ border: '1px solid var(--border)', background: 'transparent', color: 'var(--fg)', fontSize: 11, padding: '4px 10px', borderRadius: 4, cursor: 'pointer', fontFamily: 'inherit' }}>Done</button>
      </div>
    </div>
  );
}

function GroupedView({ grouped, groupBy, metric, accent, pad }) {
  const maxMean = Math.max(...grouped.map((g) => Math.abs(g.mean || 0)));
  return (
    <div style={{ flex: 1, overflow: 'auto', padding: pad }}>
      <table style={{ width: '100%', borderCollapse: 'collapse', fontSize: 12, fontFamily: 'var(--mono)' }}>
        <thead>
          <tr style={{ color: 'var(--muted)', textAlign: 'left' }}>
            <th style={{ padding: '6px 12px', fontWeight: 500 }}>{groupBy}</th>
            <th style={{ padding: '6px 12px', fontWeight: 500, textAlign: 'right' }}>n</th>
            <th style={{ padding: '6px 12px', fontWeight: 500, textAlign: 'right' }}>mean</th>
            <th style={{ padding: '6px 12px', fontWeight: 500, textAlign: 'right' }}>min</th>
            <th style={{ padding: '6px 12px', fontWeight: 500, textAlign: 'right' }}>max</th>
            <th style={{ padding: '6px 12px', fontWeight: 500, textAlign: 'right' }}>σ</th>
            <th style={{ padding: '6px 12px', fontWeight: 500, textAlign: 'right' }}>nulls</th>
            <th style={{ padding: '6px 12px', fontWeight: 500 }}> </th>
          </tr>
        </thead>
        <tbody>
          {grouped.map((g) => (
            <tr key={g.key} style={{ borderTop: '1px solid var(--border)' }}>
              <td style={{ padding: '6px 12px', fontFamily: 'var(--font)' }}>{g.key}</td>
              <td style={{ padding: '6px 12px', textAlign: 'right' }}>{g.n}</td>
              <td style={{ padding: '6px 12px', textAlign: 'right' }}>{fmt.num(g.mean, 2)}</td>
              <td style={{ padding: '6px 12px', textAlign: 'right' }}>{fmt.num(g.min, 2)}</td>
              <td style={{ padding: '6px 12px', textAlign: 'right' }}>{fmt.num(g.max, 2)}</td>
              <td style={{ padding: '6px 12px', textAlign: 'right' }}>{fmt.num(g.std, 2)}</td>
              <td style={{ padding: '6px 12px', textAlign: 'right', color: g.nullPct > 0 ? 'var(--bad)' : 'var(--muted)' }}>{fmt.pct(g.nullPct, 0)}</td>
              <td style={{ padding: '6px 12px', width: 140 }}>
                <div style={{ height: 8, background: 'var(--bg-soft)', borderRadius: 2, overflow: 'hidden' }}>
                  <div style={{ width: `${maxMean > 0 ? Math.abs(g.mean || 0) / maxMean * 100 : 0}%`, height: '100%', background: accent, opacity: 0.7 }} />
                </div>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
      <div style={{ marginTop: 10, fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)' }}>
        {grouped.length} groups · agg: mean({metric})
      </div>
    </div>
  );
}

function RowsView({ rows, cols, colStats, schema, sort, onSort, accent, byAth, rowH }) {
  const PAGE = 200;
  const [shown, setShown] = React.useState(PAGE);
  React.useEffect(() => setShown(PAGE), [rows]);
  const visible = rows.slice(0, shown);
  const fmtVal = (v, type, col) => {
    if (v == null) return <span style={{ color: 'var(--muted)' }}>null</span>;
    if (type === 'double') return fmt.num(v, 3);
    if (type === 'integer') return fmt.int(v);
    if (type === 'timestamp') return fmt.date(v);
    if (col === 'athlete_id' && byAth[v]) return <span title={byAth[v].full_name}>{v}</span>;
    return String(v);
  };

  return (
    <>
      {/* Quick stats row above table */}
      <div style={{ borderBottom: '1px solid var(--border)', padding: '8px 12px', display: 'flex', gap: 16, overflow: 'auto', flexShrink: 0 }}>
        {schema.keyMetrics.slice(0, 5).map((m) => {
          const cs = colStats[m]; if (!cs) return null;
          return (
            <div key={m} style={{ flexShrink: 0, fontFamily: 'var(--mono)', fontSize: 10 }}>
              <div style={{ color: 'var(--muted)', marginBottom: 2 }}>{m}</div>
              <div style={{ display: 'flex', gap: 8 }}>
                <span><span style={{ color: 'var(--muted)' }}>μ</span> {fmt.num(cs.mean, 2)}</span>
                <span><span style={{ color: 'var(--muted)' }}>min</span> {fmt.num(cs.min, 2)}</span>
                <span><span style={{ color: 'var(--muted)' }}>max</span> {fmt.num(cs.max, 2)}</span>
                {cs.nullPct > 0 && <span style={{ color: 'var(--bad)' }}>nulls {fmt.pct(cs.nullPct, 0)}</span>}
              </div>
            </div>
          );
        })}
      </div>

      {/* Table */}
      <div style={{ flex: 1, overflow: 'auto' }}>
        <table style={{ borderCollapse: 'collapse', fontSize: 11, fontFamily: 'var(--mono)', width: 'max-content', minWidth: '100%' }}>
          <thead style={{ position: 'sticky', top: 0, background: 'var(--bg)', zIndex: 1 }}>
            <tr style={{ color: 'var(--muted)' }}>
              {cols.map(([c, t]) => {
                const isSorted = sort && sort.col === c;
                return (
                  <th key={c} onClick={() => onSort(c)}
                    style={{ padding: '6px 12px', fontWeight: 500, textAlign: t === 'string' || t === 'timestamp' ? 'left' : 'right',
                      cursor: 'pointer', userSelect: 'none', borderBottom: '1px solid var(--border)',
                      whiteSpace: 'nowrap', position: 'sticky', top: 0, background: 'var(--bg)' }}>
                    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                      {c}
                      {isSorted && <span style={{ color: accent }}>{sort.dir === 'asc' ? '↑' : '↓'}</span>}
                    </span>
                    <div style={{ fontSize: 9, color: 'var(--muted)', fontWeight: 400, marginTop: 1, textTransform: 'lowercase' }}>{t}</div>
                  </th>
                );
              })}
            </tr>
          </thead>
          <tbody>
            {visible.map((r, i) => (
              <tr key={i} style={{ borderBottom: '1px solid var(--border)', height: rowH }}>
                {cols.map(([c, t]) => (
                  <td key={c} style={{
                    padding: '4px 12px', textAlign: t === 'string' || t === 'timestamp' ? 'left' : 'right',
                    whiteSpace: 'nowrap',
                  }}>
                    {fmtVal(r[c], t, c)}
                  </td>
                ))}
              </tr>
            ))}
            {rows.length === 0 && (
              <tr><td colSpan={cols.length} style={{ padding: 30, textAlign: 'center', color: 'var(--muted)' }}>No rows match the current filters.</td></tr>
            )}
          </tbody>
        </table>
        {rows.length > shown && (
          <div style={{ padding: 12, textAlign: 'center' }}>
            <button onClick={() => setShown((s) => s + PAGE)}
              style={{ border: '1px solid var(--border)', background: 'transparent', color: 'var(--fg)', padding: '5px 12px', borderRadius: 5, cursor: 'pointer', fontSize: 11, fontFamily: 'var(--mono)' }}>
              load more · {(rows.length - shown).toLocaleString()} hidden
            </button>
          </div>
        )}
      </div>
    </>
  );
}

Object.assign(window, { DataExplorer });
