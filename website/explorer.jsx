// explorer.jsx — Variation B: Data Explorer
// Table-first, notebook-y. Pick table → filter/sort/group-by, with a small
// chart strip that updates with the filtered set. For poking at the data.

const DATASET_META = {
  sprint_trials_gold: { label: 'Sprint trials', description: 'Recorded sprint protocols' },
  sprint_segments_gold: { label: 'Sprint segments', description: 'Comparable sprint intervals and metrics' },
  adr_encoder_gold: { label: 'Encoder sessions', description: 'Strength encoder measurements' },
  exercises_gold: { label: 'Exercises', description: 'Canonical exercise catalog' },
  jump_results_gold: { label: 'Jump results', description: 'Unified physical jump measurements' },
  jump_types_gold: { label: 'Jump types', description: 'Canonical jump type catalog' },
  athletes_gold: { label: 'Athletes', description: 'Athlete roster and profiles' },
};

const explorerColumnLabel = (col, schema) => col === schema.athleteCol ? 'Athlete' : col;
const explorerColumnType = (col, type, schema) => col === schema.athleteCol ? 'string' : type;
const explorerDateKey = (value) => {
  if (typeof value === 'string') {
    const literalDate = value.trim().match(/^(\d{4}-\d{2}-\d{2})(?:$|[T _])/);
    if (literalDate) return literalDate[1];
  }
  const date = parseDateValue(value);
  if (!date) return null;
  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, '0');
  const day = String(date.getDate()).padStart(2, '0');
  return `${year}-${month}-${day}`;
};

const projectExplorerRows = (rows, schema, byAth) => {
  const athleteCol = schema.athleteCol;
  if (!athleteCol) return rows;
  return rows.map((row) => {
    const athleteId = row[athleteCol];
    const athlete = byAth?.[athleteId];
    const athleteName = athlete?.full_name || athlete?.name_viz || row._athlete_name;
    return {
      ...row,
      [athleteCol]: athleteName || athleteId,
      __explorerAthleteId: athleteId,
    };
  });
};

const defaultVisibleColumns = (schema) => {
  const preferred = [...new Set([schema.athleteCol, ...schema.cols.slice(0, 4).map(([c]) => c), ...schema.keyMetrics])].filter(Boolean);
  return preferred.slice(0, 9);
};

function DataExplorer({ accent = '#10b981', density = 'regular' }) {
  const data = useData();
  const toolbarRef = React.useRef(null);
  const [table, setTable] = React.useState('sprint_segments_gold');
  const [filters, setFilters] = React.useState({}); // { col: { type:'in'|'range'|'date', value } }
  const [sort, setSort] = React.useState(null); // { col, dir }
  const [groupBy, setGroupBy] = React.useState('');
  const [aggMetric, setAggMetric] = React.useState('');
  const [searchQuery, setSearchQuery] = React.useState('');
  const [visibleCols, setVisibleCols] = React.useState([]);
  const [columnsOpen, setColumnsOpen] = React.useState(false);
  const [filterOpen, setFilterOpen] = React.useState(null);

  const pad = density === 'compact' ? 12 : density === 'comfy' ? 22 : 16;
  const rowH = density === 'compact' ? 26 : density === 'comfy' ? 36 : 30;

  const schema = SCHEMAS[table];
  const sourceRows = data.tables[table] || [];
  const allRows = React.useMemo(
    () => projectExplorerRows(sourceRows, schema, data.byAth),
    [sourceRows, schema, data.byAth],
  );
  const cols = schema.cols;

  // Reset filters/sort/group when table changes
  React.useEffect(() => {
    setFilters({});
    setSort(null);
    setGroupBy('');
    setAggMetric(schema.keyMetrics[0] || '');
    setSearchQuery('');
    setVisibleCols(defaultVisibleColumns(schema));
    setColumnsOpen(false);
    setFilterOpen(null);
  }, [table]);

  React.useEffect(() => {
    const onPointerDown = (event) => {
      if (!toolbarRef.current?.contains(event.target)) {
        setColumnsOpen(false);
        setFilterOpen(null);
      }
    };
    document.addEventListener('pointerdown', onPointerDown);
    return () => document.removeEventListener('pointerdown', onPointerDown);
  }, []);

  // Apply filters
  const filtered = React.useMemo(() => {
    const query = normalizeSearchText(searchQuery);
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
        if (f.type === 'date') {
          const date = explorerDateKey(v);
          if (date == null) return false;
          if (f.value.mode === 'exact' && f.value.exact && date !== f.value.exact) return false;
          if (f.value.mode === 'range' && f.value.min && date < f.value.min) return false;
          if (f.value.mode === 'range' && f.value.max && date > f.value.max) return false;
        }
      }
      if (query && !visibleCols.some((col) => normalizeSearchText(r[col]).includes(query))) return false;
      return true;
    });
  }, [allRows, filters, searchQuery, visibleCols]);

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
  const numericCols = cols.filter(([c, t]) => c !== schema.athleteCol && (t === 'double' || t === 'integer')).map(([c]) => c);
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

  const clearFilter = (col) => setFilters((f) => { const n = { ...f }; delete n[col]; return n; });
  const applyFilter = (col, filter) => setFilters((current) => {
    const next = { ...current };
    const isEmptyIn = filter?.type === 'in' && (!filter.value || filter.value.size === 0);
    const isEmptyRange = filter?.type === 'range' && filter.value?.min == null && filter.value?.max == null;
    const isEmptyDate = filter?.type === 'date' && (
      (filter.value?.mode === 'exact' && !filter.value?.exact)
      || (filter.value?.mode === 'range' && !filter.value?.min && !filter.value?.max)
    );
    if (!filter || isEmptyIn || isEmptyRange || isEmptyDate) delete next[col];
    else next[col] = filter;
    return next;
  });
  const resetView = () => {
    setFilters({});
    setSort(null);
    setGroupBy('');
    setAggMetric(schema.keyMetrics[0] || '');
    setSearchQuery('');
    setVisibleCols(defaultVisibleColumns(schema));
  };
  const displayedCols = cols.filter(([c]) => visibleCols.includes(c))
    .sort(([a], [b]) => (a === schema.athleteCol ? -1 : b === schema.athleteCol ? 1 : 0));
  const meta = DATASET_META[table] || { label: table, description: '' };

  return (
    <div className="explorer-dashboard" style={{ height: '100%', display: 'flex', background: 'var(--bg)', color: 'var(--fg)', fontFamily: 'var(--font)', overflow: 'hidden' }}>
      <div className="explorer-portrait-gate">
        <div className="portrait-landscape-label">LANDSCAPE</div>
        <strong>Rotate your phone</strong>
        <span>Explorer uses wide data tables, so landscape keeps columns and filters readable.</span>
      </div>
      <div className="explorer-content" style={{ height: '100%', width: '100%', display: 'flex', minWidth: 0 }}>
      {/* Left rail — tables */}
      <aside className="explorer-sidebar" style={{ width: 220, borderRight: '1px solid var(--border)', display: 'flex', flexDirection: 'column', flexShrink: 0 }}>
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
                <span style={{ color: t === table ? 'var(--fg)' : 'var(--muted)', fontFamily: 'var(--font)', fontWeight: 600 }}>
                  {DATASET_META[t]?.label || t}
                </span>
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
                <span style={{ overflow: 'hidden', textOverflow: 'ellipsis', whiteSpace: 'nowrap' }}>{explorerColumnLabel(c, schema)}</span>
                <span style={{ color: 'var(--muted)', flexShrink: 0 }}>{explorerColumnType(c, t, schema)}</span>
              </div>
            ))}
          </div>
        </div>
      </aside>

      {/* Main */}
      <div className="explorer-main" style={{ flex: 1, display: 'flex', flexDirection: 'column', overflow: 'hidden' }}>
        <header className="explorer-header" style={{ padding: `${pad - 2}px ${pad * 1.2}px`, borderBottom: '1px solid var(--border)', display: 'flex', alignItems: 'center', gap: 12, flexShrink: 0 }}>
          <div style={{ minWidth: 0 }}>
            <div style={{ fontSize: 17, fontWeight: 650, letterSpacing: '-0.01em' }}>{meta.label}</div>
            <div style={{ fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)', overflow: 'hidden', textOverflow: 'ellipsis' }}>{table}</div>
          </div>
          <div style={{ fontSize: 11, color: 'var(--muted)', fontFamily: 'var(--mono)', whiteSpace: 'nowrap' }}>
            {filtered.length.toLocaleString()}
            {filtered.length !== allRows.length && <span> / {allRows.length.toLocaleString()}</span>}
            {' '}rows
          </div>
          <div style={{ flex: 1 }} />
          <button onClick={resetView} style={toolbarButtonStyle}>Reset view</button>
        </header>

        <div ref={toolbarRef} className="explorer-filter-bar" style={{ padding: `8px ${pad * 1.2}px`, borderBottom: '1px solid var(--border)', display: 'flex', flexWrap: 'wrap', gap: 8, alignItems: 'center', minHeight: 46 }}>
          <input value={searchQuery} onChange={(e) => setSearchQuery(e.target.value)}
            placeholder="Search rows across visible columns" style={{ ...inputStyle, width: 250 }} />
          <div style={{ position: 'relative' }}>
            <button onClick={() => { setFilterOpen(null); setColumnsOpen((open) => !open); }} style={toolbarButtonStyle}>
              Columns {visibleCols.length}/{cols.length}
            </button>
            {columnsOpen && (
              <ColumnPicker cols={cols} visibleCols={visibleCols} onChange={setVisibleCols} schema={schema}
                defaults={defaultVisibleColumns(schema)} onClose={() => setColumnsOpen(false)} accent={accent} />
            )}
          </div>
          <FilterBuilder cols={cols} distinct={distinct} colStats={colStats}
            filters={filters} open={filterOpen} onOpenChange={(next) => { setColumnsOpen(false); setFilterOpen(next); }}
            onApply={applyFilter} onClear={clearFilter} schema={schema} accent={accent} />
          <div style={{ flex: 1 }} />
          <label style={{ display: 'flex', alignItems: 'center', gap: 6, fontSize: 11, color: 'var(--muted)' }}>
            group by
            <select value={groupBy} onChange={(e) => setGroupBy(e.target.value)}
              style={selectStyle}>
              <option value="">—</option>
              {cols.filter(([c, t]) => t === 'string' || t === 'integer').map(([c]) => (
                <option key={c} value={c}>{explorerColumnLabel(c, schema)}</option>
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
        </div>

        {/* Body */}
        <div style={{ flex: 1, overflow: 'hidden', display: 'flex', flexDirection: 'column' }}>
          {groupedView ? (
            <GroupedView grouped={groupedView} groupBy={explorerColumnLabel(groupBy, schema)} metric={aggMetric} accent={accent} pad={pad} />
          ) : (
            <RowsView rows={sorted} cols={displayedCols} colStats={colStats} schema={schema}
              sort={sort} onSort={toggleSort} accent={accent} rowH={rowH} />
          )}
        </div>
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

const inputStyle = {
  border: '1px solid var(--border)', background: 'var(--bg)', color: 'var(--fg)',
  fontSize: 11, padding: '6px 8px', borderRadius: 5, fontFamily: 'var(--mono)', outline: 'none',
};
const toolbarButtonStyle = {
  border: '1px solid var(--border)', background: 'transparent', color: 'var(--fg)',
  fontSize: 11, padding: '6px 10px', borderRadius: 5, cursor: 'pointer', fontFamily: 'var(--mono)',
};
const popoverStyle = {
  position: 'absolute', top: '100%', left: 0, marginTop: 4, background: 'var(--bg)',
  border: '1px solid var(--border)', borderRadius: 6, boxShadow: '0 8px 28px rgba(0,0,0,0.16)',
  padding: 10, minWidth: 250, zIndex: 20, maxHeight: 360, overflow: 'auto',
};
const handleSingleMatchEnter = (event, matches, onMatch) => {
  if (event.key !== 'Enter' || event.isComposing || matches.length !== 1) return;
  event.preventDefault();
  event.stopPropagation();
  onMatch(matches[0]);
};

function ColumnPicker({ cols, visibleCols, onChange, defaults, onClose, schema, accent }) {
  const [query, setQuery] = React.useState('');
  const matching = cols.filter(([c]) => normalizeSearchText(explorerColumnLabel(c, schema)).includes(normalizeSearchText(query)));
  const toggle = (col) => {
    if (visibleCols.includes(col) && visibleCols.length === 1) return;
    onChange(visibleCols.includes(col) ? visibleCols.filter((c) => c !== col) : [...visibleCols, col]);
  };
  return (
    <div style={popoverStyle}>
      <input value={query} onChange={(e) => setQuery(e.target.value)} placeholder="Find a column"
        onKeyDown={(e) => handleSingleMatchEnter(e, matching, ([col]) => toggle(col))}
        autoComplete="off" autoCorrect="off" autoCapitalize="off"
        style={{ ...inputStyle, width: '100%', marginBottom: 8 }} autoFocus />
      <div style={{ maxHeight: 260, overflow: 'auto', display: 'flex', flexDirection: 'column', gap: 4 }}>
        {matching.map(([c, t]) => (
          <label key={c} style={{ display: 'flex', gap: 8, alignItems: 'center', fontSize: 11, fontFamily: 'var(--mono)', cursor: 'pointer' }}>
            <input type="checkbox" checked={visibleCols.includes(c)} onChange={() => toggle(c)} style={{ accentColor: accent }} />
            <span style={{ flex: 1 }}>{explorerColumnLabel(c, schema)}</span><span style={{ color: 'var(--muted)' }}>{explorerColumnType(c, t, schema)}</span>
          </label>
        ))}
      </div>
      <div style={{ display: 'flex', gap: 6, marginTop: 10 }}>
        <button onClick={() => onChange(cols.map(([c]) => c))} style={toolbarButtonStyle}>All</button>
        <button onClick={() => onChange(defaults)} style={toolbarButtonStyle}>Defaults</button>
        <div style={{ flex: 1 }} /><button onClick={onClose} style={toolbarButtonStyle}>Done</button>
      </div>
    </div>
  );
}

function FilterBuilder({ cols, distinct, filters, open, onOpenChange, onApply, onClear, colStats, schema, accent }) {
  const [columnQuery, setColumnQuery] = React.useState('');
  const matchingColumns = cols.filter(([c]) => normalizeSearchText(explorerColumnLabel(c, schema)).includes(normalizeSearchText(columnQuery)));
  const activeChips = Object.entries(filters).map(([col, f]) => {
    if (f.type === 'in' && f.value?.size) {
      const arr = Array.from(f.value);
      return { col, text: `${explorerColumnLabel(col, schema)} ∈ ${arr.length <= 2 ? arr.join(', ') : `${arr.length} values`}` };
    }
    if (f.type === 'range' && (f.value?.min != null || f.value?.max != null)) {
      return { col, text: `${explorerColumnLabel(col, schema)} ${f.value.min ?? '−∞'} … ${f.value.max ?? '+∞'}` };
    }
    if (f.type === 'date' && f.value?.mode === 'exact' && f.value.exact) {
      return { col, text: `${explorerColumnLabel(col, schema)} = ${f.value.exact}` };
    }
    if (f.type === 'date' && f.value?.mode === 'range' && (f.value.min || f.value.max)) {
      return { col, text: `${explorerColumnLabel(col, schema)}: ${f.value.min || 'any'} … ${f.value.max || 'any'}` };
    }
    return null;
  }).filter(Boolean);
  return (
    <>
      {activeChips.map((c) => (
        <span key={c.col} onClick={() => onOpenChange(c.col)} style={{ display: 'inline-flex', alignItems: 'center', gap: 6,
          background: 'var(--bg-soft)', border: '1px solid var(--border)', padding: '3px 4px 3px 10px',
          borderRadius: 5, fontSize: 11, fontFamily: 'var(--mono)', cursor: 'pointer' }}>
          {c.text}
          <button onClick={(e) => { e.stopPropagation(); onClear(c.col); }}
            style={{ border: 'none', background: 'transparent', color: 'var(--muted)', cursor: 'pointer', padding: '0 4px', fontSize: 13 }}>×</button>
        </span>
      ))}
      <div style={{ position: 'relative' }}>
        <button onClick={() => onOpenChange(open === 'menu' ? null : 'menu')} style={{ ...toolbarButtonStyle, borderStyle: 'dashed' }}>+ filter</button>
        {open === 'menu' && (
          <div style={popoverStyle}>
            <input value={columnQuery} onChange={(e) => setColumnQuery(e.target.value)} placeholder="Find a column"
              onKeyDown={(e) => handleSingleMatchEnter(e, matchingColumns, ([col]) => onOpenChange(col))}
              autoComplete="off" autoCorrect="off" autoCapitalize="off"
              style={{ ...inputStyle, width: '100%', marginBottom: 6 }} autoFocus />
            {matchingColumns.map(([c, t]) => (
              <button key={c} onClick={() => onOpenChange(c)} style={{ display: 'block', width: '100%', textAlign: 'left',
                border: 'none', cursor: 'pointer', background: 'transparent', color: 'var(--fg)', padding: '5px 4px',
                borderRadius: 4, fontSize: 11, fontFamily: 'var(--mono)' }}>
                {explorerColumnLabel(c, schema)} <span style={{ color: 'var(--muted)' }}>· {explorerColumnType(c, t, schema)}</span>
              </button>
            ))}
          </div>
        )}
        {open && open !== 'menu' && (
          <FilterEditor col={open} label={explorerColumnLabel(open, schema)}
            type={explorerColumnType(open, cols.find(([c]) => c === open)[1], schema)} distinct={distinct[open]}
            stats={colStats[open]} current={filters[open]}
            onApply={(filter) => { onApply(open, filter); onOpenChange(null); }} onClose={() => onOpenChange(null)} accent={accent} />
        )}
      </div>
    </>
  );
}

function FlatpickrDateInput({ label, mode = "single", values, onChange, onEnter, accent }) {
  const rootRef = React.useRef(null);
  const inputRef = React.useRef(null);
  const pickerRef = React.useRef(null);
  const onChangeRef = React.useRef(onChange);
  onChangeRef.current = onChange;

  React.useEffect(() => {
    if (!inputRef.current || !rootRef.current || typeof window.flatpickr !== 'function') return undefined;
    const picker = window.flatpickr(inputRef.current, {
      mode,
      dateFormat: 'Y-m-d',
      allowInput: true,
      disableMobile: true,
      static: true,
      defaultDate: values.filter(Boolean),
      onChange: (selectedDates) => {
        const selected = selectedDates.map((date) => window.flatpickr.formatDate(date, 'Y-m-d'));
        onChangeRef.current(mode === 'range' ? selected : selected[0] || '');
        const selectionComplete = mode === 'single' ? selected.length === 1 : selected.length === 2;
        if (selectionComplete) picker.close();
      },
    });
    pickerRef.current = picker;
    return () => {
      picker.destroy();
      pickerRef.current = null;
    };
  }, [mode]);

  React.useEffect(() => {
    const picker = pickerRef.current;
    if (!picker) return;
    const next = values.filter(Boolean);
    const current = picker.selectedDates.map((date) => window.flatpickr.formatDate(date, 'Y-m-d'));
    if (next.join('|') !== current.join('|')) picker.setDate(next, false);
  }, [values.join('|')]);

  const syncTypedValue = () => {
    const picker = pickerRef.current;
    if (!picker) return values.filter(Boolean);
    const typed = inputRef.current?.value.trim();
    if (typed) {
      const next = mode === 'range' ? typed.split(picker.l10n.rangeSeparator).map((value) => value.trim()) : typed;
      picker.setDate(next, true, 'Y-m-d');
    }
    return picker.selectedDates.map((date) => window.flatpickr.formatDate(date, 'Y-m-d'));
  };
  const handleKeyDown = (event) => {
    if (event.key !== 'Enter' || event.isComposing) return;
    onEnter(syncTypedValue(), event);
  };

  return (
    <div ref={rootRef} className="explorer-date-input" style={{ '--flatpickr-accent': accent }}>
      <input ref={inputRef} className="explorer-date-field" type="text" aria-label={label} placeholder={mode === 'range' ? 'Select date range' : 'Select date'}
        onKeyDown={handleKeyDown} autoComplete="off" style={{ ...inputStyle, width: '100%', minWidth: 0 }} />
    </div>
  );
}

function FilterEditor({ col, label, type, distinct, stats: cs, current, onApply, onClose, accent }) {
  const datePopoverStyle = type === 'timestamp' || type === 'date'
    ? { ...popoverStyle, minWidth: 320, overflow: 'visible' }
    : popoverStyle;
  const initial = current?.type === 'in' ? { type: 'in', value: new Set(current.value) }
    : current?.type === 'range' ? { type: 'range', value: { ...current.value } }
      : current?.type === 'date' ? { type: 'date', value: { ...current.value } }
        : type === 'timestamp' || type === 'date'
          ? { type: 'date', value: { mode: 'exact', exact: '', min: '', max: '' } }
          : distinct ? { type: 'in', value: new Set() } : { type: 'range', value: {} };
  const [draft, setDraft] = React.useState(initial);
  const [valueQuery, setValueQuery] = React.useState('');
  const set = draft.type === 'in' ? draft.value : new Set();
  const range = draft.type === 'range' ? draft.value : {};
  const matching = distinct ? distinct.filter((v) => normalizeSearchText(v).includes(normalizeSearchText(valueQuery))) : [];
  const toggleValue = (value) => setDraft((d) => {
    const values = new Set(d.value); if (values.has(value)) values.delete(value); else values.add(value);
    return { type: 'in', value: values };
  });
  const setRange = (side, value) => setDraft((d) => ({ type: 'range', value: { ...d.value, [side]: value === '' ? null : Number(value) } }));
  const setDateMode = (mode) => setDraft((d) => ({ type: 'date', value: { ...d.value, mode } }));
  const setDateValue = (side, value) => setDraft((d) => ({ type: 'date', value: { ...d.value, [side]: value } }));
  const applyCompleteDateFilter = (event, selected) => {
    if (event.key !== 'Enter' || event.isComposing || draft.type !== 'date') return;
    const value = draft.value.mode === 'exact'
      ? { ...draft.value, exact: selected[0] || '' }
      : { ...draft.value, min: selected[0] || '', max: selected[1] || '' };
    const complete = value.mode === 'exact' ? Boolean(value.exact) : Boolean(value.min && value.max);
    if (!complete) return;
    event.preventDefault();
    event.stopPropagation();
    onApply({ type: 'date', value });
  };
  const applySelectedDateFilter = (event) => {
    if (event.key !== 'Enter' || event.isComposing || draft.type !== 'date' || event.target.closest('button')) return;
    const complete = draft.value.mode === 'exact'
      ? Boolean(draft.value.exact)
      : Boolean(draft.value.min && draft.value.max);
    if (!complete) return;
    event.preventDefault();
    event.stopPropagation();
    onApply(draft);
  };
  return (
    <div style={datePopoverStyle} onKeyDown={applySelectedDateFilter}>
      <div style={{ fontSize: 11, fontFamily: 'var(--mono)', fontWeight: 600, marginBottom: 8 }}>{label}</div>
      {distinct ? (
        <>
          <input value={valueQuery} onChange={(e) => setValueQuery(e.target.value)} placeholder="Find a value"
            onKeyDown={(e) => handleSingleMatchEnter(e, matching, toggleValue)}
            autoComplete="off" autoCorrect="off" autoCapitalize="off"
            style={{ ...inputStyle, width: '100%', marginBottom: 8 }} autoFocus />
          <div style={{ fontSize: 10, color: 'var(--muted)', marginBottom: 6 }}>{set.size} selected</div>
          <div style={{ display: 'flex', flexDirection: 'column', gap: 4, maxHeight: 220, overflow: 'auto' }}>
            {matching.map((v) => (
              <label key={v} style={{ display: 'flex', alignItems: 'center', gap: 8, fontSize: 11, fontFamily: 'var(--mono)', cursor: 'pointer' }}>
                <input type="checkbox" checked={set.has(v)} onChange={() => toggleValue(v)} style={{ accentColor: accent }} />{v}
              </label>
            ))}
          </div>
        </>
      ) : type === 'timestamp' || type === 'date' ? (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 8 }}>
          <div style={{ display: 'flex', gap: 6 }}>
            {[
              ['exact', 'Exact date'],
              ['range', 'Date range'],
            ].map(([mode, text]) => (
              <button key={mode} onClick={() => setDateMode(mode)} style={{
                ...toolbarButtonStyle,
                borderColor: draft.value.mode === mode ? accent : 'var(--border)',
                color: draft.value.mode === mode ? accent : 'var(--muted)',
              }}>{text}</button>
            ))}
          </div>
          {draft.value.mode === 'exact' ? (
            <FlatpickrDateInput label="Exact date" mode="single" values={[draft.value.exact]}
              onChange={(value) => setDateValue('exact', value)} onEnter={(values, event) => applyCompleteDateFilter(event, values)} accent={accent} />
          ) : (
            <FlatpickrDateInput label="Date range" mode="range" values={[draft.value.min, draft.value.max]}
              onChange={([min = '', max = '']) => setDraft((d) => ({ type: 'date', value: { ...d.value, min, max } }))}
              onEnter={(values, event) => applyCompleteDateFilter(event, values)} accent={accent} />
          )}
        </div>
      ) : type === 'double' || type === 'integer' ? (
        <div style={{ display: 'flex', flexDirection: 'column', gap: 6 }}>
          <div style={{ fontSize: 10, color: 'var(--muted)', fontFamily: 'var(--mono)' }}>available: {fmt.num(cs?.min, 2)} … {fmt.num(cs?.max, 2)}</div>
          <div style={{ display: 'flex', gap: 6 }}>
            <input type="number" placeholder="min" value={range.min ?? ''} onChange={(e) => setRange('min', e.target.value)} style={{ ...inputStyle, width: 90 }} />
            <input type="number" placeholder="max" value={range.max ?? ''} onChange={(e) => setRange('max', e.target.value)} style={{ ...inputStyle, width: 90 }} />
          </div>
        </div>
      ) : <div style={{ fontSize: 11, color: 'var(--muted)' }}>This column has too many distinct values to list.</div>}
      <div style={{ display: 'flex', justifyContent: 'flex-end', marginTop: 10, gap: 6 }}>
        <button onClick={onClose} style={toolbarButtonStyle}>Cancel</button>
        <button onClick={() => onApply(draft)} style={{ ...toolbarButtonStyle, borderColor: accent, color: accent }}>Apply filter</button>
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

function RowsView({ rows, cols, colStats, schema, sort, onSort, accent, rowH }) {
  const PAGE = 200;
  const [shown, setShown] = React.useState(PAGE);
  React.useEffect(() => setShown(PAGE), [rows]);
  const visible = rows.slice(0, shown);
  const fmtVal = (v, type, col, row) => {
    if (v == null) return <span style={{ color: 'var(--muted)' }}>null</span>;
    if (col === schema.athleteCol) return <span title={`Athlete ID: ${row.__explorerAthleteId}`}>{String(v)}</span>;
    if (type === 'double') return fmt.num(v, 3);
    if (type === 'integer') return fmt.int(v);
    if (type === 'timestamp') return fmt.date(v);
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
                const displayType = explorerColumnType(c, t, schema);
                return (
                  <th key={c} onClick={() => onSort(c)}
                    style={{ padding: '6px 12px', fontWeight: 500, textAlign: displayType === 'string' || displayType === 'timestamp' ? 'left' : 'right',
                      cursor: 'pointer', userSelect: 'none', borderBottom: '1px solid var(--border)',
                      whiteSpace: 'nowrap', position: 'sticky', top: 0, background: 'var(--bg)' }}>
                    <span style={{ display: 'inline-flex', alignItems: 'center', gap: 4 }}>
                      {explorerColumnLabel(c, schema)}
                      {isSorted && <span style={{ color: accent }}>{sort.dir === 'asc' ? '↑' : '↓'}</span>}
                    </span>
                    <div style={{ fontSize: 9, color: 'var(--muted)', fontWeight: 400, marginTop: 1, textTransform: 'lowercase' }}>{displayType}</div>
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
                    padding: '4px 12px', textAlign: explorerColumnType(c, t, schema) === 'string' || t === 'timestamp' ? 'left' : 'right',
                    whiteSpace: 'nowrap',
                  }}>
                    {fmtVal(r[c], t, c, r)}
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
