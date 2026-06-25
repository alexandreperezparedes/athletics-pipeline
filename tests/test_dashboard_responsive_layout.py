from pathlib import Path


HTML = Path("website/Athletics Dashboard.html").read_text(encoding="utf-8")
COACH = Path("website/coach.jsx").read_text(encoding="utf-8")
EXPLORER = Path("website/explorer.jsx").read_text(encoding="utf-8")
LIB = Path("website/lib.jsx").read_text(encoding="utf-8")


def test_page_uses_component_level_responsive_layout():
    assert "container-type: inline-size;" in HTML
    assert ".app-view" in HTML
    assert "overflow-x: hidden;" in HTML
    assert "@container app-view (max-width: 900px)" in HTML


def test_dashboard_shell_cache_busts_coach_jsx_for_ui_changes():
    assert 'src="coach.jsx?v=coach-ui-20260622-distance"' in HTML


def test_explorer_is_landscape_first_on_mobile():
    assert 'className="explorer-portrait-gate"' in EXPLORER
    assert "Rotate your phone" in EXPLORER
    assert "@media (max-width: 600px) and (orientation: portrait)" in HTML
    assert ".explorer-portrait-gate { display: flex; }" in HTML
    assert ".explorer-content { display: none !important; }" in HTML


def test_coach_reflows_for_shared_and_landscape_mobile_views():
    for class_name in (
        "coach-dashboard",
        "coach-header",
        "coach-scroll",
        "coach-inner",
        "trend-toolbar",
        "trend-layout",
        "trend-stats",
        "recent-sessions",
        "data-quality-row",
    ):
        assert f'className="{class_name}"' in COACH
    assert ".trend-layout { grid-template-columns: 1fr !important; }" in HTML
    assert ".trend-stats {" in HTML


def test_data_quality_rows_stack_cleanly_on_mobile():
    for class_name in (
        "data-quality-source",
        "data-quality-metric",
        "data-quality-bar",
        "data-quality-value",
    ):
        assert f'className="{class_name}"' in COACH
    assert ".data-quality-row {" in HTML
    assert "grid-template-columns: minmax(0, 1fr) auto !important;" in HTML
    assert ".data-quality-metric { grid-column: 1 / -1;" in HTML
    assert ".data-quality-bar { grid-column: 1 / -1;" in HTML


def test_explorer_remains_usable_in_portrait():
    for class_name in (
        "explorer-dashboard",
        "explorer-sidebar",
        "explorer-main",
        "explorer-header",
        "explorer-filter-bar",
    ):
        assert f'className="{class_name}"' in EXPLORER
    assert ".explorer-dashboard { flex-direction: column; }" in HTML
    assert ".explorer-sidebar {" in HTML


def test_explorer_has_a_focused_table_playground_toolbar():
    for text in (
        'placeholder="Search rows',
        "Columns",
        "Reset view",
        "visibleCols",
        "searchQuery",
        "DATASET_META",
    ):
        assert text in EXPLORER


def test_explorer_filters_are_searchable_staged_and_editable():
    for text in (
        'placeholder="Find a column',
        'placeholder="Find a value',
        "Apply filter",
        "Cancel",
        "onOpenChange(c.col)",
        "draft",
    ):
        assert text in EXPLORER


def test_explorer_closes_open_popovers_when_clicking_outside():
    for text in (
        "toolbarRef",
        "document.addEventListener('pointerdown'",
        "setColumnsOpen(false)",
        "setFilterOpen(null)",
    ):
        assert text in EXPLORER


def test_explorer_uses_enter_for_the_single_match_in_each_filter_search():
    for text in (
        "handleSingleMatchEnter",
        "onKeyDown={(e) => handleSingleMatchEnter(e, matching, ([col]) => toggle(col))}",
        "onKeyDown={(e) => handleSingleMatchEnter(e, matchingColumns, ([col]) => onOpenChange(col))}",
        "onKeyDown={(e) => handleSingleMatchEnter(e, matching, toggleValue)}",
    ):
        assert text in EXPLORER
    assert "onKeyUp=" not in EXPLORER
    assert EXPLORER.count('autoComplete="off"') >= 3


def test_explorer_presents_athlete_names_instead_of_ids():
    for text in (
        "projectExplorerRows",
        "explorerColumnLabel",
        "explorerColumnType",
        "__explorerAthleteId",
        "Athlete ID:",
        "full_name",
    ):
        assert text in EXPLORER


def test_explorer_and_coach_share_accent_insensitive_search():
    assert "function normalizeSearchText(value)" in LIB
    assert "function normalizeSearchText(value)" not in COACH
    assert "normalizeSearchText(searchQuery)" in EXPLORER
    assert "normalizeSearchText(r[col]).includes(query)" in EXPLORER
    assert "normalizeSearchText(explorerColumnLabel(c, schema))" in EXPLORER
    assert "normalizeSearchText(v).includes(normalizeSearchText(valueQuery))" in EXPLORER


def test_sprint_trials_date_is_exposed_as_timestamp():
    assert "['date', 'timestamp']" in LIB


def test_explorer_timestamp_filters_offer_exact_date_and_date_range_calendars():
    for text in (
        "explorerDateKey",
        "f.type === 'date'",
        "type === 'timestamp'",
        "FlatpickrDateInput",
        "mode=\"single\"",
        "mode=\"range\"",
        "Exact date",
        "Date range",
        "setDateMode",
    ):
        assert text in EXPLORER


def test_explorer_date_filters_use_pinned_flatpickr_with_platform_styling():
    assert "flatpickr@4.6.13/dist/flatpickr.min.css" in HTML
    assert "flatpickr@4.6.13/dist/flatpickr.min.js" in HTML
    assert ".flatpickr-calendar" in HTML
    assert "--flatpickr-accent" in HTML
    assert "window.flatpickr" in EXPLORER
    assert "datePopoverStyle" in EXPLORER
    assert "overflow: 'visible'" in EXPLORER
    assert "type=\"date\"" not in EXPLORER
    assert ".showPicker()" not in EXPLORER
    assert "Pick date" not in EXPLORER


def test_explorer_flatpickr_keeps_year_visible_and_opens_below_clicked_input():
    assert "static: true" in EXPLORER
    assert "appendTo: rootRef.current" not in EXPLORER
    assert 'className="explorer-date-field"' in EXPLORER
    assert ".explorer-date-input .explorer-date-field" in HTML
    assert ".explorer-date-input .flatpickr-wrapper::after" in HTML
    assert ".explorer-date-input .flatpickr-current-month {" in HTML
    assert "left: 32px;" in HTML
    assert "width: calc(100% - 64px);" in HTML
    assert ".explorer-date-input .flatpickr-current-month .numInputWrapper" in HTML
    assert "width: 52px;" in HTML
    assert "width: 16px;" not in HTML
    assert ".explorer-date-input input {" not in HTML


def test_explorer_flatpickr_closes_after_complete_selection():
    assert "const selectionComplete = mode === 'single' ? selected.length === 1 : selected.length === 2;" in EXPLORER
    assert "if (selectionComplete) picker.close();" in EXPLORER


def test_explorer_date_filters_apply_on_enter():
    for text in (
        "applyCompleteDateFilter",
        "applySelectedDateFilter",
        "syncTypedValue",
        "onEnter",
        "onKeyDown={handleKeyDown}",
        "onKeyDown={applySelectedDateFilter}",
    ):
        assert text in EXPLORER


def test_view_switcher_colors_the_active_option_full_border():
    assert "zIndex: view === name ? 1 : 0" in HTML
    assert "marginLeft: -1" in HTML
    assert "borderLeft: 'none'" not in HTML
