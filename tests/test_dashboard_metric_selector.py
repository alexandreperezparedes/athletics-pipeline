from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")


def test_metric_selector_uses_logical_source_groups():
    assert "const METRIC_GROUPS = {" in COACH_SOURCE
    assert "sprint: [" in COACH_SOURCE
    assert "encoder: [" in COACH_SOURCE
    assert "jumping: [" in COACH_SOURCE
    assert "function metricGroupFor(metric)" in COACH_SOURCE
    assert "const activeMetricGroup = metricGroupFor(metric);" in COACH_SOURCE


def test_jump_metric_group_uses_canonical_jump_results():
    assert "jump_results_gold: 'Jump results'" in COACH_SOURCE
    assert "function athleteHasMetric(data, athleteNumericId, candidate)" in COACH_SOURCE
    assert "metricSourcesFor(candidate)" in COACH_SOURCE
    assert "reactive_strength_index" not in COACH_SOURCE


def test_metric_selector_hides_metrics_without_values_for_selected_athlete():
    assert "METRIC_GROUPS[activeMetricGroup].filter((candidate) =>" in COACH_SOURCE
    assert "athleteHasMetric(data, athleteNumericId, candidate)" in COACH_SOURCE
    assert "if (!metricOptions.includes(metric)) {" in COACH_SOURCE
    assert "setMetric(metricOptions.includes(canonical) ? canonical : metricOptions[0] || firstAvailableMetric || 'average_velocity');" in COACH_SOURCE


def test_metric_source_lookup_includes_non_key_schema_metrics():
    assert ".filter(([, schema]) => schema.cols.some(([column]) => column === metric))" in COACH_SOURCE


def test_metric_selector_falls_back_when_current_group_has_no_athlete_data():
    assert "const firstAvailableMetric = Object.values(METRIC_GROUPS)" in COACH_SOURCE
    assert "metricOptions[0] || firstAvailableMetric || 'average_velocity'" in COACH_SOURCE
