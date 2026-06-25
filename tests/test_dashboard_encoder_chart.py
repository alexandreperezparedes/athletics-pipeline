from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")
LIB_SOURCE = Path("website/lib.jsx").read_text(encoding="utf-8")


def test_encoder_chart_defaults_to_sequence_scale():
    assert "const [xScaleMode, setXScaleMode] = React.useState('sequence');" in COACH_SOURCE


def test_mean_propulsive_velocity_opens_the_encoder_combined_chart():
    assert "['vm', 'vmp', 'vmax', 'fatigue'].includes(metric)" in COACH_SOURCE
    assert "'Velocity + Fatigue'" not in COACH_SOURCE
    assert "'Encoder Velocity + Fatigue'" in COACH_SOURCE


def test_mean_propulsive_velocity_is_drawn_and_included_in_hover():
    assert "{ key: 'vmp', label: 'MPV', unit: 'm/s'" in LIB_SOURCE
    assert "[row.vm, row.vmp, row.vmax]" in LIB_SOURCE
    assert "const metricDetailY = 38 + metrics.length * 17;" in LIB_SOURCE


def test_velocity_axis_uses_readable_fixed_steps():
    assert "const velocityStep = velocityMax <= 1.6 ? 0.2 : 0.25;" in LIB_SOURCE
    assert "const velocityTicks = steppedTicks(velocityLo, velocityHi, velocityStep);" in LIB_SOURCE


def test_encoder_hover_uses_compact_labels_and_puts_set_rep_by_date():
    assert "const compactComparisonMetric = compactMetricLabel(comparisonMetric);" in LIB_SOURCE
    assert "{fmtChartDate(hoveredPoint._metric_time)}{hoveredPoint.set_rep_label ? ` | ${hoveredPoint.set_rep_label}` : ''}" in LIB_SOURCE
    assert "[hoveredPoint.exercise, hoveredPoint.load != null" in LIB_SOURCE
    assert "hoveredPoint.set_rep_label].filter(Boolean)" not in LIB_SOURCE
    assert "benchmark.label} ({compactComparisonMetric})" in LIB_SOURCE


def test_encoder_fatigue_axis_is_fixed_zero_to_one_hundred_and_aligned_to_velocity_grid():
    assert "const fatigueSegments = Math.max(1, velocityTicks.length - 1);" in LIB_SOURCE
    assert "const fatigueLo = 0;" in LIB_SOURCE
    assert "const fatigueHi = 100;" in LIB_SOURCE
    assert "const fatigueTicks = Array.from({ length: fatigueSegments + 1 }, (_, i) => fatigueLo + (i / fatigueSegments) * fatigueHi);" in LIB_SOURCE
    assert "y={velocityY(velocityTicks[i]) + 3}" in LIB_SOURCE


def test_benchmark_labels_are_compact_and_readable():
    assert "label: 'G. Best'" in COACH_SOURCE
    assert "label: 'PB'" in COACH_SOURCE
    assert "label: 'SB'" in COACH_SOURCE
    assert "label: 'Tr. Best'" in COACH_SOURCE


def test_encoder_tooltip_fits_its_visible_content():
    assert "const tooltipLines = hoveredPoint ? [" in LIB_SOURCE
    assert "multiMetricTooltip(pointX(hoveredPoint), contentW, height, tooltipLines, tooltipComparisons.length)" in LIB_SOURCE
    assert "const longestLine = Math.max(...lines.map((line) => String(line || '').length), 0);" in LIB_SOURCE
    assert "const width = Math.min(280, Math.max(150, longestLine * 6 + 34));" in LIB_SOURCE
    assert "const heightBox = 130 + comparisonCount * 14;" in LIB_SOURCE
    assert "const width = 280;" not in LIB_SOURCE


def test_power_chart_uses_rationalized_power_scale_and_aligned_load_axis():
    assert "const showPowerLoadChart = isEncoder && metric === 'power';" in COACH_SOURCE
    assert "<PowerLoadTrendChart" in COACH_SOURCE
    assert "const powerStep = niceAxisStep(powerMax / 5);" in LIB_SOURCE
    assert "const loadSegments = Math.max(1, powerTicks.length - 1);" in LIB_SOURCE
    assert "y={powerY(powerTicks[i]) + 3}" in LIB_SOURCE


def test_power_hover_includes_load_and_raw_one_rm():
    assert "Load: ${hoveredPoint.load == null ? '-' : `${fmt.num(hoveredPoint.load, 1)} kg`}" in LIB_SOURCE
    assert "1RM: ${hoveredPoint.one_rm == null ? '-' : `${fmt.num(hoveredPoint.one_rm, 1)} kg`}" in LIB_SOURCE
    assert "pct_1rm" not in LIB_SOURCE[LIB_SOURCE.index("function PowerLoadTrendChart"):LIB_SOURCE.index("function chartTooltip")]


def test_power_secondary_kg_axis_includes_load_and_one_rm_series():
    assert "const kgValues = usableRows.flatMap((row) => [row.load, row.one_rm])" in LIB_SOURCE
    assert "const oneRmRows = usableRows.filter((row) => row.one_rm != null);" in LIB_SOURCE
    assert "const oneRmPath = oneRmRows.map" in LIB_SOURCE
    assert "<path d={oneRmPath}" in LIB_SOURCE
    assert "['1RM', '#d946ef']" in LIB_SOURCE


def test_power_secondary_kg_axis_fits_visible_data_with_standard_aligned_steps():
    assert "const kgValues = usableRows.flatMap((row) => [row.load, row.one_rm])" in LIB_SOURCE
    assert "const kgStep = niceAxisStep((kgPaddedHi - kgPaddedLo) / loadSegments);" in LIB_SOURCE
    assert "const kgCandidateLo = Math.max(0, Math.floor(kgPaddedLo / kgStep) * kgStep);" in LIB_SOURCE
    assert "const kgHi = kgLo + kgStep * loadSegments;" in LIB_SOURCE
    assert "const kgTicks = steppedTicks(kgLo, kgHi, kgStep);" in LIB_SOURCE
    assert "((Number(value) - kgLo) / (kgHi - kgLo)) * h" in LIB_SOURCE
    assert "const kgTicks = steppedTicks(0, kgHi, kgStep);" not in LIB_SOURCE
