from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")
LIB_SOURCE = Path("website/lib.jsx").read_text(encoding="utf-8")


def test_sprint_trials_use_a_dedicated_three_time_chart():
    assert "const showSprintTimesChart = isSprint && metric === 'finish_time';" in COACH_SOURCE
    assert "showSprintTimesChart ? 'Sprint Times'" in COACH_SOURCE
    assert "<SprintTimesTrendChart" in COACH_SOURCE
    assert "const metrics = [" in LIB_SOURCE
    assert "{ key: 'finish_time', label: 'Finish', unit: 's'" in LIB_SOURCE
    assert "{ key: 'split_time', label: 'Split 1', unit: 's'" in LIB_SOURCE
    assert "{ key: 'second_split_time', label: 'Split 2', unit: 's'" in LIB_SOURCE


def test_sprint_time_chart_uses_one_shared_seconds_axis():
    sprint_chart = LIB_SOURCE[
        LIB_SOURCE.index("function SprintTimesTrendChart"):
        LIB_SOURCE.index("function MultiMetricTrendChart")
    ]
    assert "const timeValues = usableRows.flatMap" in sprint_chart
    assert "const timeY = (value)" in sprint_chart
    assert "const timeTicks = steppedTicks(0, timeHi, timeStep);" in sprint_chart
    assert "rightAxisW" not in sprint_chart
    assert ">s</text>" in sprint_chart


def test_sprint_hover_contains_all_times_and_finish_comparisons():
    sprint_chart = LIB_SOURCE[
        LIB_SOURCE.index("function SprintTimesTrendChart"):
        LIB_SOURCE.index("function MultiMetricTrendChart")
    ]
    assert "...metrics.map((metric) =>" in sprint_chart
    assert "comparisonGap(hoveredPoint.finish_time, value, true)" in sprint_chart
    assert "${benchmark.label} (Finish): ${benchmark.comparison.text}" in sprint_chart


def test_sprint_chart_removes_conflicting_metric_and_segment_selectors():
    assert "const [segmentMode, setSegmentMode]" not in COACH_SOURCE
    assert "{!showSprintTimesChart && (" in COACH_SOURCE


def test_finish_velocity_remains_a_valid_sprint_metric():
    assert "if (isSprint) return ['finish_time'];" not in COACH_SOURCE
    assert "'finish_time', 'split_time', 'second_split_time', 'velocity_split', 'velocity_finish'" in COACH_SOURCE


def test_second_split_time_has_a_formatted_metric_selector_label():
    assert "second_split_time: 'Second split time (s)'" in LIB_SOURCE
