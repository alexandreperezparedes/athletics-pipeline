from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")


def test_by_type_chart_compares_latest_training_best_with_season_best():
    assert "function groupedSeasonProgress(" in COACH_SOURCE
    assert "const seasonRows = allTimeBenchmarkRows.filter" in COACH_SOURCE
    assert "const latestDay = latestDayKeyForRows(rows);" in COACH_SOURCE
    assert "const latestTrainingBest = bestMetricRow(" in COACH_SOURCE
    assert "const seasonBest = bestMetricRow(rows, lowerBetter);" in COACH_SOURCE
    assert "progress: seasonProgress(latestTrainingBest?._metric_value, seasonBest?._metric_value, lowerBetter)" in COACH_SOURCE


def test_by_type_chart_handles_lower_is_better_progress_and_renders_percentage():
    assert "function seasonProgress(latestBest, seasonBest, lowerBetter)" in COACH_SOURCE
    assert "const ratio = lowerBetter ? best / latest : latest / best;" in COACH_SOURCE
    assert "width: `${Math.min(100, g.progress)}%`" in COACH_SOURCE
    assert "{fmt.num(g.progress, 1)}%" in COACH_SOURCE
    assert "Math.abs(g.mean) / maxVal * 100" not in COACH_SOURCE


def test_by_type_chart_renders_latest_and_season_best_raw_values():
    assert "Last training best / SB" in COACH_SOURCE
    assert "{fmt.num(g.latestBest, 2)} / {fmt.num(g.seasonBest, 2)}" in COACH_SOURCE
    assert "gridTemplateColumns: '110px 1fr 108px 58px'" in COACH_SOURCE
