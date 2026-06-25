from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")
DASHBOARD_HTML = Path("website/Athletics Dashboard.html").read_text(encoding="utf-8")


def test_consistency_chart_uses_latest_daily_bests_against_season_best():
    assert "function recentTrainingConsistency(rows, lowerBetter, limit = 10)" in COACH_SOURCE
    assert "const seasonBest = bestMetricRow(rows, lowerBetter);" in COACH_SOURCE
    assert "const dailyBest = bestMetricRow(dayRows, lowerBetter);" in COACH_SOURCE
    assert "progress: seasonProgress(dailyBest?._metric_value, seasonBest?._metric_value, lowerBetter)" in COACH_SOURCE
    assert ".slice(-limit)" in COACH_SOURCE


def test_consistency_chart_replaces_distribution_and_shows_performance_zones():
    assert "Recent training consistency" in COACH_SOURCE
    assert "function TrainingConsistencyChart(" in COACH_SOURCE
    assert "95-100% SB" in COACH_SOURCE
    assert "90-95% SB" in COACH_SOURCE
    assert "&lt;90% SB" in COACH_SOURCE
    assert "<Histogram values={values}" not in COACH_SOURCE
    assert "function ResponsiveTrainingConsistencyChart(" in COACH_SOURCE
    assert "const [width, setWidth] = React.useState(0);" in COACH_SOURCE
    assert "<TrainingConsistencyChart points={points} width={width}" in COACH_SOURCE
    assert 'preserveAspectRatio="none"' not in COACH_SOURCE


def test_consistency_chart_scale_includes_red_values_below_eighty_percent():
    assert "const minProgress = Math.min(...points.map((point) => point.progress));" in COACH_SOURCE
    assert "const scaleMin = Math.min(80, Math.floor(minProgress / 5) * 5);" in COACH_SOURCE
    assert "Math.max(scaleMin, progress)" in COACH_SOURCE
    assert "Math.max(80, progress)" not in COACH_SOURCE


def test_consistency_chart_shows_raw_values_and_summary_statistics():
    assert "Raw value / SB" in COACH_SOURCE
    assert "Latest" in COACH_SOURCE
    assert "Average" in COACH_SOURCE
    assert "Variation" in COACH_SOURCE
    assert "fmt.num(point.value, 2)" in COACH_SOURCE
    assert "fmt.num(point.seasonBest, 2)" in COACH_SOURCE
    assert "consistencyProgress.length > 1 ? `${fmt.num(stats.std(consistencyProgress), 1)}%` : '-'" in COACH_SOURCE


def test_consistency_chart_shows_direction_aware_recent_improvement():
    assert "function trainingImprovement(points, periodsAgo, lowerBetter)" in COACH_SOURCE
    assert "const consistencyHistory = React.useMemo(() => {" in COACH_SOURCE
    assert "return recentTrainingConsistency(seasonRows, lower, 11);" in COACH_SOURCE
    assert "const consistency = consistencyHistory.slice(-10);" in COACH_SOURCE
    assert "const improvementComparisons = [1, 2, 3, 5, 10]" in COACH_SOURCE
    assert ".filter((comparison) => comparison.improvement);" in COACH_SOURCE
    assert "Vs previous" in COACH_SOURCE
    assert "Vs ${comparison.periodsAgo} Tr. ago" in COACH_SOURCE
    assert "gridTemplateColumns: 'repeat(auto-fit, minmax(90px, 1fr))'" in COACH_SOURCE
    assert "lowerBetter ? (previous - latest) / previous : (latest - previous) / previous" in COACH_SOURCE
    assert "improvementColor(comparison.improvement)" in COACH_SOURCE


def test_sprint_consistency_uses_splits_from_each_days_best_finish_trial():
    assert "function sprintTimesConsistency(rows, limit = 11)" in COACH_SOURCE
    assert "const seasonBestTrial = bestMetricRow(rows, true);" in COACH_SOURCE
    assert "const dailyBestTrial = bestMetricRow(dayRows, true);" in COACH_SOURCE
    assert "value: dailyBestTrial?.[definition.key] ?? null" in COACH_SOURCE
    assert "seasonBest: seasonBestTrial?.[definition.key] ?? null" in COACH_SOURCE
    assert "const sprintConsistencySeries = showSprintTimesChart" in COACH_SOURCE
    assert "<SprintTimesConsistency series={sprintConsistencySeries}" in COACH_SOURCE
    assert "Finish" in COACH_SOURCE
    assert "Split 1" in COACH_SOURCE
    assert "Split 2" in COACH_SOURCE


def test_recent_sessions_shows_latest_ten_records():
    assert "// Recent sessions (last 10 across all tables for this athlete)" in COACH_SOURCE
    assert ".slice(0, 10);" in COACH_SOURCE
    assert "Last 10 records across all tables" in COACH_SOURCE


def test_consistency_and_test_comparison_stack_on_narrow_screens():
    assert 'className="training-comparison-grid"' in COACH_SOURCE
    assert 'className="test-comparison-columns"' in COACH_SOURCE
    assert "@container app-view (max-width: 900px)" in DASHBOARD_HTML
    assert ".training-comparison-grid { grid-template-columns: 1fr !important; }" in DASHBOARD_HTML
    assert "@container app-view (max-width: 600px)" in DASHBOARD_HTML


def test_sprint_comparison_can_group_by_exact_distance_interval():
    assert "const [comparisonGroup, setComparisonGroup] = React.useState('test');" in COACH_SOURCE
    assert "function sprintDistanceGroupKey(row)" in COACH_SOURCE
    assert "if (row?.start_distance == null || row?.end_distance == null) return null;" in COACH_SOURCE
    assert "if (!Number.isFinite(start) || !Number.isFinite(end)) return null;" in COACH_SOURCE
    assert "return `${formatDistance(start)} → ${formatDistance(end)} m`;" in COACH_SOURCE
    assert "comparisonGroup === 'distance'" in COACH_SOURCE
    assert ">Test name</button>" in COACH_SOURCE
    assert ">Distance</button>" in COACH_SOURCE
    assert "groupedSeasonProgress(seasonRows, groupKeyForRow" in COACH_SOURCE


def test_group_comparison_labels_best_result_from_last_training():
    assert "| last training best / SB" in COACH_SOURCE
    assert ">Last training best / SB</span>" in COACH_SOURCE
    assert "title={`Last training best ${fmt.date(g.latestDay)}:" in COACH_SOURCE
