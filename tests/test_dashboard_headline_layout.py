from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")


def test_adr_headline_metrics_follow_the_general_metrics_in_one_responsive_grid():
    assert "const adrHeadlineMetrics = new Set(['vm', 'vmp', 'power']);" in COACH_SOURCE
    assert "const upperSparkTiles = sparkTiles.filter((tile) => !adrHeadlineMetrics.has(tile.metric));" in COACH_SOURCE
    assert "const adrSparkTiles = sparkTiles.filter((tile) => adrHeadlineMetrics.has(tile.metric))" in COACH_SOURCE
    assert "{renderSparkTiles(upperSparkTiles)}" in COACH_SOURCE
    assert "{renderSparkTiles(adrSparkTiles)}" in COACH_SOURCE
    assert COACH_SOURCE.count('className="headline-grid"') == 1


def test_mean_propulsive_velocity_is_split_by_focus_exercise():
    assert "'segment_time', 'average_velocity', 'vm', 'vmp', 'power'" in COACH_SOURCE
    assert "const splitByExercise = ['vm', 'vmp', 'power'].includes(s.metric);" in COACH_SOURCE
    assert "legacyName: 'Media sentadilla'" in COACH_SOURCE
    assert "legacyName: 'Sentadilla profunda'" in COACH_SOURCE
    assert "Number(r.exercise_id) === exercise.id" in COACH_SOURCE
    assert "normalizeSearchText(r.exercise) === normalizeSearchText(exercise.legacyName)" in COACH_SOURCE
    assert "s.metric === 'vmp' ? 'Mean Propulsive Vel.'" in COACH_SOURCE


def test_jump_filter_all_option_uses_visual_copy_not_schema_name():
    assert "const allTestTypeLabel = primaryMetricTable === 'jump_results_gold' ? 'All jumps'" in COACH_SOURCE
    assert "All ${testTypeCol.replace('_', ' ')}" not in COACH_SOURCE
