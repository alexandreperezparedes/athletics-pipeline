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
    assert "'finish_time', 'velocity_finish', 'vm', 'vmp', 'power'" in COACH_SOURCE
    assert "const splitByExercise = ['vm', 'vmp', 'power'].includes(s.metric);" in COACH_SOURCE
    assert "s.metric === 'vmp' ? 'Mean Propulsive Vel.'" in COACH_SOURCE
