from pathlib import Path


COACH_SOURCE = Path("website/coach.jsx").read_text(encoding="utf-8")
LIB_SOURCE = Path("website/lib.jsx").read_text(encoding="utf-8")


def test_sprint_analysis_uses_segment_metrics():
    for metric in (
        "segment_time",
        "average_velocity",
        "acceleration_from_rest",
        "velocity_gain_previous",
        "velocity_gain_previous_pct",
        "velocity_gain_prior_average",
    ):
        assert f"'{metric}'" in COACH_SOURCE
    assert "velocity_finish" not in COACH_SOURCE
    assert "velocity_average" not in COACH_SOURCE


def test_sprint_comparability_filters_distance_type_and_protocol():
    assert "primaryMetricTable === 'sprint_segments_gold'" in COACH_SOURCE
    assert "r.segment_distance" in COACH_SOURCE
    assert "sprintScope" in COACH_SOURCE
    assert "r.is_full_trial" in COACH_SOURCE
    assert '>Full tests</option>' in COACH_SOURCE
    assert '>Segments</option>' in COACH_SOURCE
    assert "segmentType" in COACH_SOURCE
    assert "r.segment_type" in COACH_SOURCE
    assert '>Standing</option>' in COACH_SOURCE
    assert '>Flying</option>' in COACH_SOURCE
    assert "test_name" in COACH_SOURCE


def test_sprint_segment_schema_exposes_joined_context_and_metrics():
    schema = LIB_SOURCE.split("  sprint_segments_gold: {", 1)[1].split(
        "  adr_encoder_gold: {", 1
    )[0]
    for column in (
        "['date', 'timestamp']",
        "['test_name', 'string']",
        "['segment_type', 'string']",
        "['segment_distance', 'double']",
        "['average_velocity', 'double']",
    ):
        assert column in schema


def test_sprint_tooltips_show_start_and_end_distance():
    assert "formatSprintDistanceRange" in LIB_SOURCE
    assert "row?.start_distance == null || row?.end_distance == null" in LIB_SOURCE
    assert "start_distance" in LIB_SOURCE
    assert "end_distance" in LIB_SOURCE
    assert "Distance:" in LIB_SOURCE
