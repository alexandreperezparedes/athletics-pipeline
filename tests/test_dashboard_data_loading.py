from pathlib import Path


LIB_SOURCE = (Path(__file__).parent.parent / "website" / "lib.jsx").read_text(encoding="utf-8")
COACH_SOURCE = (Path(__file__).parent.parent / "website" / "coach.jsx").read_text(encoding="utf-8")
DASHBOARD_SOURCE = (
    Path(__file__).parent.parent / "website" / "Athletics Dashboard.html"
).read_text(encoding="utf-8")


def test_dashboard_json_loads_bypass_browser_cache():
    assert "const JSON_FETCH_OPTIONS = { cache: 'no-store' };" in LIB_SOURCE
    assert "fetch(path, JSON_FETCH_OPTIONS)" in LIB_SOURCE


def test_dashboard_loads_and_joins_sprint_trials_and_segments():
    assert "loadJson('./data/sprint_trials.json')" in LIB_SOURCE
    assert "loadOptionalJson('./data/sprint_segments.json')" in LIB_SOURCE
    assert "sprintTrialsById" in LIB_SOURCE
    assert "sprint_trials_gold: sprintTrials" in LIB_SOURCE
    assert "sprint_segments_gold: resolvedSprintSegments" in LIB_SOURCE


def test_dashboard_loads_one_canonical_jump_dataset():
    assert "loadOptionalJson('./data/jump_results.json')" in LIB_SOURCE
    assert "loadOptionalJson('./data/jump_types.json')" in LIB_SOURCE
    assert "jump_results_gold: jumpResults" in LIB_SOURCE
    assert "jump_types_gold: jumpTypes" in LIB_SOURCE
    assert "['jump_type_id', 'integer']" in LIB_SOURCE
    assert "adr_jumping_gold: jumping" not in LIB_SOURCE
    assert "chronojump_jump_results_gold: chronojumpRows" not in LIB_SOURCE


def test_dashboard_keeps_jump_type_descriptions_out_of_fact_metadata():
    jump_results_schema = LIB_SOURCE.split("  jump_results_gold: {", 1)[1].split("  jump_types_gold: {", 1)[0]
    assert "['jump_type_id', 'integer']" in jump_results_schema
    assert "['jump_type', 'string']" not in jump_results_schema
    assert "['variant', 'string']" not in jump_results_schema


def test_dashboard_resolves_jump_type_name_from_dimension():
    assert "jumpTypesById" in LIB_SOURCE
    coach_source = (Path(__file__).parent.parent / "website" / "coach.jsx").read_text(encoding="utf-8")
    assert "_jump_type_name" in coach_source
    assert "data.jumpTypesById[row.jump_type_id]?.name" in coach_source


def test_dashboard_resolves_encoder_exercise_name_from_dimension():
    assert "loadJson('./data/exercises.json')" in LIB_SOURCE
    assert "exercisesById" in LIB_SOURCE
    assert "exercise: exercisesById[row.exercise_id]?.name || row.exercise || 'Unknown'" in LIB_SOURCE
    assert "exercises_gold: exercises" in LIB_SOURCE


def test_dashboard_encoder_schema_matches_canonical_gold_table():
    encoder_schema = LIB_SOURCE.split("  adr_encoder_gold: {", 1)[1].split("  jump_results_gold: {", 1)[0]
    assert "['set', 'integer']" not in encoder_schema
    assert "['rep', 'integer']" not in encoder_schema
    assert "['exercise_id', 'integer']" in encoder_schema
    assert "['athlete_id', 'integer']" in encoder_schema
    assert "['exercise', 'string']" in encoder_schema


def test_dashboard_exposes_exercises_dimension_in_explorer():
    assert "exercises_gold: {" in LIB_SOURCE
    explorer_source = (Path(__file__).parent.parent / "website" / "explorer.jsx").read_text(encoding="utf-8")
    assert "exercises_gold: { label: 'Exercises'" in explorer_source


def test_dashboard_exposes_jump_types_dimension_with_clean_explorer_label():
    explorer_source = (Path(__file__).parent.parent / "website" / "explorer.jsx").read_text(encoding="utf-8")
    assert "jump_types_gold: { label: 'Jump types'" in explorer_source


def test_dashboard_uses_source_neutral_jump_height_label():
    assert "jump_height_cm: 'Jump height (cm)'" in LIB_SOURCE
    assert "Chronojump height" not in LIB_SOURCE


def test_recent_sessions_skip_tables_without_key_metrics():
    assert "if (!schema?.timeCol || !schema.keyMetrics.length) return;" in COACH_SOURCE


def test_dashboard_cache_busts_current_coach_source():
    assert 'src="lib.jsx?v=coach-ui-20260622"' in DASHBOARD_SOURCE
    assert 'src="coach.jsx?v=coach-ui-20260622-distance"' in DASHBOARD_SOURCE
