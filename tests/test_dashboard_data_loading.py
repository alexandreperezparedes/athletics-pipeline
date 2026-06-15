from pathlib import Path


LIB_SOURCE = (Path(__file__).parent.parent / "website" / "lib.jsx").read_text(encoding="utf-8")


def test_dashboard_json_loads_bypass_browser_cache():
    assert "const JSON_FETCH_OPTIONS = { cache: 'no-store' };" in LIB_SOURCE
    assert "fetch(path, JSON_FETCH_OPTIONS)" in LIB_SOURCE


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
