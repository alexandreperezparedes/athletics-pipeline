from src.etl.steps import LookupStep, RenameStep, SelectStep
from src.orchestration.ddl.tables import SILVER_TABLES
from src.orchestration.flows.rfea_ranking.queries import RFEA_RANKING_STEPS


def test_silver_starts_with_rename_step():
    silver = RFEA_RANKING_STEPS["rfea_ranking"]["silver"]
    assert isinstance(silver[0], RenameStep)


def test_silver_selects_source_backed_dimension_columns():
    silver = RFEA_RANKING_STEPS["rfea_ranking"]["silver"]
    select_step = next(step for step in silver if isinstance(step, SelectStep))

    assert "rfea_athlete_id" in select_step._columns
    assert "athlete_id" not in select_step._columns
    assert "event_key" in select_step._columns
    assert "season" in select_step._columns
    assert "style_code" in select_step._columns
    assert "style_name" in select_step._columns
    assert "main_category" in select_step._columns
    assert "category_name" in select_step._columns
    assert "gender_name" in select_step._columns
    assert "sector_name" in select_step._columns
    assert "event_variant" in select_step._columns


def test_silver_selects_filter_derived_dimension_columns():
    silver = RFEA_RANKING_STEPS["rfea_ranking"]["silver"]
    select_step = next(step for step in silver if isinstance(step, SelectStep))

    assert "event_key" in select_step._columns
    assert "event_variant" in select_step._columns
    assert "season" in select_step._columns
    assert "style_code" in select_step._columns
    assert "style_name" in select_step._columns
    assert "main_category" in select_step._columns
    assert "master_category" in select_step._columns
    assert "category_key" in select_step._columns
    assert "category_name" in select_step._columns
    assert "gender_key" in select_step._columns
    assert "gender_name" in select_step._columns
    assert "sector_key" in select_step._columns
    assert "sector_name" in select_step._columns


def test_gold_selects_canonical_athlete_id():
    gold = RFEA_RANKING_STEPS["rfea_ranking"]["gold"]
    select_step = next(step for step in gold if isinstance(step, SelectStep))

    assert "athlete_id" in select_step._columns


def test_gold_performs_canonical_athlete_lookup():
    gold = RFEA_RANKING_STEPS["rfea_ranking"]["gold"]
    lookup_step = next(step for step in gold if isinstance(step, LookupStep))

    assert lookup_step._target == "silver.athletes"
    assert lookup_step._left_on == "athlete_name"
    assert lookup_step._right_on == "alias_normalized"
    assert lookup_step._attach == ["athlete_id"]


def test_gold_lookup_keeps_unmatched_rows_without_warnings():
    gold = RFEA_RANKING_STEPS["rfea_ranking"]["gold"]
    lookup_step = next(step for step in gold if isinstance(step, LookupStep))

    assert lookup_step._on_miss == "null"


def test_silver_has_no_canonical_athlete_lookup_or_column():
    silver = RFEA_RANKING_STEPS["rfea_ranking"]["silver"]

    assert not any(isinstance(step, LookupStep) for step in silver)
    assert "\n        athlete_id" not in SILVER_TABLES["silver.rfea_ranking"]
