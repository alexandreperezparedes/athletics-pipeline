from pathlib import Path

from src.orchestration.flows.rfea_ranking.queries import RFEA_RANKING_STEPS


ROOT = Path(__file__).parents[1]


def test_rfea_silver_casts_fetched_at_to_timestamp():
    casts = [
        spec
        for step in RFEA_RANKING_STEPS["rfea_ranking"]["silver"]
        for spec in getattr(step, "_specs", [])
    ]

    assert any(
        spec.source == "fetched_at" and spec.dtype == "timestamp"
        for spec in casts
    )


def test_silver_writers_do_not_stamp_updated_at_as_string_literals():
    writer_paths = [
        "src/orchestration/flows/adr/etl.py",
        "src/orchestration/flows/athletes/etl.py",
        "src/orchestration/flows/sprint_trials/etl.py",
        "src/orchestration/flows/rfea_ranking/etl.py",
        "src/orchestration/flows/chronojump/etl.py",
    ]

    for relative_path in writer_paths:
        source = (ROOT / relative_path).read_text(encoding="utf-8")
        assert 'sf.lit(datetime.now().isoformat())' not in source
        assert 'sf.lit(updated_at)' not in source
