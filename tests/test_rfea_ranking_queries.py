from src.etl.steps import RenameStep
from src.orchestration.flows.rfea_ranking.queries import RFEA_RANKING_STEPS


def test_silver_starts_with_rename_step():
    silver = RFEA_RANKING_STEPS["rfea_ranking"]["silver"]
    assert isinstance(silver[0], RenameStep)
