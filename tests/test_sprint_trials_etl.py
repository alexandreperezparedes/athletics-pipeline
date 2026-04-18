"""Tests for sprint_trials silver step transformations."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture(scope="module")
def sample_bronze_df(spark):
    data = [
        ("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"),
        ("2025/11/17 20:37:58", "0.11", "8.85", "Juan 70-71-150"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),  # duplicate
    ]
    return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])


class TestSprintTrialsSilverSteps:
    def test_cast_step_converts_split_and_finish_to_double(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        cast_step = silver_steps[0]
        result = cast_step.run(sample_bronze_df, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "Split" not in result.columns
        assert "Finish" not in result.columns

    def test_cast_step_preserves_other_columns(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        result = silver_steps[0].run(sample_bronze_df, "sprint_trials")
        assert "Date" in result.columns
        assert "Comment" in result.columns

    def test_derive_step_extracts_athlete_name(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(sample_bronze_df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        martin = df.filter("Comment = 'Martin 70-71-150'").first()
        assert martin["athlete_name"] == "Martin"

    def test_derive_step_extracts_distances(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(sample_bronze_df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        corredoira = df.filter("Comment = 'Corredoira 220-221-300'").first()
        assert corredoira["start_distance"] == 220
        assert corredoira["split_distance"] == 221
        assert corredoira["end_distance"] == 300

    def test_derive_step_handles_multi_word_name(self, spark):
        data = [("2025/11/17", "0.12", "9.43", "Jose Maria 0-30-60")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        assert df.first()["athlete_name"] == "Jose Maria"

    def test_tabla_distance_map_has_tabla_key(self):
        from src.orchestration.flows.sprint_trials.queries import TABLA_DISTANCE_MAP
        assert "tabla" in TABLA_DISTANCE_MAP
        assert TABLA_DISTANCE_MAP["tabla"] == (-20, -10, 0)

    def test_silver_steps_has_only_cast_step(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.etl.steps import CastStep
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        assert len(silver_steps) == 1
        assert isinstance(silver_steps[0], CastStep)

    def test_gold_steps_list_is_empty(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        assert SPRINT_TRIALS_STEPS["sprint_trials"]["gold"] == []

    def test_derive_step_trims_extra_whitespace_in_comment(self, spark):
        data = [("2025/11/17", "0.12", "9.43", "Martin  70-71-150")]  # double space
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        assert df.first()["athlete_name"] == "Martin"


class TestNormalizeV1Format:
    @pytest.fixture
    def v1_df(self, spark):
        data = [
            ("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"),
            ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),
            ("2025/11/17 20:28:22", "4.93", "7.69", "Saray 1-31-51"),
        ]
        return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])

    def test_extracts_athlete_name(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        martin = result.filter("athlete_name = 'Martin'").first()
        assert martin is not None

    def test_extracts_distances(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'Corredoira'").first()
        assert row["start_distance"] == 220
        assert row["split_distance"] == 221
        assert row["end_distance"] == 300

    def test_test_name_carrera_lanzada_when_start_gt_one(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'Martin'").first()
        assert row["test_name"] == "carrera lanzada"

    def test_test_name_carrera_when_start_lte_one(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'Saray'").first()
        assert row["test_name"] == "carrera"

    def test_handles_multi_word_athlete_name(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17", "0.12", "9.43", "Jose Maria 0-30-60")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_v1_format(df)
        assert result.first()["athlete_name"] == "Jose Maria"

    def test_handles_extra_whitespace_in_comment(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17", "0.12", "9.43", "Martin  70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_v1_format(df)
        assert result.first()["athlete_name"] == "Martin"

    def test_output_columns(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected


class TestSprintTrialsBronze:
    def test_bronze_delegates_to_raw_ingestor(self, tmp_path):
        """_sprint_trials_bronze returns a list (possibly empty) without raising."""
        from src.orchestration.flows.sprint_trials.etl import _sprint_trials_bronze
        raw_dir = tmp_path / "raw" / "sprint_trials"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        result = _sprint_trials_bronze(raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        assert isinstance(result, list)
