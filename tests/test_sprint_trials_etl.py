"""Tests for sprint_trials silver step transformations."""
import logging
import sys
from pathlib import Path

import pytest
import pyspark.sql.functions as sf
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture(scope="module")
def sample_bronze_df(spark):
    data = [
        ("2025/11/17 20:40:06", "0.12", "9.43", "AthleteA 70-71-150"),
        ("2025/11/17 20:37:58", "0.11", "8.85", "AthleteB 70-71-150"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "AthleteC 220-221-300"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "AthleteC 220-221-300"),  # duplicate
    ]
    return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])


class TestSprintTrialsSilverSteps:
    def test_silver_steps_rename_and_cast(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        normalized = _normalize_v1_format(sample_bronze_df)
        result = normalized
        for step in SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]:
            result = step.run(result, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "Split" not in result.columns
        assert "Finish" not in result.columns
        assert "date" in result.columns
        assert "Date" not in result.columns

    def test_silver_steps_preserve_other_columns(self, spark):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17 20:40:06", "0.12", "9.43", "AthleteA 70-71-150")]
        raw = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        normalized = _normalize_v1_format(raw)
        result = normalized
        for step in SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]:
            result = step.run(result, "sprint_trials")
        assert "date" in result.columns
        assert "athlete_name" in result.columns
        assert "test_name" in result.columns
        assert "start_distance" in result.columns

    def test_tabla_distance_map_has_tabla_key(self):
        from src.orchestration.flows.sprint_trials.queries import DISTANCE_MAP
        assert "tabla" in DISTANCE_MAP
        assert DISTANCE_MAP["tabla"] == (-20, -10, 0)

    def test_silver_steps_structure(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.etl.steps import RenameStep, CastStep, SelectStep
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        assert len(silver_steps) == 3
        assert isinstance(silver_steps[0], RenameStep)
        assert isinstance(silver_steps[1], CastStep)
        assert isinstance(silver_steps[2], SelectStep)

    def test_gold_steps_prepare_lookup_types_name_and_projection(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.etl.steps import CastStep, DeriveStep, LookupStep, SelectStep

        gold_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]

        assert len(gold_steps) == 4
        assert isinstance(gold_steps[0], LookupStep)
        assert isinstance(gold_steps[1], CastStep)
        assert isinstance(gold_steps[2], DeriveStep)
        assert isinstance(gold_steps[3], SelectStep)

    def test_gold_steps_cast_and_canonicalize_builder_input(self, spark):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS

        df = spark.createDataFrame(
            [("101", "2025-11-17 20:40:06", "4", "7", " cARRERA ", "0", "30", "60")],
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )
        result = df
        for step in SPRINT_TRIALS_STEPS["sprint_trials"]["gold"][1:]:
            result = step.run(result, "sprint_trials")

        row = result.first()
        assert row["athlete_id"] == 101
        assert row["test_name"] == "Carrera"
        assert result.schema["date"].dataType.simpleString() == "timestamp"
        assert result.schema["start_distance"].dataType.simpleString() == "double"


class TestNormalizeV1Format:
    @pytest.fixture
    def v1_df(self, spark):
        data = [
            ("2025/11/17 20:40:06", "0.12", "9.43", "AthleteA 70-71-150"),
            ("2025/11/17 20:35:51", "0.10", "10.31", "AthleteB 220-221-300"),
            ("2025/11/17 20:28:22", "4.93", "7.69", "AthleteC 1-31-51"),
        ]
        return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])

    def test_extracts_athlete_name(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'AthleteA'").first()
        assert row is not None

    def test_extracts_distances(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'AthleteB'").first()
        assert row["start_distance"] == 220
        assert row["split_distance"] == 221
        assert row["end_distance"] == 300

    def test_test_name_carrera_lanzada_when_start_gt_one(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'AthleteA'").first()
        assert row["test_name"] == "Carrera lanzada"

    def test_test_name_carrera_when_start_lte_one(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        row = result.filter("athlete_name = 'AthleteC'").first()
        assert row["test_name"] == "Carrera"

    def test_handles_multi_word_athlete_name(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17", "0.12", "9.43", "Athlete Full Name 0-30-60")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_v1_format(df)
        assert result.first()["athlete_name"] == "Athlete Full Name"

    def test_handles_extra_whitespace_in_comment(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        data = [("2025/11/17", "0.12", "9.43", "AthleteA  70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        result = _normalize_v1_format(df)
        assert result.first()["athlete_name"] == "AthleteA"

    def test_output_columns(self, v1_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        result = _normalize_v1_format(v1_df)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected


class TestNormalizeV2Format:
    @pytest.fixture
    def v2_df(self, spark):
        data = [
            ("AthleteA", "Carrera tabla standard",   "2026/04/17 20:23:05", "1.39", "2.82", ""),
            ("AthleteA", "Carrera tabla +2 apoyos",  "2026/04/17 20:51:15", "1.34", "2.78", ""),
            ("AthleteA", "Carre tabla -2 apoyos",    "2026/04/17 20:34:28", "1.44", "2.84", ""),
        ]
        return spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )

    def test_athlete_name_from_athlete_column(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        assert all(r["athlete_name"] == "AthleteA" for r in result.collect())

    def test_carre_tabla_typo_fixed(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        test_names = {r["test_name"] for r in result.collect()}
        assert "Carre tabla -2 apoyos" not in test_names
        assert "Carrera tabla -2 apoyos" in test_names

    def test_tabla_distances_applied(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        for row in result.collect():
            assert row["start_distance"] == -20
            assert row["split_distance"] == -10
            assert row["end_distance"] == 0

    def test_unknown_test_sets_null_distances(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        data = [("AthleteA", "Unknown Test", "2026/04/17", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        result = _normalize_v2_format(df, {"tabla": (-20, -10, 0)}, lambda _: None)
        row = result.first()
        assert row["start_distance"] is None
        assert row["split_distance"] is None
        assert row["end_distance"] is None

    def test_unknown_test_emits_warning(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        data = [("AthleteA", "Unknown Test", "2026/04/17", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        warnings: list[str] = []
        _normalize_v2_format(df, {"tabla": (-20, -10, 0)}, warnings.append)
        assert len(warnings) == 1
        assert "Unknown Test" in warnings[0]

    def test_output_columns(self, v2_df):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        result = _normalize_v2_format(v2_df, {"tabla": (-20, -10, 0)}, lambda _: None)
        expected = {"Date", "Split", "Finish", "athlete_name", "test_name",
                    "start_distance", "split_distance", "end_distance"}
        assert set(result.columns) == expected


class TestSprintTrialsBronze:
    def test_bronze_delegates_to_raw_ingestor(self, tmp_path):
        """SprintTrialsFlow._ingest returns a list (possibly empty) without raising."""
        from src.orchestration.flows.sprint_trials.etl import SprintTrialsFlow
        raw_dir = tmp_path / "raw" / "sprint_trials"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        flow = SprintTrialsFlow()
        result = flow._ingest(raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        assert isinstance(result, list)


class TestSprintTrialsSilverIntegration:
    def test_unified_schema_from_v1_format(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v1_format
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        data = [("2025/11/17 20:40:06", "0.12", "9.43", "AthleteA 70-71-150")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        normalized = _normalize_v1_format(df)
        result = normalized
        for step in SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]:
            result = step.run(result, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "athlete_name" in result.columns
        assert "test_name" in result.columns

    def test_unified_schema_from_v2_format(self, spark):
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS, DISTANCE_MAP
        data = [("AthleteA", "Carrera tabla standard", "2026/04/17 20:23:05", "1.39", "2.82", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        normalized = _normalize_v2_format(df, DISTANCE_MAP, lambda _: None)
        result = normalized
        for step in SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]:
            result = step.run(result, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert result.first()["athlete_name"] == "AthleteA"
        assert result.first()["start_distance"] == -20

    def test_mixed_format_union_produces_all_rows(self, spark):
        from src.orchestration.flows.sprint_trials.etl import (
            _normalize_v1_format, _normalize_v2_format,
        )
        from src.orchestration.flows.sprint_trials.queries import DISTANCE_MAP
        v1_data = [("2025/11/17", "0.12", "9.43", "AthleteA 70-71-150")]
        v2_data = [("AthleteB", "Carrera tabla standard", "2026/04/17", "1.39", "2.82", "")]
        v1_df = spark.createDataFrame(v1_data, ["Date", "Split", "Finish", "Comment"])
        v2_df = spark.createDataFrame(
            v2_data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        combined = _normalize_v1_format(v1_df).unionByName(
            _normalize_v2_format(v2_df, DISTANCE_MAP, lambda _: None)
        )
        assert combined.count() == 2
        athletes = {r["athlete_name"] for r in combined.collect()}
        assert athletes == {"AthleteA", "AthleteB"}


class TestReadBronze:
    def test_mixed_format_partition_preserves_all_columns(self, tmp_path, spark):
        """Both Athlete (v2) and Comment (v1) columns survive with correct data."""
        import csv
        partition = tmp_path / "sprint_trials" / "partition=20260418"
        partition.mkdir(parents=True)

        v1_file = partition / "a_v1.csv"
        with open(v1_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Date", "Split", "Finish", "Comment"])
            writer.writerow(["2025/11/17 20:40:06", "0.12", "9.43", "AthleteA 70-71-150"])

        v2_file = partition / "z_v2.csv"
        with open(v2_file, "w", newline="") as f:
            writer = csv.writer(f)
            writer.writerow(["Athlete", "Test", "Date", "Split", "Finish", "Comment"])
            writer.writerow(["AthleteB", "Carrera tabla standard", "2026/04/17", "1.39", "2.82", ""])

        from src.orchestration.flows.sprint_trials import etl as etl_mod
        original_bronze_dir = etl_mod._bronze_dir

        def _patched_bronze_dir():
            return str(tmp_path)

        etl_mod._bronze_dir = _patched_bronze_dir
        try:
            df = etl_mod._read_bronze(date="20260418")
            assert "Athlete" in df.columns
            assert "Test" in df.columns
            assert "Comment" in df.columns
            assert df.count() == 2
            v1_row = df.filter(sf.col("Date").contains("2025")).first()
            v2_row = df.filter(sf.col("Date").contains("2026")).first()
            assert v1_row is not None, "V1 format row (2025 date) should exist"
            assert v2_row is not None, "V2 format row (2026 date) should exist"
            assert v1_row["Athlete"] is None
            assert v2_row["Athlete"] == "AthleteB", f"V2 Athlete should be 'AthleteB', got {v2_row['Athlete']}"
            assert v2_row["Test"] == "Carrera tabla standard", f"V2 Test should be 'Carrera tabla standard', got {v2_row['Test']}"
        finally:
            etl_mod._bronze_dir = original_bronze_dir

    def _run(self, spark, test_name, distance_map=None):
        if distance_map is None:
            distance_map = {"tabla": (-20, -10, 0)}
        data = [("AthleteA", test_name, "2026/04/21", "1.0", "2.0", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        return _normalize_v2_format(df, distance_map, lambda _: None).first()

    def test_reads_all_partitions_when_no_date_given(self, tmp_path, spark):
        import csv
        for partition_name, athlete in [("partition=20260418", "AthleteA"), ("partition=20260421", "AthleteB")]:
            partition = tmp_path / "sprint_trials" / partition_name
            partition.mkdir(parents=True)
            with open(partition / "data.csv", "w", newline="") as f:
                writer = csv.writer(f)
                writer.writerow(["Athlete", "Test", "Date", "Split", "Finish", "Comment"])
                writer.writerow([athlete, "Carrera tabla standard", "2026/04/21", "1.0", "2.0", ""])

        from src.orchestration.flows.sprint_trials import etl as etl_mod
        original_bronze_dir = etl_mod._bronze_dir

        def _patched_bronze_dir():
            return str(tmp_path)

        etl_mod._bronze_dir = _patched_bronze_dir
        try:
            df = etl_mod._read_bronze()
            assert df.count() == 2
            athletes = {r["Athlete"] for r in df.collect()}
            assert athletes == {"AthleteA", "AthleteB"}
        finally:
            etl_mod._bronze_dir = original_bronze_dir


# The detailed embedded-distance tests live lower in the file (Ari-based
# variants). Keep a single thorough test class — the duplicate above was
# introduced by the merge. No behavior change required.

    def test_two_number_format_no_split(self, spark):
        row = self._run(spark, "Carrera lanzada 50-120", distance_map={})
        assert row["start_distance"] == 50.0
        assert row["split_distance"] is None
        assert row["end_distance"] == 120.0

    def test_two_number_format_short_sprint(self, spark):
        row = self._run(spark, "Carrera 1-51", distance_map={})
        assert row["start_distance"] == 1.0
        assert row["split_distance"] is None
        assert row["end_distance"] == 51.0

    def test_three_number_format_still_works(self, spark):
        row = self._run(spark, "Carrera lanzada 70-120-150", distance_map={})
        assert row["start_distance"] == 70.0
        assert row["split_distance"] == 120.0
        assert row["end_distance"] == 150.0

    def test_embedded_distance_stripped_from_test_name_two_numbers(self, spark):
        row = self._run(spark, "Carrera lanzada 50-120", distance_map={})
        assert row["test_name"] == "Carrera lanzada"

    def test_embedded_distance_stripped_from_test_name_three_numbers(self, spark):
        row = self._run(spark, "Carrera 0-30-60")
        assert row["test_name"] == "Carrera"

    def test_no_embedded_distance_test_name_unchanged(self, spark):
        row = self._run(spark, "Carrera tabla standard")
        assert row["test_name"] == "Carrera tabla standard"


class TestNormalizeV2FormatEmbeddedDistances:
    def _run(self, spark, test_name, distance_map=None):
        if distance_map is None:
            distance_map = {"tabla": (-20, -10, 0)}
        data = [("Ari", test_name, "2026/04/21", "1.0", "2.0", "")]
        df = spark.createDataFrame(
            data, ["Athlete", "Test", "Date", "Split", "Finish", "Comment"]
        )
        from src.orchestration.flows.sprint_trials.etl import _normalize_v2_format
        return _normalize_v2_format(df, distance_map, lambda _: None).first()

    def test_positive_integers_embedded(self, spark):
        row = self._run(spark, "Carrera 0-30-60")
        assert row["start_distance"] == 0.0
        assert row["split_distance"] == 30.0
        assert row["end_distance"] == 60.0

    def test_float_and_negative_embedded(self, spark):
        row = self._run(spark, "Carrera tabla standard -18.2--2-0")
        assert abs(row["start_distance"] - (-18.2)) < 1e-6
        assert row["split_distance"] == -2.0
        assert row["end_distance"] == 0.0

    def test_three_digit_numbers_embedded(self, spark):
        row = self._run(spark, "Sprint --120--100-0")
        assert row["start_distance"] == -120.0
        assert row["split_distance"] == -100.0
        assert row["end_distance"] == 0.0

    def test_embedded_takes_priority_over_map(self, spark):
        row = self._run(spark, "Carrera tabla 0-30-60")
        assert row["start_distance"] == 0.0
        assert row["split_distance"] == 30.0
        assert row["end_distance"] == 60.0

    def test_no_pattern_falls_back_to_map(self, spark):
        row = self._run(spark, "Carrera tabla standard")
        assert row["start_distance"] == -20.0
        assert row["split_distance"] == -10.0
        assert row["end_distance"] == 0.0

    def test_unknown_test_still_null_when_no_pattern_and_no_map(self, spark):
        row = self._run(spark, "Unknown Test", distance_map={})
        assert row["start_distance"] is None
        assert row["split_distance"] is None
        assert row["end_distance"] is None


class TestBuildSprintGold:
    SCHEMA = StructType([
        StructField("athlete_id", IntegerType(), True),
        StructField("date", TimestampType(), True),
        StructField("split_time", DoubleType(), True),
        StructField("finish_time", DoubleType(), True),
        StructField("test_name", StringType(), True),
        StructField("start_distance", DoubleType(), True),
        StructField("split_distance", DoubleType(), True),
        StructField("end_distance", DoubleType(), True),
    ])

    @pytest.fixture
    def silver_df(self, spark):
        from datetime import datetime

        data = [
            (101, datetime(2025, 11, 17, 20, 40, 6), 4.0, 7.0, "Carrera", 0.0, 30.0, 60.0),
            (202, datetime(2026, 4, 17, 20, 23, 5), None, 8.5, None, 10.0, None, 80.0),
        ]
        return spark.createDataFrame(
            data,
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )

    @pytest.fixture
    def gold_dfs(self, silver_df):
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        return build_sprint_gold(silver_df)

    def test_trial_projection_checkpoint_count_and_types(self, gold_dfs):
        trials, _ = gold_dfs
        assert trials.columns == [
            "trial_id", "athlete_id", "date", "test_name",
            "start_distance", "end_distance", "checkpoint_count",
        ]
        assert trials.dtypes == [
            ("trial_id", "string"),
            ("athlete_id", "int"),
            ("date", "timestamp"),
            ("test_name", "string"),
            ("start_distance", "double"),
            ("end_distance", "double"),
            ("checkpoint_count", "int"),
        ]
        rows = {row["athlete_id"]: row for row in trials.collect()}
        assert rows[101]["test_name"] == "Carrera"
        assert rows[101]["checkpoint_count"] == 3
        assert rows[202]["test_name"] is None
        assert rows[202]["checkpoint_count"] == 2

    def test_trial_ids_are_stable_across_session_timezones(self, spark, silver_df):
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        prior_timezone = spark.conf.get("spark.sql.session.timeZone")
        try:
            ids_by_timezone = []
            for timezone in ("UTC", "America/Los_Angeles"):
                spark.conf.set("spark.sql.session.timeZone", timezone)
                trials, _ = build_sprint_gold(silver_df)
                ids_by_timezone.append(
                    [
                        row["trial_id"]
                        for row in trials.orderBy("athlete_id").select("trial_id").collect()
                    ]
                )
        finally:
            spark.conf.set("spark.sql.session.timeZone", prior_timezone)

        assert ids_by_timezone[0] == ids_by_timezone[1]

    def test_trial_and_segment_ids_use_standard_deterministic_ids(self, silver_df):
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        first_trials, first_segments = build_sprint_gold(silver_df)
        second_trials, second_segments = build_sprint_gold(silver_df)
        first_trial_ids = sorted(row["trial_id"] for row in first_trials.collect())
        second_trial_ids = sorted(row["trial_id"] for row in second_trials.collect())
        first_segment_ids = sorted(row["segment_id"] for row in first_segments.collect())
        second_segment_ids = sorted(row["segment_id"] for row in second_segments.collect())

        assert first_trial_ids == second_trial_ids
        assert first_segment_ids == second_segment_ids
        assert len(set(first_trial_ids)) == 2
        assert len(set(first_segment_ids)) == 4
        assert all(len(value) == 32 for value in first_trial_ids + first_segment_ids)
        assert all(
            set(value) <= set("0123456789abcdef")
            for value in first_trial_ids + first_segment_ids
        )

    def test_three_checkpoints_generate_every_pair_once(self, gold_dfs):
        trials, segments = gold_dfs
        trial_id = trials.filter("athlete_id = 101").first()["trial_id"]
        rows = segments.filter(sf.col("trial_id") == trial_id).collect()
        pairs = {
            (row["start_checkpoint_index"], row["end_checkpoint_index"])
            for row in rows
        }

        assert len(rows) == 3
        assert pairs == {(0, 1), (1, 2), (0, 2)}

    def test_segment_id_uses_standard_pipe_delimited_sources(self, gold_dfs):
        import hashlib

        trials, segments = gold_dfs
        trial_id = trials.filter("athlete_id = 101").first()["trial_id"]
        row = segments.filter(
            (sf.col("trial_id") == trial_id)
            & (sf.col("start_checkpoint_index") == 0)
            & (sf.col("end_checkpoint_index") == 1)
        ).first()
        expected = hashlib.md5(f"{trial_id}|0|1".encode()).hexdigest()

        assert row["segment_id"] == expected

    def test_segment_indexes_flags_distances_and_times(self, gold_dfs):
        trials, segments = gold_dfs
        trial_id = trials.filter("athlete_id = 101").first()["trial_id"]
        rows = {
            (row["start_checkpoint_index"], row["end_checkpoint_index"]): row
            for row in segments.filter(sf.col("trial_id") == trial_id).collect()
        }

        first = rows[(0, 1)]
        assert (first["start_distance"], first["end_distance"]) == (0.0, 30.0)
        assert (first["segment_distance"], first["segment_time"]) == (30.0, 4.0)
        assert first["is_adjacent"] is True
        assert first["is_full_trial"] is False
        assert first["segment_index"] == 1

        second = rows[(1, 2)]
        assert (second["segment_distance"], second["segment_time"]) == (30.0, 3.0)
        assert second["is_adjacent"] is True
        assert second["is_full_trial"] is False
        assert second["segment_index"] == 2

        full = rows[(0, 2)]
        assert (full["segment_distance"], full["segment_time"]) == (60.0, 7.0)
        assert full["is_adjacent"] is False
        assert full["is_full_trial"] is True
        assert full["segment_index"] == 0

    def test_two_checkpoint_interval_is_full_adjacent_with_full_precedence(self, gold_dfs):
        trials, segments = gold_dfs
        trial_id = trials.filter("athlete_id = 202").first()["trial_id"]
        rows = segments.filter(sf.col("trial_id") == trial_id).collect()

        assert len(rows) == 1
        row = rows[0]
        assert (row["start_checkpoint_index"], row["end_checkpoint_index"]) == (0, 1)
        assert (row["start_distance"], row["end_distance"]) == (10.0, 80.0)
        assert (row["segment_distance"], row["segment_time"]) == (70.0, 8.5)
        assert row["is_adjacent"] is True
        assert row["is_full_trial"] is True
        assert row["segment_index"] == 0

    def test_segment_projection_includes_typed_task_3_columns(self, gold_dfs):
        _, segments = gold_dfs
        assert segments.columns == [
            "segment_id", "trial_id", "start_checkpoint_index", "end_checkpoint_index",
            "segment_index", "start_distance", "end_distance", "segment_distance",
            "segment_time", "segment_type", "average_velocity", "acceleration_from_rest",
            "velocity_gain_previous", "velocity_gain_previous_pct",
            "velocity_gain_prior_average", "is_adjacent", "is_full_trial",
        ]
        assert segments.schema["segment_type"].dataType.simpleString() == "string"
        for column_name in (
            "average_velocity", "acceleration_from_rest", "velocity_gain_previous",
            "velocity_gain_previous_pct", "velocity_gain_prior_average",
        ):
            assert segments.schema[column_name].dataType.simpleString() == "double"

    @pytest.mark.parametrize(
        ("test_name", "distances", "expected_types"),
        [
            ("Carrera", (1.0, 31.0, 51.0), {(0, 1): "Standing", (1, 2): "Flying", (0, 2): "Standing"}),
            ("CARRERA LANZADA", (70.0, 71.0, 150.0), {(0, 1): "Flying", (1, 2): "Flying", (0, 2): "Flying"}),
            ("Carrera tabla standard", (-20.0, -10.0, 0.0), {(0, 1): "Flying", (1, 2): "Flying", (0, 2): "Flying"}),
        ],
    )
    def test_segment_type_uses_protocol_semantics_and_checkpoint_index(
        self, spark, test_name, distances, expected_types,
    ):
        from datetime import datetime
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        start, split, end = distances
        df = spark.createDataFrame(
            [(301, datetime(2026, 5, 1), 4.0, 6.5, test_name, start, split, end)],
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )
        _, segments = build_sprint_gold(df)
        actual = {
            (row["start_checkpoint_index"], row["end_checkpoint_index"]): row["segment_type"]
            for row in segments.collect()
        }

        assert actual == expected_types

    def test_carrera_partial_segment_is_flying_with_coordinate_independent_distance(
        self, spark,
    ):
        from datetime import datetime
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        df = spark.createDataFrame(
            [(302, datetime(2026, 5, 2), 1.5, 4.0, "Carrera", 0.0, 10.0, 30.0)],
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )
        _, segments = build_sprint_gold(df)
        partial = segments.filter(
            (sf.col("start_checkpoint_index") == 1)
            & (sf.col("end_checkpoint_index") == 2)
        ).first()

        assert partial["start_distance"] == 10.0
        assert partial["end_distance"] == 30.0
        assert partial["segment_distance"] == 20.0
        assert partial["segment_type"] == "Flying"

    def test_segment_metrics_for_adjacent_and_full_intervals(self, spark):
        from datetime import datetime
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        df = spark.createDataFrame(
            [(303, datetime(2026, 5, 3), 4.0, 6.5, "Carrera", 1.0, 31.0, 51.0)],
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )
        _, segments = build_sprint_gold(df)
        rows = {
            (row["start_checkpoint_index"], row["end_checkpoint_index"]): row
            for row in segments.collect()
        }

        first = rows[(0, 1)]
        assert first["average_velocity"] == pytest.approx(7.5)
        assert first["acceleration_from_rest"] == pytest.approx(3.75)
        assert first["velocity_gain_previous"] is None
        assert first["velocity_gain_previous_pct"] is None
        assert first["velocity_gain_prior_average"] is None

        second = rows[(1, 2)]
        assert second["average_velocity"] == pytest.approx(8.0)
        assert second["acceleration_from_rest"] is None
        assert second["velocity_gain_previous"] == pytest.approx(0.5)
        assert second["velocity_gain_previous_pct"] == pytest.approx(100.0 / 15.0)
        assert second["velocity_gain_prior_average"] == pytest.approx(0.5)

        full = rows[(0, 2)]
        assert full["average_velocity"] == pytest.approx(50.0 / 6.5)
        assert full["acceleration_from_rest"] == pytest.approx(100.0 / (6.5 * 6.5))
        assert full["velocity_gain_previous"] is None
        assert full["velocity_gain_previous_pct"] is None
        assert full["velocity_gain_prior_average"] is None

    def test_zero_time_metrics_are_null(self, spark):
        from datetime import datetime
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        df = spark.createDataFrame(
            [(304, datetime(2026, 5, 4), 0.0, 2.0, "Carrera", 0.0, 10.0, 20.0)],
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )
        _, segments = build_sprint_gold(df)
        first = segments.filter(
            (sf.col("start_checkpoint_index") == 0)
            & (sf.col("end_checkpoint_index") == 1)
        ).first()
        second = segments.filter(
            (sf.col("start_checkpoint_index") == 1)
            & (sf.col("end_checkpoint_index") == 2)
        ).first()

        assert first["average_velocity"] is None
        assert first["acceleration_from_rest"] is None
        assert second["velocity_gain_previous"] is None
        assert second["velocity_gain_previous_pct"] is None
        assert second["velocity_gain_prior_average"] is None

    @pytest.mark.parametrize(
        ("split_time", "finish_time", "start", "split", "end", "reason"),
        [
            (1.0, 2.0, None, 10.0, 20.0, "start/end distances must be non-null"),
            (1.0, None, 0.0, 10.0, 20.0, "finish_time must be non-null"),
            (1.0, -1.0, 0.0, 10.0, 20.0, "finish_time must be non-negative"),
            (None, 2.0, 20.0, None, 10.0, "end distance must be greater than start distance"),
            (None, 2.0, 0.0, 10.0, 20.0, "split distance/time must both be null or present"),
            (1.0, 2.0, 0.0, None, 20.0, "split distance/time must both be null or present"),
            (1.0, 2.0, 0.0, 20.0, 10.0, "split distance must be strictly between start and end"),
            (-0.1, 2.0, 0.0, 10.0, 20.0, "split_time must be between zero and finish_time"),
            (2.1, 2.0, 0.0, 10.0, 20.0, "split_time must be between zero and finish_time"),
        ],
    )
    def test_invalid_trials_are_rejected_from_both_outputs_with_warning(
        self, spark, caplog, split_time, finish_time, start, split, end, reason,
    ):
        from datetime import datetime
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        caplog.set_level(
            logging.WARNING,
            logger="src.orchestration.flows.sprint_trials.gold",
        )
        df = spark.createDataFrame(
            [(999, datetime(2026, 5, 9), split_time, finish_time, "Carrera", start, split, end)],
            self.SCHEMA,
        )
        trials, segments = build_sprint_gold(df)

        assert trials.count() == 0
        assert segments.count() == 0
        assert reason in caplog.text
        assert "999" in caplog.text
        assert "2026-05-09" in caplog.text

    def test_invalid_trial_logging_is_bounded(self, spark, caplog):
        from datetime import datetime
        from src.orchestration.flows.sprint_trials.gold import build_sprint_gold

        caplog.set_level(
            logging.WARNING,
            logger="src.orchestration.flows.sprint_trials.gold",
        )
        df = spark.createDataFrame(
            [
                (
                    athlete_id,
                    datetime(2026, 5, 9),
                    1.0,
                    -1.0,
                    "Carrera",
                    0.0,
                    10.0,
                    20.0,
                )
                for athlete_id in range(100)
            ],
            [
                "athlete_id", "date", "split_time", "finish_time", "test_name",
                "start_distance", "split_distance", "end_distance",
            ],
        )

        trials, segments = build_sprint_gold(df)

        assert trials.count() == 0
        assert segments.count() == 0
        assert caplog.text.count("[sprint_trials] rejected athlete_id=") == 20
        assert "80 additional invalid row(s) omitted" in caplog.text
