"""Tests for sprint_trials silver step transformations."""
import sys
from pathlib import Path

import pytest
import pyspark.sql.functions as sf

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

    def test_gold_steps_starts_with_derive_step(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        from src.etl.steps import DeriveStep
        gold_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]
        assert len(gold_steps) >= 1
        assert isinstance(gold_steps[0], DeriveStep)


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


class TestSprintTrialsGoldMetrics:
    @pytest.fixture
    def silver_df(self, spark):
        data = [
            # standing start: carrera, 0→30→60 m, split=4.0s finish=7.0s
            ("2025/11/17 20:40:06", 4.0,  7.0,  "AthleteA", "carrera",               0,   30,  60),
            # flying start: tabla, -20→-10→0 m, split=1.39s finish=2.82s
            ("2026/04/17 20:23:05", 1.39, 2.82, "AthleteB", "CARRERA TABLA STANDARD", -20, -10,   0),
            # null distances: unrecognised test
            ("2026/04/17 20:30:00", 1.5,  3.0,  "AthleteC", "unknown TEST",          None, None, None),
        ]
        return spark.createDataFrame(
            data,
            ["date", "split_time", "finish_time", "athlete_name", "test_name",
             "start_distance", "split_distance", "end_distance"],
        )

    @pytest.fixture
    def gold_df(self, silver_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        gold_step = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"][0]
        return gold_step.run(silver_df, "sprint_trials")

    def test_all_derived_columns_present(self, gold_df):
        expected = {
            "second_split_time", "first_segment_distance", "second_segment_distance",
            "total_distance", "velocity_split", "velocity_finish", "velocity_average",
            "acceleration", "split_ratio", "velocity_gain", "velocity_gain_pct",
        }
        assert expected.issubset(set(gold_df.columns))

    def test_gold_normalizes_test_name_to_initial_uppercase(self, gold_df):
        labels = {
            row["athlete_name"]: row["test_name"]
            for row in gold_df.select("athlete_name", "test_name").collect()
        }
        assert labels["AthleteA"] == "Carrera"
        assert labels["AthleteB"] == "Carrera tabla standard"
        assert labels["AthleteC"] == "Unknown test"

    def test_standing_start_time_and_distance(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'AthleteA'").first()
        assert row["second_split_time"] == approx(3.0)
        assert row["first_segment_distance"] == 30
        assert row["second_segment_distance"] == 30
        assert row["total_distance"] == 60

    def test_standing_start_velocities(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'AthleteA'").first()
        # first: 30m / 4.0s = 7.5, second: 30m / 3.0s = 10.0, avg: 60m / 7.0s
        assert row["velocity_split"]   == approx(7.5,          rel=1e-3)
        assert row["velocity_finish"]  == approx(10.0,         rel=1e-3)
        assert row["velocity_average"] == approx(60.0 / 7.0,  rel=1e-3)

    def test_standing_start_acceleration_and_pacing(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'AthleteA'").first()
        # acceleration: (10.0 - 7.5) / (7.0 / 2) = 2.5 / 3.5
        assert row["acceleration"]     == approx(2.5 / 3.5,   rel=1e-3)
        assert row["split_ratio"]      == approx(4.0 / 7.0,   rel=1e-3)
        assert row["velocity_gain"]    == approx(2.5,          rel=1e-3)
        assert row["velocity_gain_pct"] == approx(2.5 / 7.5 * 100, rel=1e-3)

    def test_flying_start_time_and_distance(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'AthleteB'").first()
        assert row["second_split_time"]       == approx(1.43,  rel=1e-3)  # 2.82 - 1.39
        assert row["first_segment_distance"]  == 10
        assert row["second_segment_distance"] == 10
        assert row["total_distance"]          == 20

    def test_flying_start_velocities(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'AthleteB'").first()
        assert row["velocity_split"]   == approx(10.0 / 1.39,  rel=1e-3)
        assert row["velocity_finish"]  == approx(10.0 / 1.43,  rel=1e-3)
        assert row["velocity_average"] == approx(20.0 / 2.82,  rel=1e-3)

    def test_flying_start_negative_acceleration(self, gold_df):
        from pytest import approx
        row = gold_df.filter("athlete_name = 'AthleteB'").first()
        v_split  = 10.0 / 1.39
        v_finish = 10.0 / 1.43
        assert row["acceleration"] == approx((v_finish - v_split) / (2.82 / 2), rel=1e-3)
        assert row["acceleration"] < 0  # athlete is decelerating in measured zone

    def test_null_distances_propagate_nulls(self, gold_df):
        row = gold_df.filter("athlete_name = 'AthleteC'").first()
        for column_name in ("first_segment_distance", "second_segment_distance", "total_distance",
                            "velocity_split", "velocity_finish", "velocity_average",
                            "acceleration", "velocity_gain", "velocity_gain_pct"):
            assert row[column_name] is None, f"Expected {column_name} to be null for unknown test"
        # time-only columns still work
        assert row["second_split_time"] == 1.5
        assert row["split_ratio"]       == 0.5
