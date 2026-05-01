"""Tests for LookupStep — generic dimension join."""
import sys
from pathlib import Path
import pytest
import pyspark.sql.functions as sf

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config
from src.etl.steps import LookupStep, _normalize_column


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture
def lookup_table(spark):
    """Create a temp view 'aliases' with three matched aliases."""
    rows = [
        (1, "alex"),
        (1, "alex smith"),
        (2, "maria"),
        (2, "maria garcia"),
    ]
    df = spark.createDataFrame(rows, ["athlete_id", "alias_normalized"])
    df.createOrReplaceTempView("aliases")
    yield "aliases"
    spark.catalog.dropTempView("aliases")


class TestLookupStep:
    def test_matches_attaches_columns(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("maria",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
        )
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: r["athlete_id"])
        assert rows[0]["athlete_id"] == 1
        assert rows[1]["athlete_id"] == 2
        assert "athlete_name" not in result.columns

    def test_normalize_true_matches_across_case_and_accents(self, spark, lookup_table):
        df = spark.createDataFrame([("ALEX",), ("María",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=True,
        )
        result = step.run(df, "any")
        ids = sorted(r["athlete_id"] for r in result.collect())
        assert ids == [1, 2]

    def test_on_miss_warn_keeps_unmatched_with_null(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("unknown",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            on_miss="warn",
        )
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: r["athlete_id"] is None)
        assert rows[0]["athlete_id"] == 1
        assert rows[1]["athlete_id"] is None

    def test_on_miss_drop_filters_unmatched(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("unknown",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            on_miss="drop",
        )
        result = step.run(df, "any")
        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["athlete_id"] == 1

    def test_on_miss_fail_raises(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",), ("unknown",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            on_miss="fail",
        )
        with pytest.raises(ValueError, match="unmatched"):
            step.run(df, "any")

    def test_drop_left_false_keeps_join_column(self, spark, lookup_table):
        df = spark.createDataFrame([("alex",)], ["athlete_name"])
        step = LookupStep(
            target=lookup_table,
            left_on="athlete_name",
            right_on="alias_normalized",
            attach=["athlete_id"],
            normalize=False,
            drop_left=False,
        )
        result = step.run(df, "any")
        assert "athlete_name" in result.columns


def test_lookup_normalization_matches_python_normalize_name(spark):
    """Native-Spark normalization in LookupStep matches utils.text.normalize_name."""
    from src.utils.text import normalize_name
    inputs = ["Álex Smith", "  María   GARCÍA  ", "Roi Núñez", "ALEX"]
    py_outputs = [normalize_name(s) for s in inputs]

    df = spark.createDataFrame([(s,) for s in inputs], ["alias"])
    sf_outputs = [
        row["normalized"]
        for row in df.withColumn("normalized", _normalize_column(sf.col("alias"))).collect()
    ]
    assert sf_outputs == py_outputs
