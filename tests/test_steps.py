"""Tests for src/etl/steps.py generic step classes."""
import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config
from src.etl.steps import (
    CastSpec, CastStep,
    SplitArraySpec, SplitArrayStep,
    ColumnSpec, ExplodeStep,
    AggSpec, AggregateStep,
    DerivedSpec, DeriveStep,
)


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


class TestCastStep:
    def test_casts_column_and_renames(self, spark):
        df = spark.createDataFrame([("42",)], ["valor"])
        step = CastStep([CastSpec("valor", "double", "valor_num")])
        result = step.run(df, "any")
        assert "valor_num" in result.columns
        assert "valor" not in result.columns
        assert result.first()["valor_num"] == 42.0

    def test_casts_in_place_when_no_alias(self, spark):
        df = spark.createDataFrame([("7",)], ["count"])
        step = CastStep([CastSpec("count", "integer", "")])
        result = step.run(df, "any")
        assert result.first()["count"] == 7
        assert result.schema["count"].dataType.typeName() == "integer"


class TestSplitArrayStep:
    def test_splits_string_into_typed_array(self, spark):
        df = spark.createDataFrame([("1.0,2.5,3.0",)], ["series"])
        step = SplitArrayStep([SplitArraySpec("series", ",", "double", "values")])
        result = step.run(df, "any")
        assert "values" in result.columns
        assert result.first()["values"] == [1.0, 2.5, 3.0]


class TestExplodeStep:
    def test_explodes_json_array_of_arrays(self, spark):
        import json
        rows = [[1, 10], [2, 20]]
        df = spark.createDataFrame([(json.dumps(rows),)], ["data"])
        cols = [ColumnSpec("rep", 0, "integer"), ColumnSpec("load", 1, "double")]
        step = ExplodeStep(explode_column="data", columns=cols)
        result = step.run(df, "any")
        assert result.count() == 2
        assert set(result.columns) == {"rep", "load"}
        rows_out = sorted(result.collect(), key=lambda r: r["rep"])
        assert rows_out[0]["rep"] == 1
        assert rows_out[1]["load"] == 20.0

    def test_filter_expr_applied(self, spark):
        import json
        rows = [[1, "encoder"], [2, "jumping"]]
        df = spark.createDataFrame(
            [(json.dumps(rows), "encoder"), (json.dumps(rows), "jumping")],
            ["data", "dispositivo"],
        )
        cols = [ColumnSpec("index", 0, "integer")]
        step = ExplodeStep(explode_column="data", columns=cols, filter_expr="dispositivo = 'encoder'")
        result = step.run(df, "any")
        assert all(r["dispositivo"] == "encoder" for r in result.collect())


class TestAggregateStep:
    def test_groupby_and_agg(self, spark):
        data = [("A", 10.0), ("A", 20.0), ("B", 5.0)]
        df = spark.createDataFrame(data, ["group", "value"])
        step = AggregateStep(
            group_by=["group"],
            aggregations=[AggSpec("value", "sum", "total", None)],
        )
        result = step.run(df, "any")
        row_a = result.filter(result.group == "A").first()
        assert row_a["total"] == 30.0

    def test_round_scale_applied(self, spark):
        data = [("A", 1.0), ("A", 2.0)]
        df = spark.createDataFrame(data, ["group", "value"])
        step = AggregateStep(
            group_by=["group"],
            aggregations=[AggSpec("value", "avg", "mean", 1)],
        )
        result = step.run(df, "any")
        assert result.first()["mean"] == 1.5


class TestDeriveStep:
    def test_adds_derived_column(self, spark):
        df = spark.createDataFrame([(10.0, 8.0)], ["current", "previous"])
        step = DeriveStep([DerivedSpec("diff", "round(current - previous, 2)")])
        result = step.run(df, "any")
        assert "diff" in result.columns
        assert result.first()["diff"] == 2.0
