"""Tests for src/etl/steps.py generic step classes."""
import sys
from pathlib import Path
import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config
from src.etl.steps import (
    AlignSchemaStep,
    CastSpec, CastStep,
    SplitArraySpec, SplitArrayStep,
    ColumnSpec, ExplodeStep,
    AggSpec, AggregateStep,
    DerivedSpec, DeriveStep,
    EnsureColumnsStep,
    MapTokenStep,
    NormalizeStep,
    RenameStep,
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


class TestRenameStep:
    def test_renames_columns(self, spark):
        df = spark.createDataFrame([(1, "a")], ["old_name", "other"])
        step = RenameStep({"old_name": "new_name"})
        result = step.run(df, "any")
        assert "new_name" in result.columns
        assert "old_name" not in result.columns
        assert "other" in result.columns

    def test_renames_multiple_columns(self, spark):
        df = spark.createDataFrame([(1, 2)], ["a", "b"])
        step = RenameStep({"a": "x", "b": "y"})
        result = step.run(df, "any")
        assert result.columns == ["x", "y"]

    def test_preserves_values(self, spark):
        df = spark.createDataFrame([(42,)], ["old"])
        step = RenameStep({"old": "new"})
        result = step.run(df, "any")
        assert result.first()["new"] == 42


class TestNormalizeStep:
    def test_normalizes_source_in_place_when_alias_omitted(self, spark):
        df = spark.createDataFrame([("  ALEX   Smith ",)], ["name"])

        result = NormalizeStep(source="name").run(df, "any")

        assert result.columns == ["name"]
        assert result.first()["name"] == "alex smith"

    def test_writes_to_explicit_alias_without_replacing_source(self, spark):
        df = spark.createDataFrame([("  ALEX   Smith ",)], ["name"])

        result = NormalizeStep(source="name", alias="normalized_name").run(df, "any")

        assert result.first().asDict() == {
            "name": "  ALEX   Smith ",
            "normalized_name": "alex smith",
        }


class TestDeriveStep:
    def test_adds_derived_column(self, spark):
        df = spark.createDataFrame([(10.0, 8.0)], ["current", "previous"])
        step = DeriveStep([DerivedSpec("diff", "round(current - previous, 2)")])
        result = step.run(df, "any")
        assert "diff" in result.columns
        assert result.first()["diff"] == 2.0


class TestMapTokenStep:
    def test_maps_literal_complete_tokens_to_target_columns(self, spark):
        df = spark.createDataFrame(
            [
                ("CMJ 12s", "Salto Libre", "SaltoLibre"),
                ("project session", "Salto Libre", "SaltoLibre"),
                ("a+b test", "Salto Libre", "SaltoLibre"),
                ("ab test", "Salto Libre", "SaltoLibre"),
                ("cmj 12s", "Abalakov", "Abalakov"),
            ],
            ["session_name", "exercise", "exercise_id"],
        )

        result = MapTokenStep(
            source_column="session_name",
            mappings={"cmj": "CMJ(t)", "a+b": "Special"},
            target_columns=["exercise", "exercise_id"],
            condition="exercise_id = 'SaltoLibre'",
        ).run(df, "any")

        rows = {
            row["session_name"]: (row["exercise"], row["exercise_id"])
            for row in result.collect()
        }
        assert rows["CMJ 12s"] == ("CMJ(t)", "CMJ(t)")
        assert rows["project session"] == ("Salto Libre", "SaltoLibre")
        assert rows["a+b test"] == ("Special", "Special")
        assert rows["ab test"] == ("Salto Libre", "SaltoLibre")
        assert rows["cmj 12s"] == ("Abalakov", "Abalakov")


class TestGenerateIdStep:
    def test_generates_stable_normalized_md5_id(self, spark):
        from src.etl.steps import GenerateIdStep

        df = spark.createDataFrame(
            [(" Chronojump ", "EVENT-1", 2), ("chronojump", "event-1", 2)],
            ["source", "record", "position"],
        )

        rows = GenerateIdStep(
            sources=["source", "record", "position"],
            alias="id",
        ).run(df, "any").collect()

        assert rows[0]["id"] == rows[1]["id"]
        assert len(rows[0]["id"]) == 32

    def test_rejects_missing_source_columns(self, spark):
        from src.etl.steps import GenerateIdStep

        df = spark.createDataFrame([("ADR",)], ["source"])

        with pytest.raises(ValueError, match="source columns missing"):
            GenerateIdStep(["source", "record"], "id").run(df, "any")


class TestAlignSchemaStep:
    def test_casts_existing_columns_adds_missing_nulls_and_orders_output(self, spark):
        df = spark.createDataFrame([("7", "keep")], ["athlete_id", "ignored"])

        result = AlignSchemaStep(
            [("jump_id", "string"), ("athlete_id", "int")]
        ).run(df, "any")

        assert result.columns == ["jump_id", "athlete_id"]
        assert result.first().asDict() == {"jump_id": None, "athlete_id": 7}


class TestEnsureColumnsStep:
    def test_adds_only_missing_typed_null_columns(self, spark):
        df = spark.createDataFrame([("7",)], ["athlete_id"])

        result = EnsureColumnsStep(
            [("athlete_id", "int"), ("jump_power_w", "double")]
        ).run(df, "any")

        assert result.columns == ["athlete_id", "jump_power_w"]
        assert result.first().asDict() == {"athlete_id": "7", "jump_power_w": None}


class TestExplodeArrayStep:
    def test_explodes_flat_array_into_rows(self, spark):
        from src.etl.steps import ExplodeArrayStep
        df = spark.createDataFrame(
            [(1, ["a", "b", "c"]), (2, ["d"])],
            ["id", "items"],
        )
        step = ExplodeArrayStep(source="items", alias="item")
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: (r["id"], r["item"]))
        assert len(rows) == 4
        assert rows[0]["id"] == 1 and rows[0]["item"] == "a"
        assert rows[3]["id"] == 2 and rows[3]["item"] == "d"
        assert "items" not in result.columns

    def test_explodes_drops_null_arrays(self, spark):
        from pyspark.sql.types import ArrayType, StringType, StructField, StructType
        from src.etl.steps import ExplodeArrayStep
        schema = StructType([
            StructField("id",    StringType(),                     True),
            StructField("items", ArrayType(StringType()),          True),
        ])
        df = spark.createDataFrame([("x", ["a"]), ("y", None)], schema)
        step = ExplodeArrayStep(source="items", alias="item")
        result = step.run(df, "any")
        rows = result.collect()
        assert len(rows) == 1
        assert rows[0]["id"] == "x"


class TestUnpivotStep:
    def test_unpivots_wide_to_long(self, spark):
        from src.etl.steps import UnpivotStep
        df = spark.createDataFrame(
            [(1, "alex", "smith")],
            ["id", "name", "lastname"],
        )
        step = UnpivotStep(
            id_columns=["id"],
            value_columns=["name", "lastname"],
            var_name="alias_source",
            value_name="alias",
        )
        result = step.run(df, "any")
        rows = sorted(result.collect(), key=lambda r: r["alias_source"])
        assert len(rows) == 2
        assert rows[0]["id"] == 1 and rows[0]["alias_source"] == "lastname" and rows[0]["alias"] == "smith"
        assert rows[1]["id"] == 1 and rows[1]["alias_source"] == "name" and rows[1]["alias"] == "alex"

    def test_unpivots_preserves_id_columns(self, spark):
        from src.etl.steps import UnpivotStep
        df = spark.createDataFrame(
            [(1, "F", "alex", "smith")],
            ["id", "gender", "name", "lastname"],
        )
        step = UnpivotStep(
            id_columns=["id", "gender"],
            value_columns=["name", "lastname"],
        )
        result = step.run(df, "any")
        rows = result.collect()
        assert len(rows) == 2
        assert all(r["gender"] == "F" for r in rows)
