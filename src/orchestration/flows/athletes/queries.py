"""Athletes — step definitions per layer."""
from ....etl.steps import (
    CastSpec, CastStep, DerivedSpec, DeriveStep, ExplodeArrayStep, FilterStep,
    NormalizeStep, RenameStep, SelectStep, SplitArraySpec, SplitArrayStep,
    UnionStep, UnpivotStep,
)


ATHLETES_STEPS: dict = {
    "athletes": {
        "silver": [
            SelectStep(["id", "aliases", "name_viz", "full_name", "name", "lastname"]),
            UnionStep([
                # Path 1: pipe-separated aliases column → row per alias
                [
                    SelectStep(["id", "aliases"]),
                    SplitArrayStep([SplitArraySpec(
                        source="aliases", separator="\\|",
                        element_dtype="string", alias="aliases_arr",
                    )]),
                    ExplodeArrayStep(source="aliases_arr", alias="alias"),
                    FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
                    DeriveStep([DerivedSpec("alias_source", "'aliases'")]),
                    SelectStep(["id", "alias", "alias_source"]),
                ],
                # Path 2: unpivot the four name-bearing columns
                [
                    SelectStep(["id", "name_viz", "full_name", "name", "lastname"]),
                    UnpivotStep(
                        id_columns=["id"],
                        value_columns=["name_viz", "full_name", "name", "lastname"],
                        var_name="alias_source",
                        value_name="alias",
                    ),
                    FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
                    SelectStep(["id", "alias", "alias_source"]),
                ],
                # Path 3: synthetic 'name + lastname' concat
                [
                    SelectStep(["id", "name", "lastname"]),
                    DeriveStep([DerivedSpec("alias", "concat_ws(' ', name, lastname)")]),
                    FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
                    DeriveStep([DerivedSpec("alias_source", "'name_lastname'")]),
                    SelectStep(["id", "alias", "alias_source"]),
                ],
            ]),
            CastStep([CastSpec("id", "integer")]),
            NormalizeStep(source="alias", alias="alias_normalized"),
            RenameStep({"id": "athlete_id"}),
        ],
        "gold": [
            CastStep([
                CastSpec("id",   "integer"),
                CastSpec("year", "integer"),
            ]),
            SelectStep([
                "id", "name_viz", "full_name", "name", "lastname",
                "gender_short", "gender", "year", "profile",
            ]),
        ],
    },
}
