"""Athletes — step definitions per layer."""
from ....etl.steps import (
    CastSpec,
    CastStep,
    DerivedSpec,
    DeriveStep,
    ExplodeArrayStep,
    FilterStep,
    NormalizeStep,
    RenameStep,
    SelectStep,
    SplitArraySpec,
    SplitArrayStep,
    UnionStep,
)


ATHLETES_STEPS: dict = {
    "athletes": {
        "silver": [
            SelectStep(["id", "aliases", "full_name"]),
            UnionStep(
                [
                    # Path 1: pipe-separated aliases column → row per alias
                    [
                        SelectStep(["id", "aliases"]),
                        SplitArrayStep(
                            [
                                SplitArraySpec(
                                    source="aliases",
                                    separator="\\|",
                                    element_dtype="string",
                                    alias="aliases_arr",
                                )
                            ]
                        ),
                        ExplodeArrayStep(source="aliases_arr", alias="alias"),
                        FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
                        DeriveStep([DerivedSpec("alias_source", "'aliases'")]),
                        SelectStep(["id", "alias", "alias_source"]),
                    ],
                    # Path 2: canonical full name only. Component names are too collision-prone.
                    [
                        SelectStep(["id", "full_name"]),
                        DeriveStep([DerivedSpec("alias", "full_name")]),
                        FilterStep("alias IS NOT NULL AND trim(alias) <> ''"),
                        DeriveStep([DerivedSpec("alias_source", "'full_name'")]),
                        SelectStep(["id", "alias", "alias_source"]),
                    ],
                ]
            ),
            CastStep([CastSpec("id", "integer")]),
            NormalizeStep(source="alias", alias="alias_normalized"),
            RenameStep({"id": "athlete_id"}),
        ],
        "gold": [
            CastStep(
                [
                    CastSpec("id", "integer"),
                    CastSpec("year", "integer"),
                ]
            ),
            SelectStep(
                [
                    "id",
                    "name_viz",
                    "full_name",
                    "name",
                    "lastname",
                    "gender_short",
                    "gender",
                    "year",
                    "profile",
                ]
            ),
        ],
    },
}
