"""
ADR Encoder / Jumping — step lists per Firestore collection.

``ADR_STEPS`` maps each logical collection name to:
  - ``source_collection``: the Firestore collection name to fetch from Firebase
  - ``silver``: ordered list of Step instances that transform Bronze → Silver
  - ``gold``:   ordered list of Step instances that transform Silver → Gold

Silver writers in etl.py also stamp `_updated_at` after the step list runs.
Gold carries no pipeline-meta columns — Delta history records per-write lineage.

Source schema documented in: _reverse_engineering/adr_encoder_api_analysis.md
"""
from ....etl.steps import (
    CastSpec,
    CastStep,
    ColumnSpec,
    DerivedSpec,
    DeriveStep,
    DropStep,
    ExplodeStep,
    LookupStep,
    MapDimensionStep,
    MapTokenStep,
    RenameStep,
    SelectStep,
    SplitArraySpec,
    SplitArrayStep,
)

# ---------------------------------------------------------------------------
# encoder_sessions  (Firestore: entrenamientos, filter: dispositivo='encoder')
# ---------------------------------------------------------------------------

_ENCODER_COLS = [
    ColumnSpec("global_rep", 0, "integer"),
    ColumnSpec("set_rep_label", 1, "string"),
    ColumnSpec("vm", 2, "double"),
    ColumnSpec("vmp", 3, "double"),
    ColumnSpec("vmax", 4, "double"),
    ColumnSpec("rom", 5, "double"),
    ColumnSpec("one_rm", 6, "double"),
    ColumnSpec("power", 7, "double"),
    ColumnSpec("load", 8, "double"),
    ColumnSpec("exercise", 9, "string"),
    ColumnSpec("fatigue", 10, "double"),
    ColumnSpec("pct_1rm", 11, "double"),
    ColumnSpec("exercise_id", 12, "string"),
]

# ---------------------------------------------------------------------------
# jumping_sessions  (Firestore: entrenamientos, filter: dispositivo='jumping')
# ---------------------------------------------------------------------------

_JUMPING_COLS = [
    ColumnSpec("index", 0, "integer"),
    ColumnSpec("jump_type", 1, "string"),
    ColumnSpec("flight_time_ms", 2, "double"),
    ColumnSpec("height_cm", 3, "double"),
    ColumnSpec("contact_time_ms", 4, "double"),
    ColumnSpec("rsi", 5, "double"),
    ColumnSpec("box_height_cm", 6, "double"),
    ColumnSpec("load", 7, "double"),
    ColumnSpec("exercise", 8, "string"),
    ColumnSpec("exercise_id", 9, "string"),
]

ADR_JUMP_TYPE_BY_SESSION_NAME_TOKEN = {
    "cmj": "CMJ(t)",
    "rj": "RJ(t)",
    "ej": "RJ(t)",
}


# ---------------------------------------------------------------------------
# velocity_profiles  (Firestore: perfiles)
# ---------------------------------------------------------------------------

_VELOCITY_PROFILE_COLS = [
    ColumnSpec("test_index", 0, "integer"),
    ColumnSpec("load_kg", 1, "double"),
    ColumnSpec("velocity_ms", 2, "double"),
    ColumnSpec("pct_1rm", 3, "double"),
    ColumnSpec("power_w", 4, "double"),
]

# ---------------------------------------------------------------------------
# Registry
# ---------------------------------------------------------------------------

ADR_STEPS: dict = {
    "encoder_sessions": {
        "source_collection": "entrenamientos",
        "silver": [
            CastStep([CastSpec("createdAt", "timestamp", "test_date")]),
            RenameStep({"nombre": "session_name", "_doc_id": "session_id"}),
            ExplodeStep(
                explode_column="data",
                columns=_ENCODER_COLS,
                filter_expr="dispositivo = 'encoder'",
            ),
            SelectStep(
                [
                    "session_id",
                    "session_name",
                    "test_date",
                    "_athlete_name",
                    "global_rep",
                    "set_rep_label",
                    "vm",
                    "vmp",
                    "vmax",
                    "rom",
                    "one_rm",
                    "power",
                    "load",
                    "exercise",
                    "fatigue",
                    "pct_1rm",
                    "exercise_id",
                ]
            ),
        ],
        "gold": [
            LookupStep(
                target="silver.athletes",
                left_on="_athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
            MapDimensionStep(
                target="silver.exercise_mappings",
                source_column="exercise",
                attach=["exercise_id"],
            ),
            SelectStep(
                [
                    "session_id",
                    "session_name",
                    "test_date",
                    "global_rep",
                    "set_rep_label",
                    "vm",
                    "vmp",
                    "vmax",
                    "rom",
                    "one_rm",
                    "power",
                    "load",
                    "fatigue",
                    "pct_1rm",
                    "exercise_id",
                    "athlete_id",
                ]
            ),
        ],
    },
    "jumping_sessions": {
        "source_collection": "entrenamientos",
        "silver": [
            CastStep([CastSpec("createdAt", "timestamp", "test_date")]),
            RenameStep({"nombre": "session_name", "_doc_id": "session_id"}),
            ExplodeStep(
                explode_column="data",
                columns=_JUMPING_COLS,
                filter_expr="dispositivo = 'jumping'",
            ),
            SelectStep(
                [
                    "session_id",
                    "session_name",
                    "test_date",
                    "_athlete_name",
                    "index",
                    "jump_type",
                    "flight_time_ms",
                    "height_cm",
                    "contact_time_ms",
                    "rsi",
                    "box_height_cm",
                    "load",
                    "exercise",
                    "exercise_id",
                ]
            ),
        ],
        "gold": [
            LookupStep(
                target="silver.athletes",
                left_on="_athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
            MapTokenStep(
                source_column="session_name",
                mappings=ADR_JUMP_TYPE_BY_SESSION_NAME_TOKEN,
                target_columns=["exercise", "exercise_id"],
                condition="exercise_id = 'SaltoLibre'",
            ),
            SelectStep(
                [
                    "session_id",
                    "session_name",
                    "test_date",
                    "index",
                    "jump_type",
                    "flight_time_ms",
                    "height_cm",
                    "contact_time_ms",
                    "rsi",
                    "box_height_cm",
                    "load",
                    "exercise",
                    "exercise_id",
                    "athlete_id",
                ]
            ),
        ],
    },
    "progress": {
        "source_collection": "progresos",
        "silver": [
            CastStep(
                [
                    CastSpec("valor1RM", "double", "current_1rm"),
                    CastSpec("antiguoValor1RM", "double", "previous_1rm"),
                ]
            ),
            RenameStep(
                {
                    "evolucion1RM": "progression_1rm_text",
                    "fecha": "record_date",
                    "fila": "record_row",
                }
            ),
            CastStep([CastSpec("record_date", "timestamp")]),
            SplitArrayStep(
                [
                    SplitArraySpec(
                        source="progression_1rm_text",
                        separator=",",
                        element_dtype="double",
                        alias="progression_1rm",
                    ),
                ]
            ),
            DropStep(["_athlete_id", "_source", "_ingest_timestamp"]),
            SelectStep(
                [
                    "_doc_id",
                    "_athlete_name",
                    "current_1rm",
                    "previous_1rm",
                    "progression_1rm",
                    "progression_1rm_text",
                    "record_date",
                    "record_row",
                ]
            ),
        ],
        "gold": [
            DeriveStep(
                [
                    DerivedSpec("improvement", "round(current_1rm - previous_1rm, 2)"),
                    DerivedSpec("progression_points", "size(progression_1rm)"),
                    DerivedSpec("first_value", "element_at(progression_1rm, 1)"),
                    DerivedSpec("latest_value", "element_at(progression_1rm, -1)"),
                ]
            ),
            LookupStep(
                target="silver.athletes",
                left_on="_athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
            SelectStep(
                [
                    "_doc_id",
                    "current_1rm",
                    "previous_1rm",
                    "progression_1rm",
                    "progression_1rm_text",
                    "record_date",
                    "record_row",
                    "improvement",
                    "progression_points",
                    "first_value",
                    "latest_value",
                    "athlete_id",
                ]
            ),
        ],
    },
    "velocity_profiles": {
        "source_collection": "perfiles",
        "silver": [
            CastStep(
                [
                    CastSpec("a", "double", "a"),
                    CastSpec("b", "double", "b"),
                    CastSpec("nuevoa", "double", "new_a"),
                    CastSpec("nuevob", "double", "new_b"),
                    CastSpec("r2", "double", "r2"),
                    CastSpec("valorvel", "double", "ref_velocity"),
                    CastSpec("v100rm", "double", "v100rm"),
                ]
            ),
            ExplodeStep(
                explode_column="data",
                columns=_VELOCITY_PROFILE_COLS,
            ),
            DropStep(["_athlete_id", "_source", "_ingest_timestamp"]),
            SelectStep(
                [
                    "_doc_id",
                    "_athlete_name",
                    "a",
                    "b",
                    "new_a",
                    "new_b",
                    "r2",
                    "ref_velocity",
                    "v100rm",
                    "test_index",
                    "load_kg",
                    "velocity_ms",
                    "pct_1rm",
                    "power_w",
                ]
            ),
        ],
        "gold": [
            DeriveStep(
                [
                    DerivedSpec(
                        "profile_quality",
                        "CASE WHEN r2 >= 0.95 THEN 'good' "
                        "     WHEN r2 >= 0.85 THEN 'moderate' "
                        "     ELSE 'poor' END",
                    ),
                    DerivedSpec("est_1rm_kg", "round(a * v100rm + b, 2)"),
                ]
            ),
            LookupStep(
                target="silver.athletes",
                left_on="_athlete_name",
                right_on="alias_normalized",
                attach=["athlete_id"],
                on_miss="warn",
            ),
            SelectStep(
                [
                    "_doc_id",
                    "a",
                    "b",
                    "new_a",
                    "new_b",
                    "r2",
                    "ref_velocity",
                    "v100rm",
                    "test_index",
                    "load_kg",
                    "velocity_ms",
                    "pct_1rm",
                    "power_w",
                    "profile_quality",
                    "est_1rm_kg",
                    "athlete_id",
                ]
            ),
        ],
    },
}
