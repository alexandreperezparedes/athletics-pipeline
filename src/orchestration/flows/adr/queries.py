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
try:
    from ....etl.steps import (
        CastSpec, CastStep, ColumnSpec, DerivedSpec, DeriveStep,
        DropStep, ExplodeStep, LookupStep, RenameStep, SelectStep,
        SplitArraySpec, SplitArrayStep,
    )
except Exception:
    from src.etl.steps import (  # type: ignore
        CastSpec, CastStep, ColumnSpec, DerivedSpec, DeriveStep,
        DropStep, ExplodeStep, LookupStep, RenameStep, SelectStep,
        SplitArraySpec, SplitArrayStep,
    )

# Standard athlete-name -> athlete_id lookup. _athlete_name is attached to every
# ADR record by FirebaseConnector.fetch_records (nombre + " " + apellidos), so
# the same step works uniformly across all four collections.
_LOOKUP_ATHLETE = LookupStep(
    target="silver.athletes",
    left_on="_athlete_name",
    right_on="alias_normalized",
    attach=["athlete_id"],
    on_miss="warn",
)

# ---------------------------------------------------------------------------
# encoder_sessions  (Firestore: entrenamientos, filter: dispositivo='encoder')
# ---------------------------------------------------------------------------

_ENCODER_COLS = [
    ColumnSpec("rep",         0,  "integer"),
    ColumnSpec("set_number",  1,  "integer"),
    ColumnSpec("vm",          2,  "double"),
    ColumnSpec("vmp",         3,  "double"),
    ColumnSpec("vmax",        4,  "double"),
    ColumnSpec("rom",         5,  "double"),
    ColumnSpec("one_rm",      6,  "double"),
    ColumnSpec("power",       7,  "double"),
    ColumnSpec("load",        8,  "double"),
    ColumnSpec("exercise",    9,  "string"),
    ColumnSpec("fatigue",     10, "double"),
    ColumnSpec("pct_1rm",     11, "double"),
    ColumnSpec("exercise_id", 12, "string"),
]

# ---------------------------------------------------------------------------
# jumping_sessions  (Firestore: entrenamientos, filter: dispositivo='jumping')
# ---------------------------------------------------------------------------

_JUMPING_COLS = [
    ColumnSpec("index",           0,  "integer"),
    ColumnSpec("jump_type",       1,  "string"),
    ColumnSpec("flight_time_ms",  2,  "double"),
    ColumnSpec("height_cm",       3,  "double"),
    ColumnSpec("contact_time_ms", 4,  "double"),
    ColumnSpec("rsi",             5,  "double"),
    ColumnSpec("box_height_cm",   6,  "double"),
    ColumnSpec("load",            7,  "double"),
    ColumnSpec("exercise",        8,  "string"),
    ColumnSpec("exercise_id",     9,  "string"),
]

# ---------------------------------------------------------------------------
# velocity_profiles  (Firestore: perfiles)
# ---------------------------------------------------------------------------

_VELOCITY_PROFILE_COLS = [
    ColumnSpec("test_index",  0, "integer"),
    ColumnSpec("load_kg",     1, "double"),
    ColumnSpec("velocity_ms", 2, "double"),
    ColumnSpec("pct_1rm",     3, "double"),
    ColumnSpec("power_w",     4, "double"),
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
            SelectStep([
                "session_id", "session_name", "test_date",
                "_athlete_name", "_ingest_timestamp",
                "rep", "set_number", "vm", "vmp", "vmax", "rom", "one_rm",
                "power", "load", "exercise", "fatigue", "pct_1rm", "exercise_id",
            ]),
        ],
        "gold": [
            _LOOKUP_ATHLETE,
            DropStep(["_ingest_timestamp", "_updated_at"]),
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
            SelectStep([
                "session_id", "session_name", "test_date",
                "_athlete_name", "_ingest_timestamp",
                "index", "jump_type", "flight_time_ms", "height_cm",
                "contact_time_ms", "rsi", "box_height_cm",
                "load", "exercise", "exercise_id",
            ]),
        ],
        "gold": [
            _LOOKUP_ATHLETE,
            DropStep(["_ingest_timestamp", "_updated_at"]),
        ],
    },
    "progress": {
        "source_collection": "progresos",
        "silver": [
            CastStep([
                CastSpec("valor1RM",        "double", "current_1rm"),
                CastSpec("antiguoValor1RM", "double", "previous_1rm"),
            ]),
            SplitArrayStep([
                SplitArraySpec(
                    source="evolucion1RM",
                    separator=",",
                    element_dtype="double",
                    alias="progression_1rm",
                ),
            ]),
            DropStep(["_athlete_id", "_source"]),
        ],
        "gold": [
            DeriveStep([
                DerivedSpec("improvement",        "round(current_1rm - previous_1rm, 2)"),
                DerivedSpec("progression_points", "size(progression_1rm)"),
                DerivedSpec("first_value",        "element_at(progression_1rm, 1)"),
                DerivedSpec("latest_value",       "element_at(progression_1rm, -1)"),
            ]),
            _LOOKUP_ATHLETE,
            DropStep(["_ingest_timestamp", "_updated_at"]),
        ],
    },
    "velocity_profiles": {
        "source_collection": "perfiles",
        "silver": [
            CastStep([
                CastSpec("a",        "double", "a"),
                CastSpec("b",        "double", "b"),
                CastSpec("nuevoa",   "double", "new_a"),
                CastSpec("nuevob",   "double", "new_b"),
                CastSpec("r2",       "double", "r2"),
                CastSpec("valorvel", "double", "ref_velocity"),
                CastSpec("v100rm",   "double", "v100rm"),
            ]),
            ExplodeStep(
                explode_column="data",
                columns=_VELOCITY_PROFILE_COLS,
            ),
            DropStep(["_athlete_id", "_source"]),
        ],
        "gold": [
            DeriveStep([
                DerivedSpec(
                    "profile_quality",
                    "CASE WHEN r2 >= 0.95 THEN 'good' "
                    "     WHEN r2 >= 0.85 THEN 'moderate' "
                    "     ELSE 'poor' END",
                ),
                DerivedSpec("est_1rm_kg", "round(a * v100rm + b, 2)"),
            ]),
            _LOOKUP_ATHLETE,
            DropStep(["_ingest_timestamp", "_updated_at"]),
        ],
    },
}
