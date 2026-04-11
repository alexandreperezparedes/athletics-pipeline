"""
ADR Encoder / Jumping — CollectionQuery definitions.

Each entry in ``ADR_QUERIES`` fully describes how to promote one Firestore
collection from Bronze through Silver to Gold.  No ETL logic lives here —
only configuration consumed by ``query.apply_silver_etl`` and ``query.apply_gold_etl``.

Source schema documented in: _reverse_engineering/adr_encoder_api_analysis.md
"""
from .query import AggSpec, CastSpec, CollectionQuery, ColumnSpec, DerivedSpec, SplitArraySpec, SubQuery

# ---------------------------------------------------------------------------
# entrenamientos
# Firestore path: {uid}/{athleteDocId}/entrenamientos/{sessionDocId}
#
# Silver: the ``data`` field is JSON.stringify(2D array).
#         Two subqueries — encoder and jumping — each with their own column map.
# Gold:   aggregate to one row per (athlete, exercise, device).
# ---------------------------------------------------------------------------

_ENCODER_COLS = [
    ColumnSpec("rep",         0,  "integer"),
    ColumnSpec("serie",       1,  "integer"),
    ColumnSpec("vm",          2,  "double"),   # mean velocity m/s
    ColumnSpec("vmp",         3,  "double"),   # mean propulsive velocity m/s
    ColumnSpec("vmax",        4,  "double"),   # max velocity m/s
    ColumnSpec("rom",         5,  "double"),
    ColumnSpec("one_rm",      6,  "double"),   # estimated 1RM kg
    ColumnSpec("potencia",    7,  "double"),   # power W
    ColumnSpec("carga",       8,  "double"),   # load kg
    ColumnSpec("ejercicio",   9,  "string"),
    ColumnSpec("fatiga",      10, "double"),
    ColumnSpec("pct_1rm",     11, "double"),
    ColumnSpec("id_ejercicio",12, "string"),
]

_JUMPING_COLS = [
    ColumnSpec("index",              0,  "integer"),
    ColumnSpec("salto",              1,  "string"),
    ColumnSpec("tiempo_vuelo_ms",    2,  "double"),
    ColumnSpec("altura_cm",          3,  "double"),
    ColumnSpec("tiempo_contacto_ms", 4,  "double"),
    ColumnSpec("rsi",                5,  "double"),
    ColumnSpec("cajon_cm",           6,  "double"),
    ColumnSpec("carga",              7,  "double"),
    ColumnSpec("ejercicio",          8,  "string"),
    ColumnSpec("id_ejercicio",       9,  "string"),
]

_ENCODER_AGGS = [
    AggSpec("one_rm",    "max",          "best_1rm_kg"),
    AggSpec("potencia",  "max",          "max_power_w"),
    AggSpec("vm",        "avg",          "avg_vm_ms",   round_scale=3),
    AggSpec("vmp",       "avg",          "avg_vmp_ms",  round_scale=3),
    AggSpec("vmax",      "avg",          "avg_vmax_ms", round_scale=3),
    AggSpec("carga",     "max",          "max_carga_kg"),
    AggSpec("*",         "count",        "total_reps"),
    AggSpec("serie",     "countDistinct","total_series"),
]

_JUMPING_AGGS = [
    AggSpec("altura_cm",          "max", "best_altura_cm"),
    AggSpec("altura_cm",          "avg", "avg_altura_cm",          round_scale=2),
    AggSpec("tiempo_vuelo_ms",    "avg", "avg_tiempo_vuelo_ms",    round_scale=1),
    AggSpec("tiempo_contacto_ms", "avg", "avg_tiempo_contacto_ms", round_scale=1),
    AggSpec("rsi",                "avg", "avg_rsi",                round_scale=3),
    AggSpec("*",                  "count", "total_saltos"),
]

ENTRENAMIENTOS_QUERY = CollectionQuery(
    name="entrenamientos",
    explode_column="data",
    subqueries=[
        SubQuery(
            filter_expr="dispositivo = 'encoder'",
            columns=_ENCODER_COLS,
            aggregations=_ENCODER_AGGS,
        ),
        SubQuery(
            filter_expr="dispositivo = 'jumping'",
            columns=_JUMPING_COLS,
            aggregations=_JUMPING_AGGS,
        ),
    ],
    group_by=["_athlete_id", "_athlete_name", "ejercicio"],
)


# ---------------------------------------------------------------------------
# progresos
# Firestore path: {uid}/{athleteDocId}/progresos/{exerciseId}
#
# Silver: cast numeric fields; expand evolucion1RM string into typed array.
# Gold:   derive improvement and progression metrics (no groupBy — already
#         one doc per exercise per athlete).
# ---------------------------------------------------------------------------

PROGRESOS_QUERY = CollectionQuery(
    name="progresos",
    casts=[
        CastSpec("valor1RM",        "double", "valor_1rm"),
        CastSpec("antiguoValor1RM", "double", "antiguo_valor_1rm"),
    ],
    split_arrays=[
        SplitArraySpec(
            source="evolucion1RM",
            separator=",",
            element_dtype="double",
            alias="evolucion_1rm_array",
        ),
    ],
    gold_derived=[
        DerivedSpec("improvement",        "round(valor_1rm - antiguo_valor_1rm, 2)"),
        DerivedSpec("progression_points", "size(evolucion_1rm_array)"),
        DerivedSpec("first_value",        "element_at(evolucion_1rm_array, 1)"),
        DerivedSpec("latest_value",       "element_at(evolucion_1rm_array, -1)"),
    ],
)


# ---------------------------------------------------------------------------
# perfiles
# Firestore path: {uid}/{athleteDocId}/perfiles/{profileDocId}
#
# Silver: cast regression coefficients; explode ``data`` (test-point rows)
#         into individual rows with typed columns.
# Gold:   derive profile quality and estimated 1RM (no groupBy).
# ---------------------------------------------------------------------------

_PERFIL_COLS = [
    ColumnSpec("test_index",   0, "integer"),
    ColumnSpec("carga_kg",     1, "double"),
    ColumnSpec("velocidad_ms", 2, "double"),
    ColumnSpec("pct_1rm",      3, "double"),
    ColumnSpec("potencia_w",   4, "double"),
]

PERFILES_QUERY = CollectionQuery(
    name="perfiles",
    casts=[
        CastSpec("a",       "double", "a"),
        CastSpec("b",       "double", "b"),
        CastSpec("nuevoa",  "double", "nuevoa"),
        CastSpec("nuevob",  "double", "nuevob"),
        CastSpec("r2",      "double", "r2"),
        CastSpec("valorvel","double", "valorvel"),
        CastSpec("v100rm",  "double", "v100rm"),
    ],
    explode_column="data",
    subqueries=[
        SubQuery(columns=_PERFIL_COLS),  # no filter — all rows are test points
    ],
    gold_derived=[
        DerivedSpec(
            "profile_quality",
            "CASE WHEN r2 >= 0.95 THEN 'good' "
            "     WHEN r2 >= 0.85 THEN 'moderate' "
            "     ELSE 'poor' END",
        ),
        DerivedSpec("est_1rm_kg", "round(a * v100rm + b, 2)"),
    ],
)


# ---------------------------------------------------------------------------
# Registry — the single entry-point consumed by the pipeline
# ---------------------------------------------------------------------------

ADR_QUERIES: dict[str, CollectionQuery] = {
    "entrenamientos": ENTRENAMIENTOS_QUERY,
    "progresos":      PROGRESOS_QUERY,
    "perfiles":       PERFILES_QUERY,
}
