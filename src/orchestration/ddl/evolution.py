"""Schema evolution runner.

Principles:
- Auto-evolve silver/gold contract tables from ``tables.py`` using safe operations.
- Keep manual operations declarative and idempotent (no hardcoded one-off branches).
- Never drop columns automatically.

Run with:
    uv run python -m src.orchestration.ddl --evolution
"""
from __future__ import annotations

from collections.abc import Mapping
import argparse
import re
import shutil
from difflib import SequenceMatcher
from pathlib import Path
from typing import Any, TypedDict
from urllib.parse import unquote, urlparse

from loguru import logger

from ...utils.config import config
from ..flows.exercises.etl import canonical_exercise_id_sql
from .tables import all_tables

spark = config.get_spark()


class ManualChange(TypedDict):
    id: str
    table: str
    op: str
    params: dict[str, Any]


class EvolutionStats(TypedDict):
    auto_applied: int
    auto_skipped: int
    auto_planned: int
    manual_applied: int
    manual_skipped: int
    manual_planned: int
    rename_confirmed_proposed: int
    rename_possible_flagged: int
    rename_ambiguous_rejected: int
    warnings: int


class ColumnMeta(TypedDict):
    type: str | None
    nullable: bool | None


MANUAL_CHANGES: list[ManualChange] = [
    {
        "id": "gold_adr_jumping_sessions_drop_table_v01",
        "table": "gold.adr_jumping_sessions",
        "op": "drop_table",
        "params": {},
    },
    {
        "id": "bronze_raw_ingestion_log_set_tblproperties_column_mapping_v01",
        "table": "bronze.raw_ingestion_log",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "bronze_raw_ingestion_log_rename_row_count_to_byte_size_v01",
        "table": "bronze.raw_ingestion_log",
        "op": "rename_column",
        "params": {"old": "row_count", "new": "byte_size"},
    },
    {
        "id": "silver_adr_progress_set_tblproperties_column_mapping_v01",
        "table": "silver.adr_progress",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "silver_adr_progress_rename_evolucion1rm_to_progression_1rm_text_v01",
        "table": "silver.adr_progress",
        "op": "rename_column",
        "params": {"old": "evolucion1RM", "new": "progression_1rm_text"},
    },
    {
        "id": "silver_adr_progress_rename_fecha_to_record_date_v01",
        "table": "silver.adr_progress",
        "op": "rename_column",
        "params": {"old": "fecha", "new": "record_date"},
    },
    {
        "id": "silver_adr_progress_rename_fila_to_record_row_v01",
        "table": "silver.adr_progress",
        "op": "rename_column",
        "params": {"old": "fila", "new": "record_row"},
    },
    {
        "id": "silver_adr_progress_cast_record_date_to_timestamp_v01",
        "table": "silver.adr_progress",
        "op": "cast_column",
        "params": {
            "column": "record_date",
            "target_type": "TIMESTAMP",
            "expression": "try_cast({column} AS TIMESTAMP)",
        },
    },
    {
        "id": "gold_adr_progress_set_tblproperties_column_mapping_v01",
        "table": "gold.adr_progress",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "gold_adr_progress_cast_record_date_to_timestamp_v01",
        "table": "gold.adr_progress",
        "op": "cast_column",
        "params": {
            "column": "record_date",
            "target_type": "TIMESTAMP",
            "expression": "try_cast({column} AS TIMESTAMP)",
        },
    },
    {
        "id": "gold_adr_encoder_sessions_drop_rebuild_incompatible_v03",
        "table": "gold.adr_encoder_sessions",
        "op": "drop_table_if_schema_mismatch",
        "params": {
            "column_types": {"exercise_id": "INT"},
            "absent_columns": ["exercise"],
            "delete_storage_path": True,
        },
    },
    {
        "id": "gold_adr_encoder_sessions_set_tblproperties_column_mapping_v01",
        "table": "gold.adr_encoder_sessions",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "gold_adr_encoder_sessions_cast_exercise_id_to_int_v01",
        "table": "gold.adr_encoder_sessions",
        "op": "cast_column",
        "params": {
            "column": "exercise_id",
            "source_column": "exercise",
            "target_type": "INT",
            "expression": canonical_exercise_id_sql("{source_column}"),
        },
    },
    {
        "id": "gold_adr_encoder_sessions_drop_exercise_v01",
        "table": "gold.adr_encoder_sessions",
        "op": "drop_column",
        "params": {"column": "exercise"},
    },
    {
        "id": "gold_adr_encoder_sessions_cast_exercise_id_long_to_int_v02",
        "table": "gold.adr_encoder_sessions",
        "op": "cast_column",
        "params": {
            "column": "exercise_id",
            "target_type": "INT",
            "expression": (
                "CASE WHEN try_cast({column} AS INT) IS NOT NULL "
                "THEN try_cast({column} AS INT) "
                f"ELSE {canonical_exercise_id_sql('{column}')} END"
            ),
        },
    },
    {
        "id": "gold_exercises_set_tblproperties_column_mapping_v01",
        "table": "gold.exercises",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "gold_exercises_cast_exercise_id_to_int_v01",
        "table": "gold.exercises",
        "op": "cast_column",
        "params": {
            "column": "exercise_id",
            "source_column": "name",
            "target_type": "INT",
            "expression": canonical_exercise_id_sql("{source_column}"),
        },
    },
    {
        "id": "silver_rfea_ranking_set_tblproperties_column_mapping_v01",
        "table": "silver.rfea_ranking",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "silver_rfea_ranking_rename_athlete_id_to_rfea_athlete_id_v01",
        "table": "silver.rfea_ranking",
        "op": "rename_column",
        "params": {"old": "athlete_id", "new": "rfea_athlete_id"},
    },
    {
        "id": "silver_rfea_ranking_drop_duplicate_athlete_id_v01",
        "table": "silver.rfea_ranking",
        "op": "drop_column",
        "params": {"column": "athlete_id"},
    },
    {
        "id": "silver_sprint_trials_set_tblproperties_column_mapping_v01",
        "table": "silver.sprint_trials",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
    {
        "id": "silver_sprint_trials_cast_date_to_timestamp_v01",
        "table": "silver.sprint_trials",
        "op": "cast_column",
        "params": {
            "column": "date",
            "target_type": "TIMESTAMP",
            "expression": (
                "coalesce("
                "try_to_timestamp({column}, 'yyyy/MM/dd HH:mm:ss'), "
                "try_to_timestamp({column}, 'yyyy/MM/dd'), "
                "try_cast({column} AS TIMESTAMP)"
                ")"
            ),
        },
    },
    {
        "id": "gold_sprint_trials_drop_rebuild_incompatible_v01",
        "table": "gold.sprint_trials",
        "op": "drop_table_if_schema_mismatch",
        "params": {
            "column_types": {
                "trial_id": "STRING",
                "athlete_id": "INT",
                "date": "TIMESTAMP",
                "test_name": "STRING",
                "start_distance": "DOUBLE",
                "end_distance": "DOUBLE",
                "checkpoint_count": "INT",
            },
            "absent_columns": [
                "split_time",
                "finish_time",
                "split_distance",
                "second_split_time",
                "first_segment_distance",
                "second_segment_distance",
                "total_distance",
                "velocity_split",
                "velocity_finish",
                "velocity_average",
                "acceleration",
                "split_ratio",
                "velocity_gain",
                "velocity_gain_pct",
                "acceleration_from_rest_split",
                "acceleration_from_rest_full",
            ],
            "exact_columns": [
                "trial_id",
                "athlete_id",
                "date",
                "test_name",
                "start_distance",
                "end_distance",
                "checkpoint_count",
            ],
            "delete_storage_path": True,
        },
    },
    {
        "id": "gold_sprint_segments_drop_rebuild_incompatible_v01",
        "table": "gold.sprint_segments",
        "op": "drop_table_if_schema_mismatch",
        "params": {
            "column_types": {
                "segment_id": "STRING",
                "trial_id": "STRING",
                "start_checkpoint_index": "INT",
                "end_checkpoint_index": "INT",
                "segment_index": "INT",
                "start_distance": "DOUBLE",
                "end_distance": "DOUBLE",
                "segment_distance": "DOUBLE",
                "segment_time": "DOUBLE",
                "segment_type": "STRING",
                "average_velocity": "DOUBLE",
                "acceleration_from_rest": "DOUBLE",
                "velocity_gain_previous": "DOUBLE",
                "velocity_gain_previous_pct": "DOUBLE",
                "velocity_gain_prior_average": "DOUBLE",
                "is_adjacent": "BOOLEAN",
                "is_full_trial": "BOOLEAN",
            },
            "absent_columns": [],
            "exact_columns": [
                "segment_id",
                "trial_id",
                "start_checkpoint_index",
                "end_checkpoint_index",
                "segment_index",
                "start_distance",
                "end_distance",
                "segment_distance",
                "segment_time",
                "segment_type",
                "average_velocity",
                "acceleration_from_rest",
                "velocity_gain_previous",
                "velocity_gain_previous_pct",
                "velocity_gain_prior_average",
                "is_adjacent",
                "is_full_trial",
            ],
            "delete_storage_path": True,
        },
    },
    {
        "id": "gold_sprint_trials_set_tblproperties_column_mapping_v01",
        "table": "gold.sprint_trials",
        "op": "set_tblproperties",
        "params": {
            "properties": {
                "delta.columnMapping.mode": "name",
                "delta.minReaderVersion": "2",
                "delta.minWriterVersion": "5",
            }
        },
    },
]

SILVER_TIMESTAMP_COLUMNS: dict[str, tuple[str, ...]] = {
    "silver.athletes": ("_updated_at",),
    "silver.sprint_trials": ("_updated_at",),
    "silver.adr_encoder_sessions": ("_updated_at",),
    "silver.adr_jumping_sessions": ("_updated_at",),
    "silver.adr_progress": ("_updated_at",),
    "silver.adr_velocity_profiles": ("_updated_at",),
    "silver.rfea_ranking": ("_updated_at", "fetched_at"),
    "silver.rfea_ranking_state": ("_updated_at", "last_crawled_at"),
}

_COLUMN_MAPPING_PROPERTIES = {
    "delta.columnMapping.mode": "name",
    "delta.minReaderVersion": "2",
    "delta.minWriterVersion": "5",
}
_tables_with_column_mapping = {
    change["table"]
    for change in MANUAL_CHANGES
    if change["op"] == "set_tblproperties"
    and change["params"].get("properties", {}).get("delta.columnMapping.mode") == "name"
}
for _table, _columns in SILVER_TIMESTAMP_COLUMNS.items():
    _id_prefix = _table.replace(".", "_")
    if _table not in _tables_with_column_mapping:
        MANUAL_CHANGES.append(
            {
                "id": f"{_id_prefix}_set_tblproperties_column_mapping_for_timestamps_v01",
                "table": _table,
                "op": "set_tblproperties",
                "params": {"properties": dict(_COLUMN_MAPPING_PROPERTIES)},
            }
        )
    for _column in _columns:
        MANUAL_CHANGES.append(
            {
                "id": f"{_id_prefix}_cast_{_column}_to_timestamp_v01",
                "table": _table,
                "op": "cast_column",
                "params": {
                    "column": _column,
                    "target_type": "TIMESTAMP",
                    "expression": "try_cast({column} AS TIMESTAMP)",
                },
            }
        )


MANUAL_RENAME_ALIASES: dict[str, dict[str, str]] = {
    "silver.adr_progress": {
        "evolucion1RM": "progression_1rm_text",
        "fecha": "record_date",
        "fila": "record_row",
    },
    "silver.rfea_ranking": {
        "athlete_id": "rfea_athlete_id",
    },
}


NAME_SYNONYMS: dict[str, set[str]] = {
    "fecha": {"date", "record"},
    "fila": {"row", "record"},
    "evolucion": {"progression"},
    "rm": {"rm", "1rm"},
}


def _parse_contract_columns(columns_ddl: str) -> dict[str, str]:
    definitions: dict[str, str] = {}
    for line in columns_ddl.splitlines():
        definition = line.strip().rstrip(",")
        if not definition:
            continue
        col_name = definition.split()[0]
        definitions[col_name] = definition
    return definitions


def _parse_contract_meta(columns_ddl: str) -> dict[str, ColumnMeta]:
    meta: dict[str, ColumnMeta] = {}
    for line in columns_ddl.splitlines():
        definition = line.strip().rstrip(",")
        if not definition:
            continue
        parts = definition.split()
        if not parts:
            continue
        col_name = parts[0]
        col_type = parts[1].upper() if len(parts) > 1 else None
        nullable = None
        upper_def = definition.upper()
        if "NOT NULL" in upper_def:
            nullable = False
        meta[col_name] = {"type": col_type, "nullable": nullable}
    return meta


def _pending_rename_targets(table: str) -> set[str]:
    targets: set[str] = set()
    for change in MANUAL_CHANGES:
        if change.get("table") != table:
            continue
        params = change.get("params", {})
        if change.get("op") == "rename_column":
            target = str(params.get("new", "")).strip()
        elif change.get("op") == "cast_column":
            target = str(params.get("column", "")).strip()
        else:
            target = ""
        if target:
            targets.add(target)
    return targets


def _live_column_meta(table: str) -> dict[str, ColumnMeta]:
    meta: dict[str, ColumnMeta] = {}
    dataframe = spark.table(table)
    schema = getattr(dataframe, "schema", None)
    fields = getattr(schema, "fields", None)
    if fields is None:
        for column in dataframe.columns:
            meta[column] = {"type": None, "nullable": None}
        return meta

    for field in fields:
        data_type = getattr(field, "dataType", None)
        meta[field.name] = {
            "type": str(data_type).upper() if data_type is not None else None,
            "nullable": getattr(field, "nullable", None),
        }
    return meta


def _tokenize_name(name: str) -> set[str]:
    split_on_case = re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", name)
    tokens = [token for token in re.split(r"[^A-Za-z0-9]+", split_on_case.lower()) if token]
    expanded: set[str] = set(tokens)
    for token in tokens:
        expanded.update(NAME_SYNONYMS.get(token, set()))
    return expanded


def _name_similarity(left: str, right: str) -> float:
    return SequenceMatcher(a=left.lower(), b=right.lower()).ratio()


def _rename_score(
    old: str,
    new: str,
    live_meta: dict[str, ColumnMeta],
    expected_meta: dict[str, ColumnMeta],
    alias_map: dict[str, str],
    expected_columns: set[str],
) -> int:
    score = 0
    old_type = live_meta.get(old, {}).get("type")
    new_type = expected_meta.get(new, {}).get("type")
    if old_type and new_type and old_type == new_type:
        score += 45

    old_nullable = live_meta.get(old, {}).get("nullable")
    new_nullable = expected_meta.get(new, {}).get("nullable")
    if old_nullable is not None and new_nullable is not None and old_nullable >= new_nullable:
        score += 20

    if _name_similarity(old, new) >= 0.92:
        score += 20

    old_tokens = _tokenize_name(old)
    new_tokens = _tokenize_name(new)
    if old_tokens and new_tokens and old_tokens.intersection(new_tokens):
        score += 10

    if alias_map.get(old) == new:
        score += 15

    if old in expected_columns and new in expected_columns:
        score -= 30

    if any(marker in new.lower() for marker in ("_pct", "_score")) and not any(
        marker in old.lower() for marker in ("_pct", "_score")
    ):
        score -= 25

    return score


def _infer_rename_proposals(
    table: str,
    live_columns: set[str],
    expected_columns: set[str],
    live_meta: dict[str, ColumnMeta],
    expected_meta: dict[str, ColumnMeta],
    manual_aliases: dict[str, dict[str, str]],
) -> dict[str, list[dict[str, Any]]]:
    removed_candidates = sorted(live_columns - expected_columns)
    added_candidates = sorted(expected_columns - live_columns)
    alias_map = manual_aliases.get(table, {})

    scored: list[dict[str, Any]] = []
    for old in removed_candidates:
        for new in added_candidates:
            scored.append(
                {
                    "old": old,
                    "new": new,
                    "score": _rename_score(
                        old,
                        new,
                        live_meta,
                        expected_meta,
                        alias_map,
                        expected_columns,
                    ),
                }
            )

    scored.sort(key=lambda item: item["score"], reverse=True)
    used_old: set[str] = set()
    used_new: set[str] = set()
    confirmed: list[dict[str, Any]] = []
    possible: list[dict[str, Any]] = []
    ambiguous_rejected = 0

    for candidate in scored:
        old = candidate["old"]
        new = candidate["new"]
        if old in used_old or new in used_new:
            ambiguous_rejected += 1
            continue

        if candidate["score"] >= 90:
            confirmed.append(candidate)
            used_old.add(old)
            used_new.add(new)
        elif candidate["score"] >= 70:
            possible.append(candidate)

    return {
        "confirmed": confirmed,
        "possible": possible,
        "ambiguous_rejected": [{"count": ambiguous_rejected}],
    }


def _auto_add_missing_columns(table: str, columns_ddl: str, dry_run: bool = False) -> str:
    if not spark.catalog.tableExists(table):
        logger.warning(f"Skip auto-evolution (table missing): {table}")
        return "warning"

    live_meta = _live_column_meta(table)
    existing = set(live_meta.keys())
    expected = _parse_contract_columns(columns_ddl)
    expected_meta = _parse_contract_meta(columns_ddl)
    pending_rename_targets = _pending_rename_targets(table)
    missing_defs = [
        definition
        for col, definition in expected.items()
        if col not in existing and col not in pending_rename_targets
    ]

    proposals = _infer_rename_proposals(
        table=table,
        live_columns=existing,
        expected_columns=set(expected.keys()),
        live_meta=live_meta,
        expected_meta=expected_meta,
        manual_aliases=MANUAL_RENAME_ALIASES,
    )

    if proposals["confirmed"] or proposals["possible"]:
        logger.info(
            "Rename inference [{}] confirmed={} possible={} ambiguous_rejected={}",
            table,
            proposals["confirmed"],
            proposals["possible"],
            proposals["ambiguous_rejected"][0]["count"],
        )

    if not missing_defs:
        logger.info(f"Skip auto-evolution (schema already aligned): {table}")
        return "skipped"

    action = f"ADD COLUMNS ({', '.join(missing_defs)})"
    if dry_run:
        logger.info(f"[DRY-RUN] Auto-evolve {table}: {action}")
        return "planned"

    spark.sql(f"ALTER TABLE {table} {action}")
    logger.info(f"Auto-evolved {table}: {action}")
    return "applied"


def _sql_literal(value: str) -> str:
    return value.replace("'", "''")


def _apply_set_tblproperties(table: str, params: Mapping[str, Any], dry_run: bool = False) -> str:
    properties = params.get("properties")
    if not isinstance(properties, Mapping) or not properties:
        logger.warning(f"Skip manual change (invalid properties): {table}")
        return "warning"

    assignments = ", ".join(
        f"'{_sql_literal(str(key))}' = '{_sql_literal(str(val))}'"
        for key, val in properties.items()
    )
    action = f"SET TBLPROPERTIES ({assignments})"
    if dry_run:
        logger.info(f"[DRY-RUN] Manual change on {table}: {action}")
        return "planned"

    spark.sql(f"ALTER TABLE {table} {action}")
    logger.info(f"Applied manual change on {table}: {action}")
    return "applied"


def _apply_rename_column(table: str, params: Mapping[str, Any], dry_run: bool = False) -> str:
    old = str(params.get("old", "")).strip()
    new = str(params.get("new", "")).strip()
    if not old or not new:
        logger.warning(f"Skip manual change (invalid rename params): {table}")
        return "warning"

    existing = set(spark.table(table).columns)
    if old not in existing and new not in existing:
        logger.warning(
            f"Skip manual change (source and target missing) on {table}: {old} -> {new}"
        )
        return "warning"

    if old not in existing and new in existing:
        logger.info(f"Skip manual change (already applied) on {table}: {old} -> {new}")
        return "skipped"

    if old in existing and new in existing:
        logger.info(
            f"Skip manual change (target already exists) on {table}: {old} -> {new}"
        )
        return "skipped"

    action = f"RENAME COLUMN {old} TO {new}"
    if dry_run:
        logger.info(f"[DRY-RUN] Manual change on {table}: {action}")
        return "planned"

    spark.sql(f"ALTER TABLE {table} {action}")
    logger.info(f"Applied manual change on {table}: {action}")
    return "applied"


def _apply_drop_column(table: str, params: Mapping[str, Any], dry_run: bool = False) -> str:
    column = str(params.get("column", "")).strip()
    if not column:
        logger.warning(f"Skip manual change (invalid drop params): {table}")
        return "warning"

    existing = set(spark.table(table).columns)
    if column not in existing:
        logger.info(f"Skip manual change (already applied) on {table}: DROP COLUMN {column}")
        return "skipped"

    action = f"DROP COLUMN {column}"
    if dry_run:
        logger.info(f"[DRY-RUN] Manual change on {table}: {action}")
        return "planned"

    spark.sql(f"ALTER TABLE {table} {action}")
    logger.info(f"Applied manual change on {table}: {action}")
    return "applied"


def _is_target_type(live_type: str | None, target_type: str) -> bool:
    if live_type is None:
        return False
    normalized = live_type.upper().replace("TYPE()", "")
    aliases = {
        "INTEGER": "INT",
        "LONG": "BIGINT",
        "BOOLEAN": "BOOLEAN",
        "DOUBLE": "DOUBLE",
        "FLOAT": "FLOAT",
        "STRING": "STRING",
        "TIMESTAMP": "TIMESTAMP",
        "DATE": "DATE",
    }
    return aliases.get(normalized, normalized) == target_type.upper()


def _apply_cast_column(table: str, params: Mapping[str, Any], dry_run: bool = False) -> str:
    column = str(params.get("column", "")).strip()
    source_column = str(params.get("source_column", column)).strip()
    target_type = str(params.get("target_type", "")).strip().upper()
    expression_template = str(params.get("expression", "")).strip()
    if (
        not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column)
        or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", source_column)
        or not re.fullmatch(r"[A-Z][A-Z0-9_]*(?:\(\d+(?:,\s*\d+)?\))?", target_type)
        or (
            "{column}" not in expression_template
            and "{source_column}" not in expression_template
        )
    ):
        logger.warning(f"Skip manual change (invalid cast params): {table}")
        return "warning"

    temporary = f"{column}__evolution_{target_type.lower()}"
    quoted_column = f"`{column}`"
    quoted_source_column = f"`{source_column}`"
    quoted_temporary = f"`{temporary}`"
    expression = expression_template.replace("{column}", quoted_column).replace(
        "{source_column}", quoted_source_column
    )
    live_meta = _live_column_meta(table)

    if column in live_meta and _is_target_type(live_meta[column]["type"], target_type):
        logger.info(
            f"Skip manual change (already applied) on {table}: "
            f"CAST COLUMN {column} TO {target_type}"
        )
        return "skipped"

    if column not in live_meta:
        if temporary in live_meta and _is_target_type(
            live_meta[temporary]["type"], target_type
        ):
            action = f"RENAME COLUMN {quoted_temporary} TO {quoted_column}"
            if dry_run:
                logger.info(f"[DRY-RUN] Resume manual change on {table}: {action}")
                return "planned"
            spark.sql(f"ALTER TABLE {table} {action}")
            logger.info(f"Resumed manual change on {table}: {action}")
            return "applied"

        logger.warning(
            f"Skip manual change (source column missing) on {table}: "
            f"CAST COLUMN {column} TO {target_type}"
        )
        return "warning"

    if source_column != column and source_column not in live_meta:
        logger.warning(
            f"Skip manual change (source column missing) on {table}: "
            f"CAST COLUMN {column} TO {target_type} USING {source_column}"
        )
        return "warning"

    if temporary in live_meta and not _is_target_type(
        live_meta[temporary]["type"], target_type
    ):
        logger.warning(
            f"Skip manual change (temporary column has wrong type) on {table}: "
            f"{temporary}"
        )
        return "warning"

    if dry_run:
        logger.info(
            f"[DRY-RUN] Manual change on {table}: CAST COLUMN {column} TO {target_type}"
        )
        return "planned"

    invalid_query = (
        f"SELECT COUNT(*) AS invalid_count FROM {table} "
        f"WHERE {quoted_column} IS NOT NULL AND {expression} IS NULL"
    )
    invalid_row = spark.sql(invalid_query).first()
    invalid_count = int(invalid_row["invalid_count"])
    if invalid_count:
        raise ValueError(
            f"Cannot cast {table}.{column} to {target_type}: "
            f"{invalid_count} values cannot be converted"
        )

    if temporary not in live_meta:
        spark.sql(
            f"ALTER TABLE {table} ADD COLUMNS ({quoted_temporary} {target_type})"
        )
    spark.sql(f"UPDATE {table} SET {quoted_temporary} = {expression}")
    spark.sql(f"ALTER TABLE {table} DROP COLUMN {quoted_column}")
    spark.sql(
        f"ALTER TABLE {table} RENAME COLUMN {quoted_temporary} TO {quoted_column}"
    )
    logger.info(f"Applied manual change on {table}: CAST COLUMN {column} TO {target_type}")
    return "applied"


def _apply_drop_table(table: str, dry_run: bool = False) -> str:
    action = f"DROP TABLE IF EXISTS {table}"
    if dry_run:
        logger.info(f"[DRY-RUN] Manual change on {table}: DROP TABLE")
        return "planned"
    spark.sql(action)
    logger.info(f"Applied manual change on {table}: DROP TABLE")
    return "applied"


def _table_storage_path(table: str) -> Path:
    schema, table_name = table.rsplit(".", 1) if "." in table else ("default", table)
    warehouse_dir = spark.conf.get("spark.sql.warehouse.dir").rstrip("/")
    parsed = urlparse(warehouse_dir)
    if parsed.scheme == "file":
        parsed_path = unquote(parsed.path)
        if re.fullmatch(r"/[A-Za-z]:/.*", parsed_path):
            parsed_path = parsed_path[1:]
        base = Path(parsed_path)
    else:
        base = Path(warehouse_dir)
    return base / schema / table_name


def _delete_table_storage_path(table: str, dry_run: bool = False) -> str:
    path = _table_storage_path(table)
    action = f"DELETE STORAGE PATH {path}"
    if dry_run:
        logger.info(f"[DRY-RUN] Manual change on {table}: {action}")
        return "planned"
    if not path.exists():
        logger.info(
            f"Skip manual change (storage path already absent) on {table}: {path}"
        )
        return "skipped"
    shutil.rmtree(path)
    logger.info(f"Applied manual change on {table}: {action}")
    return "applied"


def _apply_drop_table_if_schema_mismatch(
    table: str,
    params: Mapping[str, Any],
    dry_run: bool = False,
) -> str:
    column_types = params.get("column_types", {})
    absent_columns = params.get("absent_columns", [])
    has_exact_columns = "exact_columns" in params
    exact_columns = params.get("exact_columns")
    valid_column_types = (
        isinstance(column_types, Mapping)
        and all(
            isinstance(column, str)
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column)
            and isinstance(target_type, str)
            and re.fullmatch(
                r"[A-Z][A-Z0-9_]*(?:\(\d+(?:,\s*\d+)?\))?",
                target_type.strip().upper(),
            )
            for column, target_type in column_types.items()
        )
    )
    valid_absent_columns = (
        isinstance(absent_columns, list)
        and all(
            isinstance(column, str)
            and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column)
            for column in absent_columns
        )
    )
    valid_exact_columns = (
        not has_exact_columns
        or (
            isinstance(exact_columns, list)
            and all(
                isinstance(column, str)
                and re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", column)
                for column in exact_columns
            )
            and len(exact_columns) == len(set(exact_columns))
        )
    )
    if (
        not valid_column_types
        or not valid_absent_columns
        or not valid_exact_columns
    ):
        logger.warning(f"Skip manual change (invalid drop mismatch params): {table}")
        return "warning"

    exact_column_set = set(exact_columns) if has_exact_columns else set()
    if has_exact_columns and (
        exact_column_set.intersection(absent_columns)
        or not set(column_types).issubset(exact_column_set)
    ):
        logger.warning(f"Skip manual change (invalid drop mismatch params): {table}")
        return "warning"

    live_meta = _live_column_meta(table)
    absent_match = all(column not in live_meta for column in absent_columns)
    type_mismatch = any(
        column not in live_meta
        or not _is_target_type(live_meta[column]["type"], target_type)
        for column, target_type in column_types.items()
    )
    if has_exact_columns:
        schema_compatible = (
            absent_match
            and set(live_meta) == exact_column_set
            and not type_mismatch
        )
    else:
        schema_compatible = not absent_match or not type_mismatch

    if schema_compatible:
        logger.info(
            f"Skip manual change (schema already compatible) on {table}: DROP TABLE"
        )
        return "skipped"

    result = _apply_drop_table(table, dry_run=dry_run)
    if result in {"applied", "planned"} and params.get("delete_storage_path") is True:
        _delete_table_storage_path(table, dry_run=dry_run)
    return result


def _apply_manual_change(change: ManualChange, dry_run: bool = False) -> str:
    table = change["table"]
    op = change["op"]
    if op in {"drop_table", "drop_table_if_schema_mismatch"}:
        if not spark.catalog.tableExists(table):
            logger.info(f"Skip manual change (already applied): {change['id']} ({table})")
            return "skipped"
    if op == "drop_table":
        return _apply_drop_table(table, dry_run=dry_run)

    if not spark.catalog.tableExists(table):
        logger.warning(f"Skip manual change (table missing): {change['id']} ({table})")
        return "warning"

    params = change.get("params", {})

    if op == "set_tblproperties":
        return _apply_set_tblproperties(table, params, dry_run=dry_run)
    if op == "rename_column":
        return _apply_rename_column(table, params, dry_run=dry_run)
    if op == "drop_column":
        return _apply_drop_column(table, params, dry_run=dry_run)
    if op == "cast_column":
        return _apply_cast_column(table, params, dry_run=dry_run)
    if op == "drop_table_if_schema_mismatch":
        return _apply_drop_table_if_schema_mismatch(table, params, dry_run=dry_run)

    logger.warning(f"Skip manual change (unsupported op): {change['id']} op={op}")
    return "warning"


def _summarize_action(message: str) -> str | None:
    prefixes = (
        "[DRY-RUN] Auto-evolve ",
        "[DRY-RUN] Manual change on ",
        "[DRY-RUN] Resume manual change on ",
        "Auto-evolved ",
        "Applied manual change on ",
        "Resumed manual change on ",
    )
    for prefix in prefixes:
        if message.startswith(prefix):
            return message.removeprefix(prefix)
    return None


def _log_summary(
    *,
    dry_run: bool,
    stats: EvolutionStats,
    events: list[tuple[int, str]],
) -> None:
    changes = [
        action
        for _, message in events
        if (action := _summarize_action(message)) is not None
    ]
    warnings = [message for level, message in events if level >= 30]
    skipped = stats["auto_skipped"] + stats["manual_skipped"]
    mode = "DRY-RUN" if dry_run else "APPLY"
    change_label = "Planned changes" if dry_run else "Applied changes"

    lines = [f"Evolution summary [{mode}]", f"{change_label} ({len(changes)})"]
    lines.extend(f"- {change}" for change in changes)
    if not changes:
        lines.append("- None")

    lines.append(f"Warnings ({len(warnings)})")
    lines.extend(f"- {warning}" for warning in warnings)
    if not warnings:
        lines.append("- None")

    lines.append(f"Already applied / skipped ({skipped})")
    logger.info("\n".join(lines))


def run(dry_run: bool = False) -> EvolutionStats:
    stats: EvolutionStats = {
        "auto_applied": 0,
        "auto_skipped": 0,
        "auto_planned": 0,
        "manual_applied": 0,
        "manual_skipped": 0,
        "manual_planned": 0,
        "rename_confirmed_proposed": 0,
        "rename_possible_flagged": 0,
        "rename_ambiguous_rejected": 0,
        "warnings": 0,
    }

    events: list[tuple[int, str]] = []
    sink_id = logger.add(
        lambda message: events.append(
            (message.record["level"].no, message.record["message"])
        ),
        level="INFO",
        filter=lambda record: record["name"] == __name__,
    )
    try:
        for table, columns_ddl in all_tables().items():
            if spark.catalog.tableExists(table):
                live_meta = _live_column_meta(table)
                proposals = _infer_rename_proposals(
                    table=table,
                    live_columns=set(live_meta.keys()),
                    expected_columns=set(_parse_contract_columns(columns_ddl).keys()),
                    live_meta=live_meta,
                    expected_meta=_parse_contract_meta(columns_ddl),
                    manual_aliases=MANUAL_RENAME_ALIASES,
                )
                stats["rename_confirmed_proposed"] += len(proposals["confirmed"])
                stats["rename_possible_flagged"] += len(proposals["possible"])
                stats["rename_ambiguous_rejected"] += proposals["ambiguous_rejected"][0][
                    "count"
                ]

            result = _auto_add_missing_columns(table, columns_ddl, dry_run=dry_run)
            if result == "applied":
                stats["auto_applied"] += 1
            elif result == "skipped":
                stats["auto_skipped"] += 1
            elif result == "planned":
                stats["auto_planned"] += 1
            else:
                stats["warnings"] += 1

        dropped_tables: set[str] = set()
        for change in MANUAL_CHANGES:
            table = change["table"]
            if table in dropped_tables:
                logger.info(
                    f"Skip manual change (table dropped in this run): {change['id']} ({table})"
                )
                stats["manual_skipped"] += 1
                continue

            result = _apply_manual_change(change, dry_run=dry_run)
            if result == "applied":
                stats["manual_applied"] += 1
            elif result == "skipped":
                stats["manual_skipped"] += 1
            elif result == "planned":
                stats["manual_planned"] += 1
            else:
                stats["warnings"] += 1
            if (
                result in {"applied", "planned"}
                and change["op"] in {"drop_table", "drop_table_if_schema_mismatch"}
            ):
                dropped_tables.add(table)
    finally:
        logger.remove(sink_id)

    _log_summary(dry_run=dry_run, stats=stats, events=events)
    return stats


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="ddl.evolution")
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Show planned ALTER operations without executing them",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    run(dry_run=args.dry_run)
