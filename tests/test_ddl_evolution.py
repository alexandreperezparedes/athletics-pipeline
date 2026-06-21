"""Tests for DDL evolution runner behavior."""

import pytest

from src.orchestration.ddl import evolution


class _FakeCatalog:
    def __init__(self, existing_tables):
        self._existing_tables = set(existing_tables)

    def tableExists(self, table):
        return table in self._existing_tables


class _FakeTable:
    def __init__(self, columns):
        self.columns = columns


class _FakeSpark:
    def __init__(self, table_columns, invalid_count=0, warehouse_dir=None):
        self._table_columns = table_columns
        self.catalog = _FakeCatalog(table_columns.keys())
        self.conf = _FakeConf(warehouse_dir)
        self.sql_calls = []
        self.invalid_count = invalid_count

    def table(self, table):
        return _FakeTable(self._table_columns[table])

    def sql(self, query):
        self.sql_calls.append(query)
        return _FakeSqlResult(self.invalid_count)


class _FakeSqlResult:
    def __init__(self, invalid_count):
        self.invalid_count = invalid_count

    def first(self):
        return {"invalid_count": self.invalid_count}


class _FakeConf:
    def __init__(self, warehouse_dir):
        self._warehouse_dir = warehouse_dir

    def get(self, key):
        if key != "spark.sql.warehouse.dir":
            raise KeyError(key)
        return self._warehouse_dir


def test_drop_table_manual_change_is_idempotent(monkeypatch):
    fake = _FakeSpark({"gold.legacy": ["id"]})
    monkeypatch.setattr(evolution, "spark", fake)

    result = evolution._apply_manual_change(
        {
            "id": "drop_legacy",
            "table": "gold.legacy",
            "op": "drop_table",
            "params": {},
        }
    )

    assert result == "applied"
    assert fake.sql_calls == ["DROP TABLE IF EXISTS gold.legacy"]


def test_conditional_drop_table_only_applies_to_schema_mismatch(monkeypatch):
    fake = _FakeSpark({"gold.adr_encoder_sessions": ["session_id", "exercise_id"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "session_id": {"type": "STRING", "nullable": True},
            "exercise_id": {"type": "STRING", "nullable": True},
        },
    )

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_encoder_sessions",
            "table": "gold.adr_encoder_sessions",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"exercise_id": "INT"},
                "absent_columns": ["exercise"],
            },
        }
    )

    assert result == "applied"
    assert fake.sql_calls == ["DROP TABLE IF EXISTS gold.adr_encoder_sessions"]


def test_conditional_drop_table_can_delete_stale_storage_path(monkeypatch, tmp_path):
    warehouse_dir = tmp_path / "warehouse"
    stale_table_path = warehouse_dir / "gold" / "adr_encoder_sessions"
    stale_table_path.mkdir(parents=True)
    (stale_table_path / "_delta_log").mkdir()
    (stale_table_path / "part-00000.snappy.parquet").write_text("old")
    fake = _FakeSpark(
        {"gold.adr_encoder_sessions": ["session_id", "exercise_id"]},
        warehouse_dir=str(warehouse_dir),
    )
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "session_id": {"type": "STRING", "nullable": True},
            "exercise_id": {"type": "STRING", "nullable": True},
        },
    )

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_encoder_sessions",
            "table": "gold.adr_encoder_sessions",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"exercise_id": "INT"},
                "absent_columns": ["exercise"],
                "delete_storage_path": True,
            },
        }
    )

    assert result == "applied"
    assert fake.sql_calls == ["DROP TABLE IF EXISTS gold.adr_encoder_sessions"]
    assert not stale_table_path.exists()
    assert (warehouse_dir / "gold").exists()


def test_conditional_drop_table_skips_clean_schema(monkeypatch):
    fake = _FakeSpark({"gold.adr_encoder_sessions": ["session_id", "exercise_id"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "session_id": {"type": "STRING", "nullable": True},
            "exercise_id": {"type": "IntegerType()", "nullable": True},
        },
    )

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_encoder_sessions",
            "table": "gold.adr_encoder_sessions",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"exercise_id": "INT"},
                "absent_columns": ["exercise"],
            },
        }
    )

    assert result == "skipped"
    assert fake.sql_calls == []


def test_conditional_drop_table_without_exact_columns_preserves_legacy_predicate(
    monkeypatch,
):
    fake = _FakeSpark(
        {"gold.adr_encoder_sessions": ["session_id", "exercise_id", "exercise"]}
    )
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "session_id": {"type": "STRING", "nullable": True},
            "exercise_id": {"type": "IntegerType()", "nullable": True},
            "exercise": {"type": "STRING", "nullable": True},
        },
    )

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_encoder_sessions",
            "table": "gold.adr_encoder_sessions",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"exercise_id": "INT"},
                "absent_columns": ["exercise"],
            },
        }
    )

    assert result == "skipped"
    assert fake.sql_calls == []


def test_conditional_drop_table_applies_when_forbidden_column_exists(monkeypatch):
    fake = _FakeSpark({"gold.sprint_trials": ["trial_id", "velocity_split"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "trial_id": {"type": "STRING", "nullable": True},
            "velocity_split": {"type": "DOUBLE", "nullable": True},
        },
    )

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_sprint_trials",
            "table": "gold.sprint_trials",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"trial_id": "STRING"},
                "absent_columns": ["velocity_split"],
                "exact_columns": ["trial_id"],
            },
        }
    )

    assert result == "applied"
    assert fake.sql_calls == ["DROP TABLE IF EXISTS gold.sprint_trials"]


def test_conditional_drop_table_applies_when_exact_schema_has_extra_column(monkeypatch):
    fake = _FakeSpark(
        {"gold.sprint_segments": ["segment_id", "trial_id", "unexpected_metric"]}
    )
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "segment_id": {"type": "STRING", "nullable": True},
            "trial_id": {"type": "STRING", "nullable": True},
            "unexpected_metric": {"type": "DOUBLE", "nullable": True},
        },
    )

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_sprint_segments",
            "table": "gold.sprint_segments",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {
                    "segment_id": "STRING",
                    "trial_id": "STRING",
                },
                "absent_columns": [],
                "exact_columns": ["segment_id", "trial_id"],
            },
        }
    )

    assert result == "applied"
    assert fake.sql_calls == ["DROP TABLE IF EXISTS gold.sprint_segments"]


def test_conditional_drop_table_rejects_invalid_exact_columns(monkeypatch):
    fake = _FakeSpark({"gold.sprint_segments": ["segment_id"]})
    monkeypatch.setattr(evolution, "spark", fake)

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_sprint_segments",
            "table": "gold.sprint_segments",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"segment_id": "STRING"},
                "absent_columns": [],
                "exact_columns": ["segment-id"],
            },
        }
    )

    assert result == "warning"
    assert fake.sql_calls == []


def test_conditional_drop_table_rejects_non_string_exact_columns(monkeypatch):
    fake = _FakeSpark({"gold.sprint_segments": ["segment_id"]})
    monkeypatch.setattr(evolution, "spark", fake)

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_sprint_segments",
            "table": "gold.sprint_segments",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"segment_id": "STRING"},
                "absent_columns": [],
                "exact_columns": [{}],
            },
        }
    )

    assert result == "warning"
    assert fake.sql_calls == []


def test_conditional_drop_table_rejects_exact_and_absent_column_overlap(monkeypatch):
    fake = _FakeSpark({"gold.sprint_segments": ["segment_id"]})
    monkeypatch.setattr(evolution, "spark", fake)

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_sprint_segments",
            "table": "gold.sprint_segments",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {"segment_id": "STRING"},
                "absent_columns": ["segment_id"],
                "exact_columns": ["segment_id"],
            },
        }
    )

    assert result == "warning"
    assert fake.sql_calls == []


def test_conditional_drop_table_rejects_typed_column_missing_from_exact_columns(
    monkeypatch,
):
    fake = _FakeSpark({"gold.sprint_segments": ["segment_id"]})
    monkeypatch.setattr(evolution, "spark", fake)

    result = evolution._apply_manual_change(
        {
            "id": "drop_broken_sprint_segments",
            "table": "gold.sprint_segments",
            "op": "drop_table_if_schema_mismatch",
            "params": {
                "column_types": {
                    "segment_id": "STRING",
                    "trial_id": "STRING",
                },
                "absent_columns": [],
                "exact_columns": ["segment_id"],
            },
        }
    )

    assert result == "warning"
    assert fake.sql_calls == []


def test_evolution_skips_remaining_manual_changes_after_table_drop(monkeypatch):
    fake = _FakeSpark({"gold.adr_encoder_sessions": ["session_id", "exercise_id"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(evolution, "all_tables", lambda: {})
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "session_id": {"type": "STRING", "nullable": True},
            "exercise_id": {"type": "STRING", "nullable": True},
        },
    )
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
            {
                "id": "drop_broken_encoder_sessions",
                "table": "gold.adr_encoder_sessions",
                "op": "drop_table_if_schema_mismatch",
                "params": {
                    "column_types": {"exercise_id": "INT"},
                    "absent_columns": ["exercise"],
                },
            },
            {
                "id": "cast_after_drop",
                "table": "gold.adr_encoder_sessions",
                "op": "cast_column",
                "params": {
                    "column": "exercise_id",
                    "target_type": "INT",
                    "expression": "try_cast({column} AS INT)",
                },
            },
        ],
    )

    stats = evolution.run(dry_run=False)

    assert fake.sql_calls == ["DROP TABLE IF EXISTS gold.adr_encoder_sessions"]
    assert stats["manual_applied"] == 1
    assert stats["manual_skipped"] == 1
    assert stats["warnings"] == 0


def test_retired_adr_jump_table_has_drop_migration():
    dropped = {
        change["table"]
        for change in evolution.MANUAL_CHANGES
        if change["op"] == "drop_table"
    }

    assert "gold.adr_jumping_sessions" in dropped


def test_evolution_dry_run_plans_without_executing(monkeypatch):
    fake = _FakeSpark({"silver.sample": ["col_a"], "bronze.raw_ingestion_log": ["row_count"]})

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(evolution, "all_tables", lambda: {"silver.sample": "col_a STRING,\ncol_b STRING"})
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
            {
                "id": "rename_demo",
                "table": "bronze.raw_ingestion_log",
                "op": "rename_column",
                "params": {"old": "row_count", "new": "byte_size"},
            }
        ],
    )

    stats = evolution.run(dry_run=True)

    assert fake.sql_calls == []
    assert stats["auto_planned"] == 1
    assert stats["manual_planned"] == 1


def test_evolution_dry_run_logs_actionable_summary(monkeypatch):
    fake = _FakeSpark({"silver.sample": ["col_a"], "silver.missing_source": ["col_a"]})
    messages = []

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "all_tables",
        lambda: {"silver.sample": "col_a STRING,\ncol_b STRING"},
    )
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
            {
                "id": "rename_missing",
                "table": "silver.missing_source",
                "op": "rename_column",
                "params": {"old": "old_col", "new": "new_col"},
            }
        ],
    )

    sink_id = evolution.logger.add(lambda message: messages.append(message.record["message"]))
    try:
        evolution.run(dry_run=True)
    finally:
        evolution.logger.remove(sink_id)

    summary = messages[-1]
    assert summary.startswith("Evolution summary [DRY-RUN]")
    assert "Planned changes (1)" in summary
    assert "- silver.sample: ADD COLUMNS (col_b STRING)" in summary
    assert "Warnings (1)" in summary
    assert "- Skip manual change (source and target missing)" in summary
    assert "Already applied / skipped (0)" in summary


def test_evolution_executes_alter_when_not_dry_run(monkeypatch):
    fake = _FakeSpark({"silver.sample": ["col_a"]})

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(evolution, "all_tables", lambda: {"silver.sample": "col_a STRING,\ncol_b STRING"})
    monkeypatch.setattr(evolution, "MANUAL_CHANGES", [])

    stats = evolution.run(dry_run=False)

    assert len(fake.sql_calls) == 1
    assert "ALTER TABLE silver.sample ADD COLUMNS (col_b STRING)" in fake.sql_calls[0]
    assert stats["auto_applied"] == 1


def test_rename_skips_when_source_column_missing(monkeypatch):
    fake = _FakeSpark({"silver.sample": ["col_a"]})

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(evolution, "all_tables", lambda: {})
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
            {
                "id": "rename_missing_source",
                "table": "silver.sample",
                "op": "rename_column",
                "params": {"old": "does_not_exist", "new": "new_col"},
            }
        ],
    )

    stats = evolution.run(dry_run=False)

    assert fake.sql_calls == []
    assert stats["warnings"] == 1


def test_auto_add_missing_columns_skips_pending_rename_targets(monkeypatch):
    fake = _FakeSpark({"silver.adr_progress": ["evolucion1RM", "_updated_at"]})

    monkeypatch.setattr(evolution, "spark", fake)

    result = evolution._auto_add_missing_columns(
        "silver.adr_progress",
        "progression_1rm_text STRING,\nrecord_date DATE,\nrecord_row INT,\nnotes STRING,\n_updated_at TIMESTAMP",
        dry_run=False,
    )

    assert result == "applied"
    assert fake.sql_calls == [
        "ALTER TABLE silver.adr_progress ADD COLUMNS (notes STRING)"
    ]


def test_auto_add_missing_columns_skips_pending_cast_targets(monkeypatch):
    fake = _FakeSpark(
        {"silver.sprint_trials": ["date__evolution_timestamp", "split_time"]}
    )
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
            {
                "id": "silver_sprint_trials_cast_date_to_timestamp_v01",
                "table": "silver.sprint_trials",
                "op": "cast_column",
                "params": {"column": "date", "target_type": "TIMESTAMP"},
            }
        ],
    )

    result = evolution._auto_add_missing_columns(
        "silver.sprint_trials",
        "date TIMESTAMP,\nsplit_time DOUBLE",
        dry_run=False,
    )

    assert result == "skipped"
    assert fake.sql_calls == []


def test_evolution_sets_column_mapping_before_adr_progress_renames(monkeypatch):
    fake = _FakeSpark(
        {
            "silver.adr_progress": ["evolucion1RM", "fecha", "fila", "_updated_at"],
        }
    )

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "all_tables",
        lambda: {
            "silver.adr_progress": (
                "progression_1rm_text STRING,\nrecord_date DATE,\nrecord_row INT,\n_updated_at TIMESTAMP"
            )
        },
    )

    stats = evolution.run(dry_run=False)

    assert fake.sql_calls[0].startswith(
        "ALTER TABLE silver.adr_progress SET TBLPROPERTIES"
    )
    assert "'delta.columnMapping.mode' = 'name'" in fake.sql_calls[0]
    assert "ALTER TABLE silver.adr_progress RENAME COLUMN evolucion1RM TO progression_1rm_text" in fake.sql_calls[1]
    assert "ALTER TABLE silver.adr_progress RENAME COLUMN fecha TO record_date" in fake.sql_calls[2]
    assert "ALTER TABLE silver.adr_progress RENAME COLUMN fila TO record_row" in fake.sql_calls[3]
    assert stats["manual_applied"] == 5


def test_evolution_renames_rfea_athlete_id_without_auto_adding(monkeypatch):
    fake = _FakeSpark({"silver.rfea_ranking": ["athlete_id", "_updated_at"]})

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "all_tables",
        lambda: {"silver.rfea_ranking": "rfea_athlete_id STRING,\n_updated_at TIMESTAMP"},
    )
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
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
        ],
    )

    stats = evolution.run(dry_run=False)

    assert fake.sql_calls[0].startswith(
        "ALTER TABLE silver.rfea_ranking SET TBLPROPERTIES"
    )
    assert fake.sql_calls[1] == (
        "ALTER TABLE silver.rfea_ranking RENAME COLUMN athlete_id TO rfea_athlete_id"
    )
    assert not any("ADD COLUMNS" in call for call in fake.sql_calls)
    assert stats["manual_applied"] == 2


def test_evolution_drops_duplicate_rfea_athlete_id_source(monkeypatch):
    fake = _FakeSpark(
        {"silver.rfea_ranking": ["athlete_id", "rfea_athlete_id", "_updated_at"]}
    )

    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "all_tables",
        lambda: {"silver.rfea_ranking": "rfea_athlete_id STRING,\n_updated_at TIMESTAMP"},
    )
    monkeypatch.setattr(
        evolution,
        "MANUAL_CHANGES",
        [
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
        ],
    )

    stats = evolution.run(dry_run=False)

    assert fake.sql_calls[0].startswith(
        "ALTER TABLE silver.rfea_ranking SET TBLPROPERTIES"
    )
    assert "RENAME COLUMN athlete_id TO rfea_athlete_id" not in "\n".join(fake.sql_calls)
    assert fake.sql_calls[1] == "ALTER TABLE silver.rfea_ranking DROP COLUMN athlete_id"
    assert stats["manual_applied"] == 2
    assert stats["manual_skipped"] == 1


def test_silver_sprint_trial_date_has_guarded_timestamp_cast():
    casts = {
        (change["table"], change["params"]["column"]): change["params"]
        for change in evolution.MANUAL_CHANGES
        if change["op"] == "cast_column"
    }

    assert casts[("silver.sprint_trials", "date")]["target_type"] == "TIMESTAMP"


def test_gold_sprint_tables_have_destructive_schema_migrations():
    changes = {
        change["table"]: change
        for change in evolution.MANUAL_CHANGES
        if change["op"] == "drop_table_if_schema_mismatch"
        and change["table"] in {"gold.sprint_trials", "gold.sprint_segments"}
    }

    assert changes["gold.sprint_trials"]["params"] == {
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
    }
    assert changes["gold.sprint_segments"]["params"] == {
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
    }
    assert not any(
        change["op"] == "cast_column"
        and change["table"] in {"gold.sprint_trials", "gold.sprint_segments"}
        for change in evolution.MANUAL_CHANGES
    )


def test_adr_progress_dates_have_guarded_timestamp_casts_after_column_mapping():
    changes = evolution.MANUAL_CHANGES
    positions = {change["id"]: index for index, change in enumerate(changes)}
    casts = {
        (change["table"], change["params"]["column"]): change["params"]
        for change in changes
        if change["op"] == "cast_column"
        and change["table"] in {"silver.adr_progress", "gold.adr_progress"}
    }

    assert casts[("silver.adr_progress", "record_date")] == {
        "column": "record_date",
        "target_type": "TIMESTAMP",
        "expression": "try_cast({column} AS TIMESTAMP)",
    }
    assert casts[("gold.adr_progress", "record_date")] == casts[
        ("silver.adr_progress", "record_date")
    ]
    assert positions["silver_adr_progress_set_tblproperties_column_mapping_v01"] < positions[
        "silver_adr_progress_cast_record_date_to_timestamp_v01"
    ]
    assert positions["gold_adr_progress_set_tblproperties_column_mapping_v01"] < positions[
        "gold_adr_progress_cast_record_date_to_timestamp_v01"
    ]


def test_gold_adr_encoder_sessions_migrates_to_exercise_foreign_key():
    changes = evolution.MANUAL_CHANGES
    positions = {change["id"]: index for index, change in enumerate(changes)}
    encoder_changes = [
        change for change in changes if change["table"] == "gold.adr_encoder_sessions"
    ]

    assert any(
        change["op"] == "cast_column"
        and change["params"]["column"] == "exercise_id"
        and change["params"]["target_type"] == "INT"
        for change in encoder_changes
    )
    assert any(
        change["op"] == "drop_column" and change["params"]["column"] == "exercise"
        for change in encoder_changes
    )
    assert positions[
        "gold_adr_encoder_sessions_drop_rebuild_incompatible_v03"
    ] < positions["gold_adr_encoder_sessions_set_tblproperties_column_mapping_v01"]
    assert positions[
        "gold_adr_encoder_sessions_set_tblproperties_column_mapping_v01"
    ] < positions["gold_adr_encoder_sessions_cast_exercise_id_to_int_v01"]
    assert positions["gold_adr_encoder_sessions_cast_exercise_id_to_int_v01"] < positions[
        "gold_adr_encoder_sessions_drop_exercise_v01"
    ]
    assert positions["gold_adr_encoder_sessions_drop_exercise_v01"] < positions[
        "gold_adr_encoder_sessions_cast_exercise_id_long_to_int_v02"
    ]

    recovery_cast = next(
        change
        for change in encoder_changes
        if change["id"] == "gold_adr_encoder_sessions_cast_exercise_id_long_to_int_v02"
    )
    assert "try_cast({column} AS INT)" in recovery_cast["params"]["expression"]
    assert evolution.canonical_exercise_id_sql("{column}") in recovery_cast["params"][
        "expression"
    ]


def test_gold_exercises_migrates_identifier_to_int():
    changes = evolution.MANUAL_CHANGES
    positions = {change["id"]: index for index, change in enumerate(changes)}
    exercise_changes = [
        change for change in changes if change["table"] == "gold.exercises"
    ]

    assert any(
        change["op"] == "cast_column"
        and change["params"] == {
            "column": "exercise_id",
            "source_column": "name",
            "target_type": "INT",
            "expression": evolution.canonical_exercise_id_sql("{source_column}"),
        }
        for change in exercise_changes
    )
    assert positions["gold_exercises_set_tblproperties_column_mapping_v01"] < positions[
        "gold_exercises_cast_exercise_id_to_int_v01"
    ]


def test_silver_metadata_dates_have_guarded_timestamp_casts_after_column_mapping():
    expected = {
        (table, "_updated_at")
        for table in evolution.SILVER_TIMESTAMP_COLUMNS
    }
    expected |= {
        ("silver.rfea_ranking", "fetched_at"),
        ("silver.rfea_ranking_state", "last_crawled_at"),
    }

    changes = evolution.MANUAL_CHANGES
    for table, column in expected:
        cast_index = next(
            index
            for index, change in enumerate(changes)
            if change["table"] == table
            and change["op"] == "cast_column"
            and change["params"].get("column") == column
        )
        mapping_index = next(
            index
            for index, change in enumerate(changes)
            if change["table"] == table
            and change["op"] == "set_tblproperties"
            and change["params"].get("properties", {}).get("delta.columnMapping.mode") == "name"
        )

        assert mapping_index < cast_index
        assert changes[cast_index]["params"] == {
            "column": column,
            "target_type": "TIMESTAMP",
            "expression": "try_cast({column} AS TIMESTAMP)",
        }


def test_cast_column_rejects_unparseable_values_before_mutating(monkeypatch):
    fake = _FakeSpark({"silver.sprint_trials": ["date"]}, invalid_count=2)
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {"date": {"type": "STRING", "nullable": True}},
    )

    with pytest.raises(ValueError, match="2 values"):
        evolution._apply_cast_column(
            "silver.sprint_trials",
            {
                "column": "date",
                "target_type": "TIMESTAMP",
                "expression": "try_cast({column} AS TIMESTAMP)",
            },
        )

    assert len(fake.sql_calls) == 1
    assert fake.sql_calls[0].startswith("SELECT COUNT(*) AS invalid_count")


def test_cast_column_migrates_valid_values_through_temporary_column(monkeypatch):
    fake = _FakeSpark({"silver.sprint_trials": ["date"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {"date": {"type": "STRING", "nullable": True}},
    )

    result = evolution._apply_cast_column(
        "silver.sprint_trials",
        {
            "column": "date",
            "target_type": "TIMESTAMP",
            "expression": "try_cast({column} AS TIMESTAMP)",
        },
    )

    assert result == "applied"
    assert fake.sql_calls == [
        (
            "SELECT COUNT(*) AS invalid_count FROM silver.sprint_trials "
            "WHERE `date` IS NOT NULL AND try_cast(`date` AS TIMESTAMP) IS NULL"
        ),
        (
            "ALTER TABLE silver.sprint_trials ADD COLUMNS "
            "(`date__evolution_timestamp` TIMESTAMP)"
        ),
        (
            "UPDATE silver.sprint_trials SET `date__evolution_timestamp` = "
            "try_cast(`date` AS TIMESTAMP)"
        ),
        "ALTER TABLE silver.sprint_trials DROP COLUMN `date`",
        (
            "ALTER TABLE silver.sprint_trials RENAME COLUMN "
            "`date__evolution_timestamp` TO `date`"
        ),
    ]


def test_cast_column_supports_validated_source_column(monkeypatch):
    fake = _FakeSpark({"gold.exercises": ["exercise_id", "name"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {
            "exercise_id": {"type": "BIGINT", "nullable": False},
            "name": {"type": "STRING", "nullable": False},
        },
    )

    result = evolution._apply_cast_column(
        "gold.exercises",
        {
            "column": "exercise_id",
            "source_column": "name",
            "target_type": "INT",
            "expression": "try_cast({source_column} AS INT)",
        },
    )

    assert result == "applied"
    assert "`name`" in fake.sql_calls[0]
    assert "`name`" in fake.sql_calls[2]


def test_cast_column_skips_when_validated_source_column_is_missing(monkeypatch):
    fake = _FakeSpark({"gold.adr_encoder_sessions": ["exercise_id"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {"exercise_id": {"type": "BIGINT", "nullable": False}},
    )

    result = evolution._apply_cast_column(
        "gold.adr_encoder_sessions",
        {
            "column": "exercise_id",
            "source_column": "exercise",
            "target_type": "INT",
            "expression": "try_cast({source_column} AS INT)",
        },
    )

    assert result == "warning"
    assert fake.sql_calls == []


def test_cast_column_skips_when_target_type_is_already_present(monkeypatch):
    fake = _FakeSpark({"silver.sprint_trials": ["date"]})
    monkeypatch.setattr(evolution, "spark", fake)
    monkeypatch.setattr(
        evolution,
        "_live_column_meta",
        lambda table: {"date": {"type": "TIMESTAMP", "nullable": True}},
    )

    result = evolution._apply_cast_column(
        "silver.sprint_trials",
        {
            "column": "date",
            "target_type": "TIMESTAMP",
            "expression": "try_cast({column} AS TIMESTAMP)",
        },
    )

    assert result == "skipped"
    assert fake.sql_calls == []


def test_rename_inference_confident_manual_alias_match():
    proposals = evolution._infer_rename_proposals(
        table="silver.adr_progress",
        live_columns={"evolucion1RM", "_updated_at"},
        expected_columns={"progression_1rm_text", "_updated_at"},
        live_meta={"evolucion1RM": {"type": "STRING", "nullable": True}},
        expected_meta={"progression_1rm_text": {"type": "STRING", "nullable": True}},
        manual_aliases={"silver.adr_progress": {"evolucion1RM": "progression_1rm_text"}},
    )

    assert len(proposals["confirmed"]) == 1
    assert proposals["confirmed"][0]["old"] == "evolucion1RM"
    assert proposals["confirmed"][0]["new"] == "progression_1rm_text"
    assert proposals["confirmed"][0]["score"] >= 90


def test_rename_inference_marks_ambiguous_as_possible():
    proposals = evolution._infer_rename_proposals(
        table="silver.sample",
        live_columns={"metric_old", "_updated_at"},
        expected_columns={"metric_new", "metric_newer", "_updated_at"},
        live_meta={"metric_old": {"type": "DOUBLE", "nullable": True}},
        expected_meta={
            "metric_new": {"type": "DOUBLE", "nullable": True},
            "metric_newer": {"type": "DOUBLE", "nullable": True},
        },
        manual_aliases={},
    )

    assert proposals["confirmed"] == []
    assert proposals["possible"]


def test_rename_inference_low_confidence_stays_add():
    proposals = evolution._infer_rename_proposals(
        table="silver.sample",
        live_columns={"legacy_code", "_updated_at"},
        expected_columns={"athlete_height_cm", "_updated_at"},
        live_meta={"legacy_code": {"type": "STRING", "nullable": True}},
        expected_meta={"athlete_height_cm": {"type": "DOUBLE", "nullable": True}},
        manual_aliases={},
    )

    assert proposals["confirmed"] == []
    assert proposals["possible"] == []
