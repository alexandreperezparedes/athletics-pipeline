"""Tests for DDL evolution runner behavior."""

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
    def __init__(self, table_columns):
        self._table_columns = table_columns
        self.catalog = _FakeCatalog(table_columns.keys())
        self.sql_calls = []

    def table(self, table):
        return _FakeTable(self._table_columns[table])

    def sql(self, query):
        self.sql_calls.append(query)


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
    assert stats["manual_applied"] == 4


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
