# Raw File ETL — Sprint Trials Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a generic file-drop ETL that scans `data/raw/<source>/` for new CSV files, deduplicates via SHA-256 + a shared Delta ingestion log, copies new files to bronze partitions, then runs silver (cast + dedup + comment parsing) and gold layers for the `sprint_trials` source.

**Architecture:** A reusable `RawFileIngestor` class (in `src/etl/`) handles the generic raw-scan / hash-check / bronze-copy logic. The per-source `src/orchestration/flows/sprint_trials/` package mirrors `src/orchestration/flows/adr/` exactly: `queries.py` holds Step definitions and `etl.py` holds layer functions, the pipeline, CLI, and Prefect-conditional flow wrapper.

**Tech Stack:** PySpark 3.5.x, Delta Lake, `hashlib` (SHA-256), `shutil` (file copy), `loguru`, Prefect 3.x (optional)

---

## File map

| Action | Path | Responsibility |
|---|---|---|
| Modify | `configs/config.yaml` | Add `raw` path entry |
| Create | `src/etl/raw_ingestor.py` | `RawFileIngestor` — scan, hash, bronze-copy, log |
| Create | `src/orchestration/flows/sprint_trials/__init__.py` | Package marker |
| Create | `src/orchestration/flows/sprint_trials/queries.py` | `SPRINT_TRIALS_STEPS` dict |
| Create | `src/orchestration/flows/sprint_trials/etl.py` | Layer functions, pipeline, CLI, flow |
| Create | `tests/test_raw_ingestor.py` | Tests for `RawFileIngestor` |
| Create | `tests/test_sprint_trials_etl.py` | Tests for silver step transformations |

---

## Task 1: Add raw path to config and implement `RawFileIngestor`

**Files:**
- Modify: `configs/config.yaml`
- Create: `src/etl/raw_ingestor.py`
- Create: `tests/test_raw_ingestor.py`

---

- [ ] **Step 1.1: Add `raw` path to `configs/config.yaml`**

In the `paths:` section add one line:

```yaml
paths:
  raw: "data/raw"
  bronze: "data/bronze"
  silver: "data/silver"
  gold: "data/gold"
  sample: "data/sample"
  logs: "logs"
```

- [ ] **Step 1.2: Write failing tests for `RawFileIngestor`**

Create `tests/test_raw_ingestor.py`:

```python
"""Tests for src/etl/raw_ingestor.py"""
import hashlib
import sys
import shutil
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.etl.raw_ingestor import RawFileIngestor


@pytest.fixture(scope="module")
def sample_csv_content() -> bytes:
    return b"Date, Split, Finish, Comment\n2025/11/17 20:40:06, 0.12, 9.43, Martin 70-71-150\n"


class TestHashFile:
    def test_returns_sha256_hex_digest(self, tmp_path, sample_csv_content):
        csv = tmp_path / "test.csv"
        csv.write_bytes(sample_csv_content)
        ingestor = RawFileIngestor.__new__(RawFileIngestor)
        result = ingestor._hash_file(csv)
        expected = hashlib.sha256(sample_csv_content).hexdigest()
        assert result == expected

    def test_different_content_different_hash(self, tmp_path):
        file_a = tmp_path / "a.csv"
        file_b = tmp_path / "b.csv"
        file_a.write_bytes(b"content_a")
        file_b.write_bytes(b"content_b")
        ingestor = RawFileIngestor.__new__(RawFileIngestor)
        assert ingestor._hash_file(file_a) != ingestor._hash_file(file_b)

    def test_same_content_same_hash(self, tmp_path, sample_csv_content):
        file_a = tmp_path / "a.csv"
        file_b = tmp_path / "different_name.csv"
        file_a.write_bytes(sample_csv_content)
        file_b.write_bytes(sample_csv_content)
        ingestor = RawFileIngestor.__new__(RawFileIngestor)
        assert ingestor._hash_file(file_a) == ingestor._hash_file(file_b)


class TestRawFileIngestorRun:
    def test_first_run_copies_file_to_bronze(self, tmp_path, sample_csv_content):
        raw_dir = tmp_path / "raw" / "test_source_first"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / "trial_01.csv").write_bytes(sample_csv_content)

        ingestor = RawFileIngestor("test_source_first", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        ingested = ingestor.run()

        assert len(ingested) == 1
        dest = Path(ingested[0])
        assert dest.exists()
        assert dest.name == "trial_01.csv"
        assert "partition=" in str(dest)

    def test_second_run_skips_already_ingested(self, tmp_path, sample_csv_content):
        raw_dir = tmp_path / "raw" / "test_source_idempotent"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / "trial_01.csv").write_bytes(sample_csv_content)

        ingestor = RawFileIngestor("test_source_idempotent", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        first_run = ingestor.run()
        second_run = ingestor.run()

        assert len(first_run) == 1
        assert len(second_run) == 0

    def test_new_file_added_between_runs(self, tmp_path, sample_csv_content):
        raw_dir = tmp_path / "raw" / "test_source_newfile"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        (raw_dir / "trial_01.csv").write_bytes(sample_csv_content)

        ingestor = RawFileIngestor("test_source_newfile", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        ingestor.run()

        (raw_dir / "trial_02.csv").write_bytes(b"Date, Split, Finish, Comment\n2025/11/18, 0.15, 9.10, Pedro 0-30-60\n")
        second_run = ingestor.run()

        assert len(second_run) == 1
        assert Path(second_run[0]).name == "trial_02.csv"

    def test_empty_raw_folder_returns_empty_list(self, tmp_path):
        raw_dir = tmp_path / "raw" / "test_source_empty"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"

        ingestor = RawFileIngestor("test_source_empty", raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        result = ingestor.run()

        assert result == []
```

- [ ] **Step 1.3: Run tests to verify they fail**

```bash
uv run pytest tests/test_raw_ingestor.py -v
```

Expected: `ModuleNotFoundError: No module named 'src.etl.raw_ingestor'` or similar — all tests fail.

- [ ] **Step 1.4: Implement `src/etl/raw_ingestor.py`**

```python
from __future__ import annotations

import hashlib
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import List, Optional

from loguru import logger

try:
    from ..utils.config import config
    from ..utils.io import load_config
    from ..connectors.sinks.delta import DeltaSink
except Exception:
    from src.utils.config import config          # type: ignore
    from src.utils.io import load_config         # type: ignore
    from src.connectors.sinks.delta import DeltaSink  # type: ignore


def _default_raw_base() -> str:
    return load_config("configs/config.yaml")["paths"]["raw"]


def _default_bronze_base() -> str:
    return load_config("configs/config.yaml")["paths"]["bronze"]


class RawFileIngestor:
    """Scan data/raw/<source>/, hash-check against the ingestion log,
    copy new files to data/bronze/<source>/partition=YYYYMMDD/, and
    append metadata to bronze.raw_ingestion_log."""

    def __init__(
        self,
        source: str,
        raw_base: Optional[str] = None,
        bronze_base: Optional[str] = None,
    ) -> None:
        self._source = source
        self._raw_dir = Path(raw_base or _default_raw_base()) / source
        self._bronze_dir = Path(bronze_base or _default_bronze_base()) / source
        self._spark = config.get_spark()

    def run(self) -> List[str]:
        all_files = [f for f in self._raw_dir.iterdir() if f.is_file()] if self._raw_dir.exists() else []
        if not all_files:
            logger.info(f"[{self._source}] No files in {self._raw_dir}")
            return []

        known = self._known_hashes()
        partition_date = datetime.now().strftime("%Y%m%d")
        new_paths: List[str] = []
        log_entries: List[dict] = []

        for file_path in all_files:
            file_hash = self._hash_file(file_path)
            if file_hash in known:
                logger.info(f"[{self._source}] Skipping (already ingested): {file_path.name}")
                continue

            dest = self._copy_to_bronze(file_path, partition_date)
            row_count = self._count_rows(dest)
            log_entries.append({
                "source": self._source,
                "file_name": file_path.name,
                "file_hash": file_hash,
                "ingested_at": datetime.now().isoformat(),
                "partition_date": partition_date,
                "row_count": row_count,
            })
            new_paths.append(str(dest))
            logger.info(f"[{self._source}] Ingested: {file_path.name} → {dest}")

        if log_entries:
            self._append_to_log(log_entries)

        logger.info(f"[{self._source}] Bronze: {len(new_paths)} new file(s) in partition={partition_date}")
        return new_paths

    def _hash_file(self, path: Path) -> str:
        digest = hashlib.sha256()
        with open(path, "rb") as f:
            for chunk in iter(lambda: f.read(65536), b""):
                digest.update(chunk)
        return digest.hexdigest()

    def _known_hashes(self) -> set:
        try:
            df = self._spark.table("bronze.raw_ingestion_log")
            return {
                row.file_hash
                for row in df.filter(f"source = '{self._source}'")
                              .select("file_hash")
                              .collect()
            }
        except Exception:
            return set()

    def _copy_to_bronze(self, src: Path, partition_date: str) -> Path:
        dest_dir = self._bronze_dir / f"partition={partition_date}"
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / src.name
        shutil.copy2(src, dest)
        return dest

    def _count_rows(self, path: Path) -> int:
        with open(path, "r", encoding="utf-8") as f:
            total = sum(1 for _ in f)
        return max(total - 1, 0)

    def _append_to_log(self, entries: List[dict]) -> None:
        from pyspark.sql.types import LongType, StringType, StructField, StructType
        schema = StructType([
            StructField("source",         StringType(), True),
            StructField("file_name",      StringType(), True),
            StructField("file_hash",      StringType(), True),
            StructField("ingested_at",    StringType(), True),
            StructField("partition_date", StringType(), True),
            StructField("row_count",      LongType(),   True),
        ])
        df = self._spark.createDataFrame(entries, schema=schema)
        DeltaSink().run(df, table="bronze.raw_ingestion_log", mode="append")
```

- [ ] **Step 1.5: Run tests to verify they pass**

```bash
uv run pytest tests/test_raw_ingestor.py -v
```

Expected: all 7 tests PASS.

- [ ] **Step 1.6: Commit**

```bash
git add configs/config.yaml src/etl/raw_ingestor.py tests/test_raw_ingestor.py
git commit -m "feat(etl): add RawFileIngestor with SHA-256 hash-check and Delta ingestion log"
```

---

## Task 2: Sprint trials `queries.py` — Step definitions

**Files:**
- Create: `src/orchestration/flows/sprint_trials/__init__.py`
- Create: `src/orchestration/flows/sprint_trials/queries.py`
- Create: `tests/test_sprint_trials_etl.py` (silver step tests)

---

- [ ] **Step 2.1: Write failing tests for silver step transformations**

Create `tests/test_sprint_trials_etl.py`:

```python
"""Tests for sprint_trials silver step transformations."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent.parent))

from src.utils.config import config


@pytest.fixture(scope="module")
def spark():
    return config.get_spark()


@pytest.fixture(scope="module")
def sample_bronze_df(spark):
    data = [
        ("2025/11/17 20:40:06", "0.12", "9.43", "Martin 70-71-150"),
        ("2025/11/17 20:37:58", "0.11", "8.85", "Juan 70-71-150"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),
        ("2025/11/17 20:35:51", "0.10", "10.31", "Corredoira 220-221-300"),  # duplicate
    ]
    return spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])


class TestSprintTrialsSilverSteps:
    def test_cast_step_converts_split_and_finish_to_double(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        cast_step = silver_steps[0]
        result = cast_step.run(sample_bronze_df, "sprint_trials")
        assert result.schema["split_time"].dataType.simpleString() == "double"
        assert result.schema["finish_time"].dataType.simpleString() == "double"
        assert "Split" not in result.columns
        assert "Finish" not in result.columns

    def test_cast_step_preserves_other_columns(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        result = silver_steps[0].run(sample_bronze_df, "sprint_trials")
        assert "Date" in result.columns
        assert "Comment" in result.columns

    def test_derive_step_extracts_athlete_name(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(sample_bronze_df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        martin = df.filter("Comment = 'Martin 70-71-150'").first()
        assert martin["athlete_name"] == "Martin"

    def test_derive_step_extracts_distances(self, spark, sample_bronze_df):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(sample_bronze_df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        corredoira = df.filter("Comment = 'Corredoira 220-221-300'").first()
        assert corredoira["start_distance"] == 220
        assert corredoira["split_distance"] == 221
        assert corredoira["end_distance"] == 300

    def test_derive_step_handles_multi_word_name(self, spark):
        data = [("2025/11/17", "0.12", "9.43", "Jose Maria 0-30-60")]
        df = spark.createDataFrame(data, ["Date", "Split", "Finish", "Comment"])
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
        df = silver_steps[0].run(df, "sprint_trials")
        df = silver_steps[1].run(df, "sprint_trials")
        assert df.first()["athlete_name"] == "Jose Maria"

    def test_gold_steps_list_is_empty(self):
        from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS
        assert SPRINT_TRIALS_STEPS["sprint_trials"]["gold"] == []
```

- [ ] **Step 2.2: Run tests to verify they fail**

```bash
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: `ModuleNotFoundError: No module named 'src.orchestration.flows.sprint_trials'` — all tests fail.

- [ ] **Step 2.3: Create `src/orchestration/flows/sprint_trials/__init__.py`**

```python
```

(Empty file — package marker only.)

- [ ] **Step 2.4: Implement `src/orchestration/flows/sprint_trials/queries.py`**

```python
"""Sprint Trials — step definitions per layer.

CSV source schema (from data/raw/sprint_trials/):
    Date     — session datetime string
    Split    — split time in seconds (string → double)
    Finish   — finish time in seconds (string → double)
    Comment  — "<athlete_name> <start>-<split>-<end>" e.g. "Martin 70-71-150"

Silver produces:
    Date, split_time, finish_time, Comment,
    athlete_name, start_distance, split_distance, end_distance
"""
try:
    from ....etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep
except Exception:
    from src.etl.steps import CastSpec, CastStep, DerivedSpec, DeriveStep  # type: ignore

_COMMENT_PATTERN = r"^(.+?)\s+(\d+)-(\d+)-(\d+)$"

SPRINT_TRIALS_STEPS: dict = {
    "sprint_trials": {
        "silver": [
            CastStep([
                CastSpec("Split",  "double", "split_time"),
                CastSpec("Finish", "double", "finish_time"),
            ]),
            DeriveStep([
                DerivedSpec("athlete_name",    f"regexp_extract(Comment, '{_COMMENT_PATTERN}', 1)"),
                DerivedSpec("start_distance",  f"cast(regexp_extract(Comment, '{_COMMENT_PATTERN}', 2) as integer)"),
                DerivedSpec("split_distance",  f"cast(regexp_extract(Comment, '{_COMMENT_PATTERN}', 3) as integer)"),
                DerivedSpec("end_distance",    f"cast(regexp_extract(Comment, '{_COMMENT_PATTERN}', 4) as integer)"),
            ]),
        ],
        "gold": [],
    }
}
```

- [ ] **Step 2.5: Run tests to verify they pass**

```bash
uv run pytest tests/test_sprint_trials_etl.py -v
```

Expected: all 6 tests PASS.

- [ ] **Step 2.6: Commit**

```bash
git add src/orchestration/flows/sprint_trials/__init__.py src/orchestration/flows/sprint_trials/queries.py tests/test_sprint_trials_etl.py
git commit -m "feat(sprint-trials): add queries.py with silver cast + comment parsing steps"
```

---

## Task 3: Sprint trials `etl.py` — pipeline, CLI, and Prefect flow

**Files:**
- Create: `src/orchestration/flows/sprint_trials/etl.py`

---

- [ ] **Step 3.1: Write failing test for the bronze layer function**

Add to `tests/test_sprint_trials_etl.py`:

```python
class TestSprintTrialsBronze:
    def test_bronze_delegates_to_raw_ingestor(self, tmp_path):
        """_sprint_trials_bronze returns a list (possibly empty) without raising."""
        from src.orchestration.flows.sprint_trials.etl import _sprint_trials_bronze
        raw_dir = tmp_path / "raw" / "sprint_trials"
        raw_dir.mkdir(parents=True)
        bronze_dir = tmp_path / "bronze"
        result = _sprint_trials_bronze(raw_base=str(tmp_path / "raw"), bronze_base=str(bronze_dir))
        assert isinstance(result, list)
```

- [ ] **Step 3.2: Run test to verify it fails**

```bash
uv run pytest tests/test_sprint_trials_etl.py::TestSprintTrialsBronze -v
```

Expected: `ModuleNotFoundError: No module named 'src.orchestration.flows.sprint_trials.etl'`.

- [ ] **Step 3.3: Implement `src/orchestration/flows/sprint_trials/etl.py`**

```python
"""Sprint Trials full ETL pipeline: Bronze → Silver → Gold.

Usage
-----
    uv run python -m src.orchestration.flows.sprint_trials.etl
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer bronze
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold
    uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold --date 20251117
"""
from __future__ import annotations

import argparse
import os
from datetime import datetime
from typing import Any, Callable, Dict, List, Optional

import pyspark.sql.functions as sf
from loguru import logger

try:
    from ...core.builder import _wrap_as_task, _wrap_as_flow
    from .queries import SPRINT_TRIALS_STEPS
    from ....connectors.sinks.delta import DeltaSink
    from ....etl.raw_ingestor import RawFileIngestor
    from ....utils.config import config
    from ....utils.io import load_config
except Exception:
    from src.orchestration.core.builder import _wrap_as_task, _wrap_as_flow  # type: ignore
    from src.orchestration.flows.sprint_trials.queries import SPRINT_TRIALS_STEPS  # type: ignore
    from src.connectors.sinks.delta import DeltaSink                               # type: ignore
    from src.etl.raw_ingestor import RawFileIngestor                               # type: ignore
    from src.utils.config import config                                             # type: ignore
    from src.utils.io import load_config                                            # type: ignore

ALL_LAYERS = ("bronze", "silver", "gold")


def _bronze_dir() -> str:
    return load_config("configs/config.yaml")["paths"]["bronze"]


def _read_bronze(date: Optional[str] = None):
    entity_dir = os.path.join(_bronze_dir(), "sprint_trials")
    if date:
        partition = os.path.join(entity_dir, f"partition={date}")
    else:
        if not os.path.isdir(entity_dir):
            raise FileNotFoundError(f"No bronze data for sprint_trials at {entity_dir}")
        partitions = sorted(
            [d for d in os.listdir(entity_dir) if d.startswith("partition=")],
            reverse=True,
        )
        if not partitions:
            raise FileNotFoundError(f"No bronze partitions found in {entity_dir}")
        partition = os.path.join(entity_dir, partitions[0])
        logger.info(f"[sprint_trials] Reading latest bronze partition: {partitions[0]}")

    files = [
        os.path.join(partition, f)
        for f in os.listdir(partition)
        if f.endswith(".csv")
    ]
    if not files:
        raise FileNotFoundError(f"No CSV files for sprint_trials in {partition}")

    df = (
        config.get_spark()
        .read
        .option("header", "true")
        .option("ignoreLeadingWhiteSpace", "true")
        .option("ignoreTrailingWhiteSpace", "true")
        .csv(files)
    )
    return df.toDF(*[c.strip() for c in df.columns])


def _sprint_trials_bronze(
    raw_base: Optional[str] = None,
    bronze_base: Optional[str] = None,
) -> List[str]:
    ingestor = RawFileIngestor("sprint_trials", raw_base=raw_base, bronze_base=bronze_base)
    paths = ingestor.run()
    logger.info(f"[sprint_trials] bronze: {len(paths)} new file(s)")
    return paths


def _sprint_trials_silver(date: Optional[str] = None) -> Any:
    silver_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["silver"]
    df = _read_bronze(date)
    if df.isEmpty():
        logger.warning("[sprint_trials] Bronze is empty — skipping Silver.")
        return df
    for step in silver_steps:
        df = step.run(df, "sprint_trials")
    df = df.dropDuplicates()
    ts = datetime.now().isoformat()
    df = (
        df.withColumn("_layer", sf.lit("silver"))
          .withColumn("_validated_at", sf.lit(ts))
    )
    DeltaSink().run(df, table="silver.sprint_trials", mode="overwrite")
    logger.info(f"[sprint_trials] Silver: {df.count()} rows")
    return df


def _sprint_trials_gold(df: Any) -> Any:
    gold_steps = SPRINT_TRIALS_STEPS["sprint_trials"]["gold"]
    if df.isEmpty():
        logger.warning("[sprint_trials] Silver is empty — skipping Gold.")
        return df
    for step in gold_steps:
        df = step.run(df, "sprint_trials")
    ts = datetime.now().isoformat()
    df = (
        df.withColumn("_layer", sf.lit("gold"))
          .withColumn("_transformed_at", sf.lit(ts))
    )
    DeltaSink().run(df, table="gold.sprint_trials", mode="overwrite")
    logger.info(f"[sprint_trials] Gold: {df.count()} rows")
    return df


_t_bronze = _wrap_as_task(_sprint_trials_bronze, name="sprint_trials_bronze")
_t_silver = _wrap_as_task(_sprint_trials_silver, name="sprint_trials_silver")
_t_gold   = _wrap_as_task(_sprint_trials_gold,   name="sprint_trials_gold")


def _sprint_trials_pipeline(
    layers: Optional[List[str]] = None,
    date: Optional[str] = None,
    export: bool = False,
) -> Dict[str, Any]:
    _layers = set(layers or ALL_LAYERS)
    bronze_paths = silver_df = gold_df = None

    if "bronze" in _layers:
        bronze_paths = _t_bronze()

    if "silver" in _layers:
        silver_df = _t_silver(date)

    if "gold" in _layers:
        source = silver_df if silver_df is not None else config.get_spark().table("silver.sprint_trials")
        gold_df = _t_gold(source)

    if export and gold_df is not None and not gold_df.isEmpty():
        gold_path = load_config("configs/config.yaml")["paths"]["gold"]
        dest = os.path.join(gold_path, "sprint_trials", "sprint_trials_final")
        try:
            from ....connectors.sinks.json import JSONSink
        except Exception:
            from src.connectors.sinks.json import JSONSink  # type: ignore
        JSONSink().run(gold_df, dest)
        logger.info(f"[sprint_trials] exported Gold to JSON: {dest}")

    logger.info(f"[sprint_trials] layers {sorted(_layers)} complete")
    return {"bronze": bronze_paths, "silver": silver_df, "gold": gold_df}


_sprint_trials_pipeline.__name__ = "sprint_trials_pipeline"
_sprint_trials_pipeline.__qualname__ = "sprint_trials_pipeline"

sprint_trials_etl_flow: Callable = _wrap_as_flow(_sprint_trials_pipeline, name="sprint_trials_pipeline")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="sprint_trials_etl", description="Sprint Trials medallion pipeline")
    parser.add_argument(
        "--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS),
        default=None, metavar="LAYER",
        help="Layers to run (bronze silver gold). Defaults to all three.",
    )
    parser.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD (silver/gold only)")
    parser.add_argument("--export", action="store_true", default=False)
    args = parser.parse_args()

    sprint_trials_etl_flow(layers=args.layers, date=args.date, export=args.export)
```

- [ ] **Step 3.4: Run all tests to verify they pass**

```bash
uv run pytest tests/test_raw_ingestor.py tests/test_sprint_trials_etl.py -v
```

Expected: all tests PASS.

- [ ] **Step 3.5: Smoke-test the full pipeline end-to-end**

```bash
uv run python -m src.orchestration.flows.sprint_trials.etl --layer bronze
```

Expected output (no errors):
```
[sprint_trials] bronze: 1 new file(s)
```

Then run silver + gold:
```bash
uv run python -m src.orchestration.flows.sprint_trials.etl --layer silver gold
```

Expected output (no errors):
```
[sprint_trials] Silver: N rows
[sprint_trials] Gold: N rows
[sprint_trials] layers ['gold', 'silver'] complete
```

Re-run the full pipeline to verify idempotency:
```bash
uv run python -m src.orchestration.flows.sprint_trials.etl
```

Expected: bronze reports `0 new file(s)` (file already in log), silver and gold complete normally.

- [ ] **Step 3.6: Commit**

```bash
git add src/orchestration/flows/sprint_trials/etl.py tests/test_sprint_trials_etl.py
git commit -m "feat(sprint-trials): add etl.py with bronze/silver/gold pipeline, CLI, and Prefect flow"
```
