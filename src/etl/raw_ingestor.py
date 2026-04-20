from __future__ import annotations

import hashlib
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import List, Optional

import pyspark.sql.functions as sf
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
        log_table: str = "bronze.raw_ingestion_log",
    ) -> None:
        self._source = source
        self._raw_dir = Path(raw_base or _default_raw_base()) / source
        self._bronze_dir = Path(bronze_base or _default_bronze_base()) / source
        self._log_table = log_table
        self._spark = config.get_spark()

    def run(self) -> List[str]:
        all_files = [
            f for f in self._raw_dir.iterdir()
            if f.is_file() and not f.name.startswith(".")
        ] if self._raw_dir.exists() else []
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
            df = self._spark.table(self._log_table)
            return {
                row.file_hash
                for row in df.filter(sf.col("source") == self._source)
                              .select("file_hash")
                              .collect()
            }
        except Exception as exc:
            msg = str(exc).lower()
            expected = (
                "table or view not found" in msg
                or "table_or_view_not_found" in msg
                or "nosuchtableexception" in msg
            )
            if not expected:
                logger.warning(f"[{self._source}] Could not read ingestion log ({type(exc).__name__}): {exc}")
            return set()

    def _copy_to_bronze(self, src: Path, partition_date: str) -> Path:
        dest_dir = self._bronze_dir / f"partition={partition_date}"
        dest_dir.mkdir(parents=True, exist_ok=True)
        dest = dest_dir / src.name
        shutil.copy2(src, dest)
        return dest

    def _count_rows(self, path: Path) -> int:
        with open(path, "rb") as f:
            lines = f.readlines()
        return max(len(lines) - 1, 0)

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
        DeltaSink().run(df, table=self._log_table, mode="append")
