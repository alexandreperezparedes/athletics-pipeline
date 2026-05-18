from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as sf
from pyspark.sql.types import StringType, StructField, StructType
from loguru import logger

from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....connectors.sources.json import JsonConnector
from ....connectors.sources.rfea_ranking import BASE_URL, RfeaRankingConnector
from ....utils.config import config
from ...core.base_flow import ALL_LAYERS, BaseFlow
from .queries import RFEA_RANKING_STEPS


def _bronze_entity_dir() -> str:
    return os.path.join(config.paths["bronze"], "rfea_ranking")


def _state_dir() -> str:
    return os.path.join(config.paths["bronze"], "rfea_ranking_state")


def _filters_by_season_path() -> str:
    return os.path.join(_state_dir(), "filters_by_season", "latest.json")


def _filters_ingest_status_path() -> str:
    return os.path.join(_state_dir(), "filters_ingest_status", "latest.json")


def _athlete_base_path() -> str:
    return os.path.join(_state_dir(), "athlete_base", "latest.json")


_OPTIONAL_BRONZE_COLUMNS = (
    "ATLETA",
    "MARCA",
    "ST",
    "VIENTO",
    "F.N.",
    "PAÍS",
    "FED.",
    "CLUB",
    "CAMPEONATO",
    "POS.",
    "CIUDAD",
    "FECHA",
    "athlete_id",
    "event_name",
    "source_url",
    "page_number",
    "filters",
    "fetched_at",
    "scope_key",
    "row_hash",
)

FILTERS_SCHEMA = StructType(
    [
        StructField("season", StringType()),
        StructField("style", StringType()),
        StructField("style_label", StringType()),
        StructField("category_key", StringType()),
        StructField("category_label", StringType()),
        StructField("master", StringType()),
        StructField("gender", StringType()),
        StructField("gender_label", StringType()),
        StructField("type", StringType()),
        StructField("type_label", StringType()),
        StructField("event", StringType()),
        StructField("event_label", StringType()),
        StructField("event_variant", StringType()),
        StructField("foreign", StringType()),
        StructField("wind", StringType()),
        StructField("fed", StringType()),
        StructField("club", StringType()),
        StructField("circuito", StringType()),
        StructField("crono", StringType()),
    ]
)


class RfeaRankingFlow(BaseFlow):
    name = "rfea_ranking"
    help = "RFEA ranking medallion pipeline (Bronze -> Silver -> Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="rfea_ranking_bronze")
        self.task_silver = self.make_task(self._silver, task_name="rfea_ranking_silver")
        self.task_gold = self.make_task(self._gold, task_name="rfea_ranking_gold")
        self.task_export = self.make_task(self._export_gold, task_name="rfea_ranking_export")

    def _ingest(
        self,
        mode: str,
        seasons: List[str],
        discovery_mode: str = "ranking",
        search_terms: Optional[List[str]] = None,
        max_athletes: int = 5000,
        max_pages: int = 100,
        page_size: int = 4000,
        max_pages_per_scope: int = 25,
        include_foreign: bool = True,
        all_modes: bool = False,
        resume: bool = False,
        reuse_filters: Optional[bool] = None,
    ) -> str:
        resume_scope_key = ""
        resume_page = 0
        effective_reuse_filters = self._resolve_reuse_filters(reuse_filters)
        filters_by_season = self._load_json_artifact(_filters_by_season_path(), default={})
        scope_ingest_status = self._load_json_artifact(_filters_ingest_status_path(), default={})
        logger.info(
            "[rfea_ranking] ingest start mode={} seasons={} discovery_mode={} page_size={} max_pages_per_scope={} include_foreign={} all_modes={} resume={} reuse_filters={}",
            mode,
            seasons,
            discovery_mode,
            page_size,
            max_pages_per_scope,
            include_foreign,
            all_modes,
            resume,
            effective_reuse_filters,
        )
        if resume:
            checkpoint = self._load_resume_checkpoint()
            resume_scope_key = str(checkpoint.get("last_success_scope_key") or "")
            resume_page = int(checkpoint.get("last_success_page") or 0)
            if resume_scope_key:
                logger.info(
                    "[rfea_ranking] resume checkpoint loaded scope={} page={}",
                    resume_scope_key,
                    resume_page,
                )
            else:
                logger.info(
                    "[rfea_ranking] resume requested but no checkpoint found, starting fresh"
                )

        connector = RfeaRankingConnector()
        now = datetime.now()
        date_key = now.strftime("%Y%m%d")
        stamp = now.strftime("%H%M%S")
        base_dest = os.path.join(_bronze_entity_dir(), f"{stamp}.json")
        sink = JSONSink()
        chunk_index = 0
        path = ""
        used_incremental_flush = False
        athlete_base = self._new_athlete_base_index()

        def flush_page_success(
            rows: List[Dict[str, Any]],
            filters_by_season: Dict[str, Any],
            scope_ingest_status: Dict[str, Any],
            run_status: Dict[str, Any],
        ) -> None:
            nonlocal chunk_index, path, used_incremental_flush
            if rows:
                chunk_index += 1
                chunk_dest = os.path.join(_bronze_entity_dir(), f"{stamp}-{chunk_index:04d}.json")
                path = sink.run(rows, chunk_dest, partitions={"partition": date_key})
                self._track_athlete_base(athlete_base, rows)
                used_incremental_flush = True
            self._save_json_artifact(_filters_by_season_path(), filters_by_season)
            self._save_json_artifact(_filters_ingest_status_path(), scope_ingest_status)
            self._save_resume_checkpoint(run_status)

        records = connector.run(
            BASE_URL,
            mode=mode,
            seasons=seasons,
            discovery_mode=discovery_mode,
            search_terms=search_terms,
            max_athletes=max_athletes,
            max_pages=max_pages,
            page_size=page_size,
            max_pages_per_scope=max_pages_per_scope,
            include_foreign=include_foreign,
            all_modes=all_modes,
            resume_scope_key=resume_scope_key,
            resume_page=resume_page,
            filters_by_season=filters_by_season,
            scope_ingest_status=scope_ingest_status,
            reuse_filters=effective_reuse_filters,
            page_success_callback=flush_page_success,
        )
        if not used_incremental_flush:
            path = sink.run(records, base_dest, partitions={"partition": date_key})
            self._track_athlete_base(athlete_base, records)
        logger.info("[rfea_ranking] bronze write done path={} records={}", path, len(records))
        failures = connector.get_failures()
        if failures:
            failures_dest = os.path.join(
                config.paths["bronze"], "rfea_ranking_failures", f"{stamp}.json"
            )
            JSONSink().run(failures, failures_dest, partitions={"partition": date_key})
            logger.warning(
                f"[rfea_ranking] bronze failures tracked: {len(failures)} path={failures_dest}"
            )
        final_filters_by_season = (
            connector.get_filters_by_season()
            if hasattr(connector, "get_filters_by_season")
            else filters_by_season
        )
        final_scope_ingest_status = (
            connector.get_scope_ingest_status()
            if hasattr(connector, "get_scope_ingest_status")
            else scope_ingest_status
        )
        self._save_json_artifact(_filters_by_season_path(), final_filters_by_season)
        self._save_json_artifact(_filters_ingest_status_path(), final_scope_ingest_status)
        run_status = connector.get_run_status()
        self._save_resume_checkpoint(run_status)
        self._save_json_artifact(_athlete_base_path(), self._athlete_base_records(athlete_base))
        logger.info(
            "[rfea_ranking] checkpoint saved stopped_on_ban={} scope={} page={}",
            bool(run_status.get("stopped_on_ban", False)),
            str(run_status.get("last_success_scope_key") or ""),
            int(run_status.get("last_success_page") or 0),
        )
        logger.info(f"[rfea_ranking] bronze: {len(records)} records")
        return path

    def _resolve_reuse_filters(self, reuse_filters: Optional[bool]) -> bool:
        if reuse_filters is not None:
            return bool(reuse_filters)
        ranking_config = config.pipeline_config.get("rfea_ranking", {})
        return bool(ranking_config.get("reuse_filters", False))

    def _load_json_artifact(self, path: str, default: Any) -> Any:
        if not os.path.exists(path):
            return default
        try:
            with open(path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
        except Exception:
            return default
        return payload if isinstance(payload, type(default)) else default

    def _save_json_artifact(self, path: str, payload: Any) -> None:
        os.makedirs(os.path.dirname(path), exist_ok=True)
        with open(path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)

    @staticmethod
    def _new_athlete_base_index() -> Dict[str, Dict[str, str]]:
        return {}

    def _track_athlete_base(
        self, athlete_base: Dict[str, Dict[str, str]], rows: List[Dict[str, Any]]
    ) -> None:
        for row in rows:
            athlete_id = str(row.get("athlete_id") or "").strip()
            athlete_name = str(row.get("athlete_name") or row.get("ATLETA") or "").strip()
            if not athlete_id or not athlete_name or athlete_id in athlete_base:
                continue
            athlete_base[athlete_id] = {
                "athlete_id": athlete_id,
                "athlete_name": athlete_name,
            }

    @staticmethod
    def _athlete_base_records(athlete_base: Dict[str, Dict[str, str]]) -> List[Dict[str, str]]:
        return list(athlete_base.values())

    def _load_resume_checkpoint(self) -> Dict[str, Any]:
        checkpoint_path = os.path.join(_state_dir(), "latest.json")
        if not os.path.exists(checkpoint_path):
            return {}
        try:
            with open(checkpoint_path, "r", encoding="utf-8") as handle:
                payload = json.load(handle)
                return payload if isinstance(payload, dict) else {}
        except Exception:
            return {}

    def _save_resume_checkpoint(self, status: Dict[str, Any]) -> None:
        os.makedirs(_state_dir(), exist_ok=True)
        checkpoint_path = os.path.join(_state_dir(), "latest.json")
        payload = {
            "saved_at": datetime.now().isoformat(),
            "stopped_on_ban": bool(status.get("stopped_on_ban", False)),
            "stop_reason": str(status.get("stop_reason") or ""),
            "last_success_scope_key": str(status.get("last_success_scope_key") or ""),
            "last_success_page": int(status.get("last_success_page") or 0),
        }
        with open(checkpoint_path, "w", encoding="utf-8") as handle:
            json.dump(payload, handle, ensure_ascii=False, indent=2)

    def _silver(self, date: Optional[str] = None) -> Any:
        source = _bronze_entity_dir()
        df = JsonConnector().run(source, date=date, mode="exact" if date else "latest")
        for column in _OPTIONAL_BRONZE_COLUMNS:
            if column not in df.columns:
                df = df.withColumn(column, sf.lit(None).cast(StringType()))
        df = df.withColumn("filters_payload", sf.from_json("filters", FILTERS_SCHEMA))
        for step in RFEA_RANKING_STEPS["rfea_ranking"]["silver"]:
            df = step.run(df, "rfea_ranking")
        df = df.dropDuplicates(["row_hash"]).withColumn(
            "_updated_at", sf.lit(datetime.now().isoformat())
        )
        DeltaSink().run(df, table="silver.rfea_ranking", mode="overwrite")
        return df

    def _gold(self, df: Any) -> Any:
        for step in RFEA_RANKING_STEPS["rfea_ranking"]["gold"]:
            df = step.run(df, "rfea_ranking")
        DeltaSink().run(df, table="gold.rfea_ranking", mode="overwrite")
        return df

    def _export_gold(
        self,
        df: Any,
        export_filename: str,
        export_profile: Optional[str] = None,
    ) -> str:
        dest = self.resolve_export_destination(export_filename, profile=export_profile)
        JSONSink().run(df, dest, partitions=None, format="json")
        logger.info(
            f"[rfea_ranking] exported Gold to JSON: {dest} "
            f"(profile={export_profile or config.export_profile})"
        )
        return dest

    def run(
        self,
        layers: Optional[List[str]] = None,
        mode: str = "full",
        seasons: Optional[List[str]] = None,
        discovery_mode: str = "ranking",
        search_terms: Optional[List[str]] = None,
        max_athletes: int = 5000,
        max_pages: int = 100,
        page_size: int = 4000,
        max_pages_per_scope: int = 25,
        include_foreign: bool = True,
        all_modes: bool = False,
        resume: bool = False,
        reuse_filters: Optional[bool] = None,
        date: Optional[str] = None,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = True,
    ) -> Dict[str, Any]:
        _layers = set(layers or ALL_LAYERS)
        _seasons = seasons or []
        bronze_path = silver_df = gold_df = None

        if "bronze" in _layers:
            bronze_path = self.task_bronze(
                mode,
                _seasons,
                discovery_mode,
                search_terms,
                max_athletes,
                max_pages,
                page_size,
                max_pages_per_scope,
                include_foreign,
                all_modes,
                resume,
                reuse_filters,
            )
        if "silver" in _layers:
            silver_df = self.task_silver(date)
        if "gold" in _layers:
            source = config.get_spark().table("silver.rfea_ranking")
            gold_df = self.task_gold(source)
        if export and gold_df is not None and not gold_df.isEmpty():
            self.task_export(gold_df, "rfea_ranking.json", export_profile)

        self.publish_run_summary(
            title="rfea_ranking run summary",
            details={
                "layers": sorted(_layers),
                "export": export,
                "export_profile": export_profile or config.export_profile,
            },
            emit_metrics=emit_metrics,
        )
        if dependencies:
            self._cascade(layers)
        return {"bronze": bronze_path, "silver": silver_df, "gold": gold_df}

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name.replace("_", "-"), help=self.help)
        p.add_argument("--layer", dest="layers", nargs="+", choices=list(ALL_LAYERS), default=None)
        p.add_argument("--mode", choices=["full", "season", "delta"], default="full")
        p.add_argument("--season", dest="season", default=None, help="Comma-separated season list")
        p.add_argument(
            "--discovery-mode",
            choices=["ranking", "autocomplete"],
            default="ranking",
            help="ranking=deterministic scope crawl, autocomplete=manual name-seeded crawl",
        )
        p.add_argument(
            "--search-term",
            dest="search_terms",
            nargs="+",
            default=None,
            help="Used only with --discovery-mode autocomplete",
        )
        p.add_argument(
            "--max-athletes",
            dest="max_athletes",
            type=int,
            default=5000,
            help="Autocomplete mode cap for discovered athlete IDs",
        )
        p.add_argument(
            "--max-pages",
            dest="max_pages",
            type=int,
            default=100,
            help="Safety cap for requested pages across a scope run",
        )
        p.add_argument(
            "--page-size",
            dest="page_size",
            type=int,
            default=4000,
            help="Ranking rows requested per scope page",
        )
        p.add_argument(
            "--max-pages-per-scope",
            dest="max_pages_per_scope",
            type=int,
            default=25,
            help="Safety cap for pages requested per scope; stops earlier on empty/no-growth pages",
        )
        p.add_argument(
            "--include-foreign",
            dest="include_foreign",
            action=argparse.BooleanOptionalAction,
            default=True,
            help="Include foreign entries in ranking scopes (default: true)",
        )
        p.add_argument(
            "--all-modes",
            dest="all_modes",
            action="store_true",
            default=False,
            help="Expand crawl to both wind and short backend variants",
        )
        p.add_argument(
            "--resume",
            dest="resume",
            action="store_true",
            default=False,
            help="Resume bronze crawl from the last saved checkpoint",
        )
        p.add_argument(
            "--reuse-filters",
            dest="reuse_filters",
            action="store_true",
            default=None,
            help="Reuse cached ranking filters for the current season instead of refreshing them",
        )
        p.add_argument("--date", default=None)
        p.add_argument("--export", action="store_true", default=False)
        p.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        seasons = [s.strip() for s in (args.season or "").split(",") if s.strip()]
        self.run(
            layers=args.layers,
            mode=args.mode,
            seasons=seasons,
            discovery_mode=args.discovery_mode,
            search_terms=args.search_terms,
            max_athletes=args.max_athletes,
            max_pages=args.max_pages,
            page_size=args.page_size,
            max_pages_per_scope=args.max_pages_per_scope,
            include_foreign=args.include_foreign,
            all_modes=args.all_modes,
            resume=args.resume,
            reuse_filters=args.reuse_filters,
            date=args.date,
            export=args.export,
            dependencies=args.dependencies,
        )
        return 0
