from __future__ import annotations

import argparse
import json
import os
from datetime import datetime
from typing import Any, Dict, List, Optional

import pyspark.sql.functions as sf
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


class RfeaRankingFlow(BaseFlow):
    name = "rfea_ranking"
    help = "RFEA ranking medallion pipeline (Bronze -> Silver -> Gold)"

    def __init__(self) -> None:
        super().__init__()
        self.task_bronze = self.make_task(self._ingest, task_name="rfea_ranking_bronze")
        self.task_silver = self.make_task(self._silver, task_name="rfea_ranking_silver")
        self.task_gold = self.make_task(self._gold, task_name="rfea_ranking_gold")

    def _ingest(
        self,
        mode: str,
        seasons: List[str],
        discovery_mode: str = "ranking",
        search_terms: Optional[List[str]] = None,
        max_athletes: int = 5000,
        page_size: int = 4000,
        max_pages_per_scope: int = 25,
        include_foreign: bool = True,
        all_modes: bool = False,
        resume: bool = False,
    ) -> str:
        resume_scope_key = ""
        resume_page = 0
        if resume:
            checkpoint = self._load_resume_checkpoint()
            resume_scope_key = str(checkpoint.get("last_success_scope_key") or "")
            resume_page = int(checkpoint.get("last_success_page") or 0)

        connector = RfeaRankingConnector()
        records = connector.run(
            BASE_URL,
            mode=mode,
            seasons=seasons,
            discovery_mode=discovery_mode,
            search_terms=search_terms,
            max_athletes=max_athletes,
            page_size=page_size,
            max_pages_per_scope=max_pages_per_scope,
            include_foreign=include_foreign,
            all_modes=all_modes,
            resume_scope_key=resume_scope_key,
            resume_page=resume_page,
        )
        now = datetime.now()
        date_key = now.strftime("%Y%m%d")
        stamp = now.strftime("%H%M%S")
        dest = os.path.join(_bronze_entity_dir(), f"{stamp}.json")
        path = JSONSink().run(records, dest, partitions={"partition": date_key})
        failures = connector.get_failures()
        if failures:
            failures_dest = os.path.join(config.paths["bronze"], "rfea_ranking_failures", f"{stamp}.json")
            JSONSink().run(failures, failures_dest, partitions={"partition": date_key})
            logger.warning(f"[rfea_ranking] bronze failures tracked: {len(failures)}")
        self._save_resume_checkpoint(connector.get_run_status())
        logger.info(f"[rfea_ranking] bronze: {len(records)} records")
        return path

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
        for step in RFEA_RANKING_STEPS["rfea_ranking"]["silver"]:
            df = step.run(df, "rfea_ranking")
        df = df.dropDuplicates(["row_hash"]).withColumn("_updated_at", sf.lit(datetime.now().isoformat()))
        DeltaSink().run(df, table="silver.rfea_ranking", mode="overwrite")
        return df

    def _gold(self, df: Any) -> Any:
        for step in RFEA_RANKING_STEPS["rfea_ranking"]["gold"]:
            df = step.run(df, "rfea_ranking")
        DeltaSink().run(df, table="gold.rfea_ranking", mode="overwrite")
        return df

    def run(
        self,
        layers: Optional[List[str]] = None,
        mode: str = "full",
        seasons: Optional[List[str]] = None,
        discovery_mode: str = "ranking",
        search_terms: Optional[List[str]] = None,
        max_athletes: int = 5000,
        page_size: int = 4000,
        max_pages_per_scope: int = 25,
        include_foreign: bool = True,
        all_modes: bool = False,
        resume: bool = False,
        date: Optional[str] = None,
        export: bool = False,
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
                page_size,
                max_pages_per_scope,
                include_foreign,
                all_modes,
                resume,
            )
        if "silver" in _layers:
            silver_df = self.task_silver(date)
        if "gold" in _layers:
            source = silver_df if silver_df is not None else config.get_spark().table("silver.rfea_ranking")
            gold_df = self.task_gold(source)
        if export and gold_df is not None and not gold_df.isEmpty():
            dest = self.resolve_export_destination("rfea_ranking.json")
            JSONSink().run(gold_df, dest, partitions=None)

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
        p.add_argument("--search-term", dest="search_terms", nargs="+", default=None, help="Used only with --discovery-mode autocomplete")
        p.add_argument("--max-athletes", dest="max_athletes", type=int, default=5000, help="Autocomplete mode cap for discovered athlete IDs")
        p.add_argument("--page-size", dest="page_size", type=int, default=4000, help="Ranking rows requested per scope page")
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
        p.add_argument("--date", default=None)
        p.add_argument("--export", action="store_true", default=False)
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
            page_size=args.page_size,
            max_pages_per_scope=args.max_pages_per_scope,
            include_foreign=args.include_foreign,
            all_modes=args.all_modes,
            resume=args.resume,
            date=args.date,
            export=args.export,
        )
        return 0
