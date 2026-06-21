"""Export sync flow: copy latest exported JSON files to website data directory.

This flow copies the latest exported JSON files from the active export profile
(sample or real) into the static website data directory with canonical names.

Usage
-----
    uv run python -m src.orchestration.flows export-sync --profile real
    uv run python -m src.orchestration.flows export-sync --profile sample
"""
from __future__ import annotations

import argparse
import os
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from ...core.base_flow import BaseFlow, EXPORT_FILENAMES
from ..adr.etl import AdrFlow
from ..athletes.etl import AthletesFlow
from ..jumps.etl import JumpsFlow
from ..rfea_ranking.etl import RfeaRankingFlow
from ..sprint_trials.etl import SprintTrialsFlow
from ....utils.config import config


# Mapping: (export_entity_name, canonical_output_name) -> website_output_name
SYNC_MAPPING = {
    ("athletes", EXPORT_FILENAMES["athletes"]): EXPORT_FILENAMES["athletes"],
    ("sprint_trials", EXPORT_FILENAMES["sprint_trials"]): EXPORT_FILENAMES["sprint_trials"],
    ("sprint_segments", EXPORT_FILENAMES["sprint_segments"]): EXPORT_FILENAMES[
        "sprint_segments"
    ],
    ("adr/encoder_sessions", EXPORT_FILENAMES["encoder_sessions"]): EXPORT_FILENAMES[
        "encoder_sessions"
    ],
    ("exercises", EXPORT_FILENAMES["exercises"]): EXPORT_FILENAMES["exercises"],
    ("jump_results", EXPORT_FILENAMES["jump_results"]): EXPORT_FILENAMES["jump_results"],
    ("jump_types", EXPORT_FILENAMES["jump_types"]): EXPORT_FILENAMES["jump_types"],
    ("rfea_ranking", EXPORT_FILENAMES["rfea_ranking"]): EXPORT_FILENAMES["rfea_ranking"],
}


def _project_root() -> Path:
    return Path(__file__).resolve().parents[4]


def _website_data_dir() -> Path:
    return _project_root() / "website" / "data"


def _find_flat_export_file(base_path: str, output_name: str) -> Optional[str]:
    flat_base_path = Path(base_path)
    if not flat_base_path.is_absolute():
        flat_base_path = _project_root() / flat_base_path

    flat_path = flat_base_path / output_name
    if flat_path.is_file():
        return str(flat_path)
    return None


class ExportSyncFlow(BaseFlow):
    name = "export-sync"
    help = "Sync latest exports from profile to website data directory"

    def __init__(self) -> None:
        super().__init__()
        self.task_sync = self.make_task(self._sync_exports, task_name="export_sync_sync")

    def _refresh_gold_exports(self, profile: str) -> None:
        logger.info(f"[export-sync] refreshing Gold exports for profile={profile}")
        common_kwargs = {
            "layers": ["gold"],
            "export": True,
            "export_profile": profile,
            "emit_metrics": False,
            "dependencies": False,
        }

        AthletesFlow().run(**common_kwargs)
        SprintTrialsFlow().run(**common_kwargs)
        AdrFlow().run(collections=["encoder_sessions"], **common_kwargs)
        JumpsFlow().run(
            layers=["gold"],
            export=True,
            export_profile=profile,
            emit_metrics=False,
            dependencies=False,
        )
        RfeaRankingFlow().run(**common_kwargs)

    def _sync_exports(self, profile: str) -> Dict[str, str]:
        results: Dict[str, str] = {}
        errors: List[str] = []
        plans: List[Tuple[str, Path, str]] = []

        for (entity_name, canonical_name), output_name in SYNC_MAPPING.items():
            try:
                base_export_path = config.exports.get(profile)
                if not base_export_path:
                    raise ValueError(
                        f"Export profile '{profile}' not found in config. "
                        f"Available profiles: {list(config.exports.keys())}"
                    )

                export_file = _find_flat_export_file(base_export_path, canonical_name)

                if not export_file:
                    errors.append(
                        f"[export-sync] {entity_name}: missing '{canonical_name}' in {base_export_path}"
                    )
                    continue

                plans.append((entity_name, Path(export_file), output_name))

            except Exception as e:
                errors.append(f"[export-sync] {entity_name}: {str(e)}")

        if errors:
            for error in errors:
                logger.error(error)
            raise ValueError(f"Export sync failed with {len(errors)} error(s)")

        website_data_dir = _website_data_dir()
        website_data_dir.mkdir(parents=True, exist_ok=True)
        logger.info(f"[export-sync] target website data dir: {website_data_dir}")

        staged_dir = website_data_dir / ".export-sync-staging"
        if staged_dir.exists():
            shutil.rmtree(staged_dir)
        staged_dir.mkdir(parents=True, exist_ok=True)

        try:
            for _entity_name, source_path, output_name in plans:
                staged_output_path = staged_dir / output_name
                shutil.copyfile(source_path, staged_output_path)

            for entity_name, _source_path, output_name in plans:
                staged_output_path = staged_dir / output_name
                output_path = website_data_dir / output_name
                os.replace(staged_output_path, output_path)

                results[entity_name] = str(output_path)
                logger.info(f"[export-sync] {entity_name} → {output_name}")
        finally:
            if staged_dir.exists():
                shutil.rmtree(staged_dir, ignore_errors=True)

        logger.info(
            f"[export-sync] profile={profile}: synced {len(results)} entities to {website_data_dir}"
        )
        return results

    def run(
        self,
        profile: str,
        refresh: bool = False,
        emit_metrics: bool = True,
        dependencies: bool = True,
    ) -> Dict[str, Any]:
        """Sync exports from profile to website data directory.

        Args:
            profile: Export profile name ('sample' or 'real')

        Returns:
            Dict mapping source entity names to sync results (file path or error)

        Raises:
            ValueError: If any required export source is missing
        """
        if refresh:
            self._refresh_gold_exports(profile)

        results = self.task_sync(profile)
        self.publish_run_summary(
            title="export-sync run summary",
            details={"profile": profile, "refresh": refresh, "synced": sorted(results)},
            emit_metrics=emit_metrics,
        )
        if dependencies:
            self._cascade(None)
        return results

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
        p.add_argument(
            "--profile",
            dest="profile",
            required=True,
            choices=["sample", "real"],
            metavar="PROFILE",
            help="Export profile (sample or real)",
        )
        p.add_argument(
            "--refresh",
            action="store_true",
            default=False,
            help="Run upstream Gold exports before syncing files to the website.",
        )
        p.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(
            profile=args.profile,
            refresh=getattr(args, "refresh", False),
            dependencies=args.dependencies,
        )
        return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="export_sync", description="Export sync flow")
    parser.add_argument(
        "--profile",
        dest="profile",
        required=True,
        choices=["sample", "real"],
        metavar="PROFILE",
        help="Export profile (sample or real)",
    )
    parser.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
    parser.add_argument(
        "--refresh",
        action="store_true",
        default=False,
        help="Run upstream Gold exports before syncing files to the website.",
    )
    args = parser.parse_args()

    ExportSyncFlow().run(
        profile=args.profile,
        refresh=args.refresh,
        dependencies=args.dependencies,
    )
