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
import json
import os
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from loguru import logger

from ...core.base_flow import BaseFlow
from ....utils.config import config


# Mapping: (export_entity_name, export_file_pattern) -> website_output_name
SYNC_MAPPING = {
    ("athletes", "athletes_final"): "athletes.json",
    ("sprint_trials", "sprint_trials_final"): "sprint_trials.json",
    ("adr/encoder_sessions", "encoder_sessions_final"): "adr_encoder.json",
    ("adr/jumping_sessions", "jumping_sessions_final"): "adr_jumping.json",
}


def _project_root() -> Path:
    return Path(__file__).resolve().parents[4]


def _website_data_dir() -> Path:
    return _project_root() / "website" / "data"


def _find_latest_date_dir(base_path: str) -> Optional[str]:
    """Find the latest date=YYYYMMDD directory in base_path.

    Returns the full path to the latest date directory, or None if not found.
    """
    base = Path(base_path)
    if not base.exists():
        return None

    date_dirs = []
    for item in base.iterdir():
        if item.is_dir() and item.name.startswith("date="):
            date_str = item.name.replace("date=", "")
            try:
                int(date_str)  # validate it's a valid YYYYMMDD string
                date_dirs.append((date_str, item))
            except ValueError:
                pass

    if not date_dirs:
        return None

    date_dirs.sort(key=lambda x: x[0], reverse=True)
    return str(date_dirs[0][1])


def _find_export_file(date_dir: str, file_pattern: str) -> Optional[str]:
    """Find JSON file matching pattern in date directory.

    Expects file_pattern like 'athletes_final' and looks for athletes_final.json.
    Returns full path or None if not found.
    """
    date_path = Path(date_dir)
    expected_name = f"{file_pattern}.json"

    for item in date_path.iterdir():
        if item.is_file() and item.name == expected_name:
            return str(item)

    return None


class ExportSyncFlow(BaseFlow):
    name = "export-sync"
    help = "Sync latest exports from profile to website data directory"

    def __init__(self) -> None:
        super().__init__()

    def run(self, profile: str) -> Dict[str, Any]:
        """Sync exports from profile to website data directory.

        Args:
            profile: Export profile name ('sample' or 'real')

        Returns:
            Dict mapping source entity names to sync results (file path or error)

        Raises:
            ValueError: If any required export source is missing
        """
        results: Dict[str, str] = {}
        errors: List[str] = []
        plans: List[Tuple[str, Path, Any, str]] = []

        for (entity_name, file_pattern), output_name in SYNC_MAPPING.items():
            try:
                base_export_path = config.get_export_path(entity_name, profile=profile)

                date_dir = _find_latest_date_dir(base_export_path)
                if not date_dir:
                    errors.append(
                        f"[export-sync] {entity_name}: no date directory found in {base_export_path}"
                    )
                    continue

                export_file = _find_export_file(date_dir, file_pattern)
                if not export_file:
                    errors.append(
                        f"[export-sync] {entity_name}: {file_pattern}.json not found in {date_dir}"
                    )
                    continue

                with open(export_file, "r", encoding="utf-8") as src:
                    data = json.load(src)

                plans.append((entity_name, Path(export_file), data, output_name))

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
            for entity_name, _source_path, data, output_name in plans:
                staged_output_path = staged_dir / output_name
                with open(staged_output_path, "w", encoding="utf-8") as dst:
                    json.dump(data, dst, ensure_ascii=False, indent=2)

            for entity_name, _source_path, data, output_name in plans:
                staged_output_path = staged_dir / output_name
                output_path = website_data_dir / output_name
                os.replace(staged_output_path, output_path)

                results[entity_name] = str(output_path)
                logger.info(
                    f"[export-sync] {entity_name} → {output_name}: {len(data) if isinstance(data, list) else 1} record(s)"
                )
        finally:
            if staged_dir.exists():
                shutil.rmtree(staged_dir, ignore_errors=True)

        logger.info(f"[export-sync] profile={profile}: synced {len(results)} entities to {website_data_dir}")
        return results

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
        p.add_argument(
            "--profile", dest="profile", required=True,
            choices=["sample", "real"], metavar="PROFILE",
            help="Export profile (sample or real)",
        )
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(profile=args.profile)
        return 0


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="export_sync", description="Export sync flow")
    parser.add_argument(
        "--profile", dest="profile", required=True,
        choices=["sample", "real"], metavar="PROFILE",
        help="Export profile (sample or real)",
    )
    args = parser.parse_args()

    ExportSyncFlow()(profile=args.profile)
