from __future__ import annotations

import argparse
from typing import Any, Optional

from ....connectors.sinks.delta import DeltaSink
from ....connectors.sinks.json import JSONSink
from ....etl.dimensions import write_mapping_dimension
from ....utils.config import config
from ...core.base_flow import BaseFlow, EXPORT_FILENAMES
from ..adr.etl import AdrFlow
from ..chronojump.etl import ChronojumpFlow
from ..jump_results.etl import JumpResultsFlow
from ..jump_results.jump_types import jump_type_mapping_dataframe, jump_types_dataframe


class AdrJumpsFlow(BaseFlow):
    name = "adr-jumps"
    help = "Ingest ADR jumps and promote them through Silver"

    def run(
        self,
        layers: Optional[list[str]] = None,
        user: Optional[str] = None,
        password: Optional[str] = None,
        date: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = False,
    ) -> dict[str, Any]:
        return AdrFlow().run(
            collections=["jumping_sessions"],
            user=user,
            password=password,
            layers=layers or ["bronze", "silver"],
            date=date,
            export=False,
            emit_metrics=emit_metrics,
            dependencies=dependencies,
        )

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.add_argument("--layer", dest="layers", nargs="+", choices=["bronze", "silver"])
        parser.add_argument("--date", default=None)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(layers=args.layers, date=args.date)
        return 0


class ChronojumpJumpsFlow(BaseFlow):
    name = "chronojump-jumps"
    help = "Ingest Chronojump jumps and promote them through Silver"

    def run(
        self,
        layers: Optional[list[str]] = None,
        mode: str = "full",
        source_path: Optional[str] = None,
        source_strategy: Optional[str] = None,
        date: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = False,
    ) -> dict[str, Any]:
        return ChronojumpFlow().run(
            layers=layers or ["bronze", "silver"],
            mode=mode,
            source_path=source_path,
            source_strategy=source_strategy,
            date=date,
            export=False,
            emit_metrics=emit_metrics,
            dependencies=dependencies,
        )

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.add_argument("--layer", dest="layers", nargs="+", choices=["bronze", "silver"])
        parser.add_argument("--mode", default="full", choices=["full", "incremental"])
        parser.add_argument("--source-path", default=None)
        parser.add_argument("--source-strategy", default=None)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(
            layers=args.layers,
            mode=args.mode,
            source_path=args.source_path,
            source_strategy=args.source_strategy,
        )
        return 0


class JumpTypesFlow(BaseFlow):
    name = "jump-types"
    help = "Regenerate the unified jump type dimension"

    def run(
        self,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = False,
    ) -> dict[str, Any]:
        spark = config.get_spark()
        df = jump_types_dataframe(spark)
        mapping = jump_type_mapping_dataframe(spark)
        write_mapping_dimension(mapping, table="silver.jump_type_mappings")
        DeltaSink().run(df, table="gold.jump_types", mode="overwrite")
        destination = None
        if export:
            destination = self.resolve_export_destination(
                EXPORT_FILENAMES["jump_types"], profile=export_profile
            )
            JSONSink().run(df, destination, partitions=None, format="json")
        self.publish_run_summary(
            title="jump types run summary",
            details={"export": export},
            emit_metrics=emit_metrics,
        )
        return {"silver": mapping, "gold": df, "export": destination}

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.add_argument("--export", action="store_true", default=False)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(export=args.export)
        return 0


class JumpsFlow(BaseFlow):
    name = "jumps"
    help = "Ingest jump sources and build unified jump dimensions and results"

    def run(
        self,
        user: Optional[str] = None,
        password: Optional[str] = None,
        mode: str = "full",
        source_path: Optional[str] = None,
        source_strategy: Optional[str] = None,
        date: Optional[str] = None,
        export: bool = False,
        export_profile: Optional[str] = None,
        emit_metrics: bool = True,
        dependencies: bool = True,
    ) -> dict[str, Any]:
        results = {}
        if dependencies:
            results["adr"] = AdrJumpsFlow().run(
                user=user,
                password=password,
                date=date,
                emit_metrics=emit_metrics,
                dependencies=False,
            )
            results["chronojump"] = ChronojumpJumpsFlow().run(
                mode=mode,
                source_path=source_path,
                source_strategy=source_strategy,
                date=date,
                emit_metrics=emit_metrics,
                dependencies=False,
            )

        jump_types = JumpTypesFlow().run(
            export=export,
            export_profile=export_profile,
            emit_metrics=emit_metrics,
            dependencies=False,
        )
        jump_results = JumpResultsFlow().run(
            export=export,
            export_profile=export_profile,
            emit_metrics=emit_metrics,
        )
        self.publish_run_summary(
            title="jumps run summary",
            details={"export": export},
            emit_metrics=emit_metrics,
        )
        return {**results, "jump_types": jump_types, "jump_results": jump_results}

    def add_subparser(self, sub: Any) -> None:
        parser = sub.add_parser(self.name, help=self.help)
        parser.add_argument("--date", default=None)
        parser.add_argument("--mode", default="full", choices=["full", "incremental"])
        parser.add_argument("--source-path", default=None)
        parser.add_argument("--source-strategy", default=None)
        parser.add_argument("--export", action="store_true", default=False)
        parser.add_argument("--no-dependencies", dest="dependencies", action="store_false", default=True)
        parser.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(
            date=args.date,
            mode=args.mode,
            source_path=args.source_path,
            source_strategy=args.source_strategy,
            export=args.export,
            dependencies=args.dependencies,
        )
        return 0
