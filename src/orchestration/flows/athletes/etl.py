"""Athletes full ETL pipeline: Bronze -> Silver (alias lookup) -> Gold (dim).

Produces:
    silver.athletes  - (athlete_id, alias, alias_normalized, alias_source)
    gold.athletes    - canonical dimension (one row per registered athlete)
"""
from __future__ import annotations

import argparse
from typing import Any, Callable, Dict, List, Optional

try:
    from ...core.base_flow import BaseFlow, ALL_LAYERS
except Exception:
    from src.orchestration.core.base_flow import BaseFlow, ALL_LAYERS  # type: ignore


class AthletesFlow(BaseFlow):
    name = "athletes"
    help = "Athletes dimension pipeline (Bronze -> Silver alias lookup -> Gold dim)"
    dependants: List[Any] = []  # populated in Task 5.5

    def run(
        self,
        layers: Optional[List[str]] = None,
        date: Optional[str] = None,
        export: bool = False,
    ) -> Dict[str, Any]:
        raise NotImplementedError("AthletesFlow.run pending implementation in Task 5.2-5.4")

    def add_subparser(self, sub: Any) -> None:
        p = sub.add_parser(self.name, help=self.help)
        p.add_argument(
            "--layer", dest="layers", nargs="+",
            choices=list(ALL_LAYERS), default=None, metavar="LAYER",
            help="Layers to run (bronze silver gold). Defaults to all three.",
        )
        p.add_argument("--date", default=None, help="Bronze partition date YYYYMMDD")
        p.add_argument("--export", action="store_true", default=False)
        p.set_defaults(func=self._run_from_args)

    def _run_from_args(self, args: argparse.Namespace) -> int:
        self.run(layers=args.layers, date=args.date, export=args.export)
        return 0


athletes_etl_flow: Callable = AthletesFlow()
