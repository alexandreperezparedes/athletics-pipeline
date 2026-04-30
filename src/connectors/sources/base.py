import os
from abc import ABC, abstractmethod
from typing import Any, List, Optional
from loguru import logger

_MODES = ("latest", "exact", "gte", "lte", "all")


class SourceConnector(ABC):
    """
    Abstract base for source connectors.

    Implementations must return data from `run()`. File-based connectors
    return a Spark DataFrame; API-based connectors return their native format
    (e.g. ``List[Dict]``).
    """

    def __init__(self):
        logger.debug(f"Initializing connector: {self.__class__.__name__}.")

    @abstractmethod
    def run(self, source: str, **kwargs) -> Any:
        """Read data from *source* and return it in the connector's native format."""
        pass

    def _get_partition_dirs(
        self,
        source: str,
        date: Optional[str] = None,
        mode: str = "latest",
    ) -> List[str]:
        """Return partition directories to read, filtered by mode.

        Modes:
          ``latest`` — most recent partition (default).
          ``exact``  — partition matching ``date`` exactly; requires ``date``.
          ``gte``    — all partitions >= ``date``; requires ``date``.
          ``lte``    — all partitions <= ``date``; requires ``date``.
          ``all``    — every partition.
        """
        if mode not in _MODES:
            raise ValueError(f"Unknown mode '{mode}'. Supported: {_MODES}")
        if mode in ("exact", "gte", "lte") and not date:
            raise ValueError(f"date is required for mode='{mode}'")

        if not os.path.isdir(source):
            raise FileNotFoundError(f"No data at {source}")
        all_names = sorted(d for d in os.listdir(source) if d.startswith("partition="))
        if not all_names:
            raise FileNotFoundError(f"No partitions in {source}")

        if mode == "latest":
            names = [all_names[-1]]
        elif mode == "all":
            names = all_names
        elif mode == "exact":
            names = [n for n in all_names if n == f"partition={date}"]
        elif mode == "gte":
            names = [n for n in all_names if n.split("=")[1] >= date]
        elif mode == "lte":
            names = [n for n in all_names if n.split("=")[1] <= date]

        if not names:
            raise FileNotFoundError(f"No partitions matching mode='{mode}' date='{date}' in {source}")
        return [os.path.join(source, n) for n in names]
