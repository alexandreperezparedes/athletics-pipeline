import os
from abc import ABC, abstractmethod
from typing import Any, Optional
from loguru import logger

_DEFAULT_PARTITIONS = object()


class SinkConnector(ABC):
    """
    Abstract base for sink connectors.

    Symmetric to SourceConnector: implementations write data to a destination
    and return the resolved destination path as a string.
    """

    def __init__(self):
        logger.debug(f"Initializing sink: {self.__class__.__name__}.")

    @abstractmethod
    def run(self, data: Any, destination: str, **kwargs) -> str:
        """Write *data* to *destination*. Returns the resolved path."""

    def _resolve_path(self, destination: str, partitions: Any) -> str:
        """Insert Hive-style partition segments into *destination*.

        Args:
            destination: Full file path, e.g. ``data/bronze/out.jsonl``.
            partitions:  Dict of ``{key: value}`` pairs. Each pair becomes a
                         ``key=value/`` directory segment inserted between the
                         destination directory and filename.
                         ``None``, empty dict, or ``_DEFAULT_PARTITIONS`` sentinel
                         → destination unchanged.

        Returns:
            Resolved path with partition directories inserted.

        Example:
            >>> self._resolve_path("data/out.jsonl", {"date": "20260409"})
            'data/date=20260409/out.jsonl'
        """
        if partitions is _DEFAULT_PARTITIONS or not partitions:
            return destination
        directory, filename = os.path.split(destination)
        for key, value in partitions.items():
            directory = os.path.join(directory, f"{key}={value}")
        return os.path.join(directory, filename)
