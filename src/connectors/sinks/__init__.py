from typing import Dict, Type

from .base import SinkConnector, _DEFAULT_PARTITIONS
from .csv import CSVSink
from .excel import ExcelSink
from .json import JSONSink
from .delta import DeltaSink

_SINKS: Dict[str, Type[SinkConnector]] = {
    "csv": CSVSink,
    "excel": ExcelSink,
    "json": JSONSink,
    "delta": DeltaSink,
}


def get_sink(name: str, **kwargs) -> SinkConnector:
    """
    Factory returning a SinkConnector instance by name.

    Falls back to CSVSink if unknown.
    Extra keyword arguments are forwarded to the sink constructor.
    """
    cls = _SINKS.get(name.lower(), CSVSink)
    return cls(**kwargs)


__all__ = [
    "SinkConnector",
    "CSVSink",
    "ExcelSink",
    "JSONSink",
    "DeltaSink",
    "get_sink",
]

