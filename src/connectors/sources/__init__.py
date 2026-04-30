from typing import Dict, Type

from .base import SourceConnector
from .csv import CSVConnector
from .excel import ExcelConnector
from .delta import DeltaConnector
from .json import JsonConnector
from .rest_api import RestApiConnector
from .firebase import FirebaseConnector
from .api import APIConnector

_CONNECTORS: Dict[str, Type[SourceConnector]] = {
    "csv": CSVConnector,
    "excel": ExcelConnector,
    "firebase": FirebaseConnector,
    "delta": DeltaConnector,
    "json": JsonConnector,
    "api": APIConnector,
}


def get_connector(name: str, **kwargs) -> SourceConnector:
    """
    Factory returning a SourceConnector instance by name.

    Falls back to CSVConnector if unknown.
    Extra keyword arguments are forwarded to the connector constructor.
    """
    cls = _CONNECTORS.get(name.lower(), CSVConnector)
    return cls(**kwargs)


__all__ = [
    "SourceConnector",
    "CSVConnector",
    "ExcelConnector",
    "DeltaConnector",
    "RestApiConnector",
    "FirebaseConnector",
    "APIConnector",
    "JsonConnector",
    "get_connector",
]
