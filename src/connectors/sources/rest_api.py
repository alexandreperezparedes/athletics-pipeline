"""Generic REST API connector base class."""
from abc import abstractmethod
from typing import Any, Dict, List

import requests
from loguru import logger

from .base import SourceConnector


class RestApiConnector(SourceConnector):
    """
    Generic base for REST API connectors.

    Subclasses must implement:
        - authenticate(): obtain credentials and configure self.session
        - fetch_records(source, **kwargs): return a list of flat dicts

    run() orchestrates: authenticate → fetch_records → return List[Dict].

    The `source` parameter in run()/fetch_records() is connector-specific:
    it may be an endpoint path, a collection name, a query, etc.
    """

    def __init__(self):
        super().__init__()
        self.session = requests.Session()
        self._authenticated: bool = False

    @abstractmethod
    def authenticate(self) -> None:
        """Obtain credentials and apply them to self.session (headers, params, etc.)."""

    @abstractmethod
    def fetch_records(self, source: str, **kwargs) -> List[Dict[str, Any]]:
        """
        Fetch records from the API.

        Args:
            source: connector-specific identifier (endpoint, collection, query, ...)
            **kwargs: additional options forwarded by the caller

        Returns:
            List of flat dicts.
        """

    def run(self, source: str, **kwargs) -> List[Dict[str, Any]]:
        if not self._authenticated:
            self.authenticate()
            self._authenticated = True

        records = self.fetch_records(source, **kwargs)
        if not records:
            logger.warning(f"No records returned from '{source}'")
        else:
            logger.info(f"Fetched {len(records)} record(s) from '{source}'")
        return records
