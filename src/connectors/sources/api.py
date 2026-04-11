"""Generic REST API source connector."""
from typing import Any, Dict, List, Optional
from urllib.parse import urljoin

from loguru import logger

from .rest_api import RestApiConnector


class APIConnector(RestApiConnector):
    """
    Generic REST API connector.

    Represents a connection to a REST API (base URL + auth). Each call to
    run(source) targets a specific source, making the connector reusable
    across multiple sources of the same API.

    Supported auth types:
        - 'bearer'  — Authorization: Bearer <api_key>
        - 'basic'   — HTTP Basic Auth (api_user / api_password)
        - 'api_key' — api_key injected as a 'key' query parameter per request

    Usage:
        connector = APIConnector(
            url="https://api.example.com",
            api_key="secret",
            auth_type="bearer",
        )
        df_athletes = connector.run("/v1/athletes")
        df_events   = connector.run("/v1/events", method="POST", payload={...})
    """

    SUPPORTED_AUTH_TYPES = {"bearer", "basic", "api_key"}

    def __init__(
        self,
        url: str,
        api_key: Optional[str] = None,
        auth_type: Optional[str] = None,
        api_user: Optional[str] = None,
        api_password: Optional[str] = None,
        headers: Optional[Dict[str, str]] = None,
    ):
        """
        Configure the API connection.

        Args:
            url: Base URL of the API (e.g. 'https://api.example.com').
            api_key: API key for 'bearer' and 'api_key' auth types.
            auth_type: Authentication type. One of: 'bearer', 'basic', 'api_key'.
            api_user: Username for 'basic' auth.
            api_password: Password for 'basic' auth.
            headers: Default HTTP headers applied to every request.
                     Defaults to {'accept': 'application/json'}.
        """
        super().__init__()

        if auth_type is not None and auth_type not in self.SUPPORTED_AUTH_TYPES:
            raise ValueError(
                f"Invalid auth_type '{auth_type}'. Must be one of {self.SUPPORTED_AUTH_TYPES}."
            )

        if auth_type in {"bearer", "api_key"} and not api_key:
            raise ValueError(f"auth_type '{auth_type}' requires 'api_key'.")

        if auth_type == "basic" and (not api_user or not api_password):
            raise ValueError("auth_type 'basic' requires both 'api_user' and 'api_password'.")

        self._base_url = url.rstrip("/") + "/"
        self._api_key = api_key
        self._auth_type = auth_type
        self._api_user = api_user
        self._api_password = api_password
        self._headers: Dict[str, str] = (
            headers if headers is not None else {"accept": "application/json"}
        )

    # ------------------------------------------------------------------
    # RestApiConnector interface
    # ------------------------------------------------------------------

    def authenticate(self) -> None:
        """Apply credentials to self.session based on the configured auth_type."""
        if self._auth_type == "bearer":
            self.session.headers.update({"Authorization": f"Bearer {self._api_key}"})
        elif self._auth_type == "basic":
            self.session.auth = (self._api_user, self._api_password)

        self.session.headers.update(self._headers)
        logger.info(f"APIConnector authenticated (auth_type={self._auth_type or 'none'}).")

    def fetch_records(self, source: str, **kwargs) -> List[Dict[str, Any]]:
        """
        Fetch records from the given source.

        Args:
            source: Endpoint path relative to the base URL (e.g. '/v1/athletes').
            **kwargs:
                method  (str)            — HTTP method, 'GET' or 'POST'. Defaults to 'GET'.
                params  (Dict[str, Any]) — Query parameters.
                payload (Dict[str, Any]) — Request body for POST requests.

        Returns:
            List of flat dicts.
        """
        method = kwargs.pop("method", "GET").strip().upper()
        params: Dict[str, Any] = dict(kwargs.pop("params", None) or {})
        payload: Dict[str, Any] = dict(kwargs.pop("payload", None) or {})

        if method not in {"GET", "POST"}:
            raise ValueError(f"Unsupported HTTP method '{method}'.")

        if self._auth_type == "api_key":
            params["key"] = self._api_key

        url = urljoin(self._base_url, source.lstrip("/"))

        if method == "GET":
            response = self._get_response(url, params)
        else:
            response = self._post_response(url, payload, params)

        response.raise_for_status()
        return self._parse_response(response.json(), url)

    # ------------------------------------------------------------------
    # Private helpers
    # ------------------------------------------------------------------

    def _get_response(self, url: str, params: Dict[str, Any]):
        return self.session.get(url, params=params)

    def _post_response(self, url: str, payload: Dict[str, Any], params: Dict[str, Any]):
        self.session.headers.setdefault("content-type", "application/json")
        return self.session.post(url, json=payload, params=params)

    def _parse_response(self, data: Any, url: str) -> List[Dict[str, Any]]:
        if isinstance(data, list):
            return data

        if isinstance(data, dict):
            for key in ("data", "results", "items", "records"):
                if isinstance(data.get(key), list):
                    logger.debug(f"Unwrapping response envelope key '{key}'.")
                    return data[key]
            return [data]

        logger.warning(f"Unexpected JSON response type from '{url}': {type(data).__name__}.")
        return []
