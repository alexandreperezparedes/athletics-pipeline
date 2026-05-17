"""Firebase Firestore connector (ADR Encoder / Jumping).

Authentication: Firebase email/password → REST ID token.
Data source: Cloud Firestore REST API.

Usage:
    from src.connectors.sources import FirebaseConnector

    connector = FirebaseConnector(user="me@mail.com", password="your-password")
    df = connector.run("entrenamientos")
"""
import json
from typing import Any, Dict, List, Optional
from loguru import logger
from .rest_api import RestApiConnector

# ---------------------------------------------------------------------------
# Known Firebase projects: {name: {"api_key": ..., "project_id": ...}}
# ---------------------------------------------------------------------------
# Public Web API key extracted from vendor APK. Not a secret per Firebase docs;
# vendor enforces auth via Firestore rules + admin-only account creation.
FIREBASE_PROJECTS = {
    "adr": {
        "api_key": "AIzaSyBkQXjU31NGRC1zF86ShyT_lf4Y8N9C9z0",
        "project_id": "adr-encoder",
    },
}


class FirebaseConnector(RestApiConnector):
    """
    Connector for Firebase Firestore projects.

    Credentials can be supplied in two ways:
        - By project name (key in FIREBASE_PROJECTS dict):
              FirebaseConnector(project="adr")
        - By passing values directly:
              FirebaseConnector(api_key="AIza...", project_id="adr-encoder")
    """

    def __init__(
        self,
        user: str,
        password: str,
        project: Optional[str] = "adr",
        api_key: Optional[str] = None,
        project_id: Optional[str] = None,
    ):
        super().__init__()
        self._uid: str = ""
        self._user = user
        self._password = password

        if api_key and project_id:
            self._api_key = api_key
            self._project_id = project_id
        elif project:
            entry = FIREBASE_PROJECTS.get(project)
            if entry is None:
                raise ValueError(
                    f"Unknown Firebase project '{project}'. "
                    f"Available: {list(FIREBASE_PROJECTS)}"
                )
            self._api_key = entry["api_key"]
            self._project_id = entry["project_id"]
        else:
            raise ValueError("Provide either 'project' name or both 'api_key' and 'project_id'.")

        self._auth_url = (
            f"https://identitytoolkit.googleapis.com/v1/accounts:signInWithPassword"
            f"?key={self._api_key}"
        )
        self._firestore_base = (
            f"https://firestore.googleapis.com/v1/projects/{self._project_id}"
            f"/databases/(default)/documents"
        )

    def authenticate(self) -> None:
        resp = self.session.post(
            self._auth_url,
            json={"email": self._user, "password": self._password, "returnSecureToken": True},
        )
        resp.raise_for_status()
        payload = resp.json()

        self._uid = payload["localId"]
        self.session.headers.update({"Authorization": f"Bearer {payload['idToken']}"})
        logger.info(f"Firebase authenticated (uid={self._uid})")

    def fetch_records(self, source: str, **kwargs) -> List[Dict[str, Any]]:
        """
        Fetch all documents from `source` subcollection across every athlete.

        Args:
            source: "entrenamientos", "progresos", or "perfiles"
        """
        athletes = self._list_athletes()
        logger.info(f"Found {len(athletes)} athlete profile(s) for uid={self._uid}")

        all_records: List[Dict[str, Any]] = []
        for athlete in athletes:
            athlete_id = athlete["_doc_id"]
            athlete_name = f"{athlete.get('nombre', '')} {athlete.get('apellidos', '')}".strip()

            docs = self._list_subcollection(athlete_id, source)
            for doc in docs:
                doc["_athlete_id"] = athlete_id
                doc["_athlete_name"] = athlete_name
            all_records.extend(docs)

        logger.info(f"Fetched {len(all_records)} record(s) from '{source}'")
        return all_records

    def _list_athletes(self) -> List[Dict[str, Any]]:
        """Return all athlete profile docs for the authenticated user.

        Excludes the ``registro`` document (account metadata) but includes
        the auto-created ``encoder_personal_*`` profile and any manually
        created athlete profiles (``{nombre}_{random}`` pattern).
        """
        url = f"{self._firestore_base}/{self._uid}"
        resp = self.session.get(url)
        resp.raise_for_status()

        docs = resp.json().get("documents", [])
        return [
            self._parse_document(d)
            for d in docs
            if d.get("name", "").split("/")[-1] != "registro"
        ]

    def _list_subcollection(
        self, athlete_id: str, subcollection: str
    ) -> List[Dict[str, Any]]:
        url = f"{self._firestore_base}/{self._uid}/{athlete_id}/{subcollection}"
        records: List[Dict[str, Any]] = []
        page_token: Optional[str] = None

        while True:
            params: Dict[str, str] = {}
            if page_token:
                params["pageToken"] = page_token

            resp = self.session.get(url, params=params)

            if resp.status_code == 404:
                break
            resp.raise_for_status()

            body = resp.json()
            for doc in body.get("documents", []):
                records.append(self._parse_document(doc))

            page_token = body.get("nextPageToken")
            if not page_token:
                break

        return records

    @staticmethod
    def _parse_document(doc: Dict) -> Dict[str, Any]:
        doc_id = doc.get("name", "").split("/")[-1]
        record: Dict[str, Any] = {"_doc_id": doc_id}

        for key, typed_val in doc.get("fields", {}).items():
            value = FirebaseConnector._unwrap(typed_val)
            record[key] = json.dumps(value) if isinstance(value, (list, dict)) else value

        return record

    @staticmethod
    def _unwrap(typed_val: Dict) -> Any:
        if "stringValue" in typed_val:
            return typed_val["stringValue"]
        if "integerValue" in typed_val:
            return int(typed_val["integerValue"])
        if "doubleValue" in typed_val:
            return float(typed_val["doubleValue"])
        if "booleanValue" in typed_val:
            return typed_val["booleanValue"]
        if "timestampValue" in typed_val:
            return typed_val["timestampValue"]
        if "nullValue" in typed_val:
            return None
        if "arrayValue" in typed_val:
            return [
                FirebaseConnector._unwrap(item)
                for item in typed_val["arrayValue"].get("values", [])
            ]
        if "mapValue" in typed_val:
            return {
                k: FirebaseConnector._unwrap(v)
                for k, v in typed_val["mapValue"].get("fields", {}).items()
            }
        return None
