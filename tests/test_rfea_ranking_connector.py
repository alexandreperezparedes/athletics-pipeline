from __future__ import annotations

import json
from typing import Any, Dict

from src.connectors.sources import rfea_ranking as ranking_module
from src.connectors.sources.rfea_ranking import (
    RfeaRankingConnector,
    SOURCE_TO_CANONICAL_FIELDS,
)


def _ranking_scope(event: str = "60ml", season: str = "2025") -> Dict[str, str]:
    return {
        "scope_type": "ranking",
        "season": season,
        "event": event,
        "cat": "145",
        "master": "0",
        "type": "4",
        "wind": "false",
        "all": "false",
        "foreign": "1",
        "fed": "0",
        "club": "0",
        "short": "0",
        "circuito": "false",
        "crono": "false",
    }


def test_source_field_mapping_is_complete():
    expected = {
        "MARCA": "performance_mark",
        "ST": "reaction_time",
        "VIENTO": "wind",
        "F.N.": "birth_date",
        "PAÍS": "country",
        "FED.": "federation",
        "CLUB": "club",
        "CAMPEONATO": "championship",
        "POS.": "position",
        "CIUDAD": "city",
        "FECHA": "event_date",
    }
    assert SOURCE_TO_CANONICAL_FIELDS == expected


def test_scope_key_is_deterministic():
    connector = RfeaRankingConnector()
    a = connector.build_scope_key({"season": "2025", "event": "100m"})
    b = connector.build_scope_key({"event": "100m", "season": "2025"})
    assert a == b


def test_extract_athlete_id_from_href():
    connector = RfeaRankingConnector()
    href = "/ranking/atleta?atleta=0017Q00000dKYbQQAW"
    assert connector._extract_athlete_id_from_href(href) == "0017Q00000dKYbQQAW"


def test_build_ranking_scope_endpoint():
    connector = RfeaRankingConnector()
    endpoint = connector._build_ranking_scope_endpoint(
        base="https://atletismorfea.es",
        filters={
            "season": "2025",
            "cat": "absoluto",
            "master": "false",
            "wind": "false",
            "all": "false",
            "foreign": "false",
            "event": "60ml",
            "fed": "0",
            "club": "0",
            "short": "false",
            "circuito": "false",
            "crono": "false",
        },
        page=1,
        count=4000,
    )
    assert endpoint.endswith(
        "/ranking/2025/absoluto/false/false/false/false/60ml/0/0/4000/1/false/false/false"
    )


def test_preserve_non_whitelisted_headers():
    connector = RfeaRankingConnector()

    rows = connector._extract_rows_from_html(
        """
        <table class='tabla_ranking'>
          <tr><th>ATLETA</th><th>MARCA</th><th>RANK</th></tr>
          <tr>
            <td>Ana Runner</td>
            <td>6.60</td>
            <td>1</td>
          </tr>
        </table>
        """
    )

    assert rows == [{"ATLETA": "Ana Runner", "MARCA": "6.60", "RANK": "1", "event_name": ""}]


def test_discover_filter_combinations_builds_event_scopes(monkeypatch):
    captured = {"url": ""}

    class FakeResponse:
        def __init__(self, payload: Dict[str, Any]) -> None:
            self._payload = payload
            self.status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Dict[str, Any]:
            return self._payload

        @property
        def text(self) -> str:
            return ""

    def fake_get(*args: Any, **kwargs: Any) -> FakeResponse:
        captured["url"] = str(args[0])
        return FakeResponse(
            {
                "event": [{"key": "60ml::0"}, {"key": "100::0"}],
                "type": [{"key": ""}, {"key": "4"}, {"key": "5"}],
            }
        )

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    connector = RfeaRankingConnector()
    combos = connector._discover_filter_combinations(
        base="https://atletismorfea.es",
        season="2025",
        include_foreign=False,
        all_modes=False,
        style_values=["AL"],
        gender_values=["2"],
    )
    assert len(combos) == 4
    assert {c["event"] for c in combos} == {"60ml", "100"}
    assert {c["type"] for c in combos} == {"4", "5"}
    assert captured["url"].endswith("/options/ranking/2025/AL/145/0/2/0")


def test_raw_scope_metadata(monkeypatch):
    requested_urls = []

    class FakeResponse:
        status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Dict[str, Any]:
            return {
                "event": [{"key": "a1v7Q000000twiaQAA::1", "value": "200m ST"}],
                "type": [{"key": "4", "value": "Velocidad"}],
            }

        @property
        def text(self) -> str:
            return ""

    def fake_get(url: str, *args: Any, **kwargs: Any) -> FakeResponse:
        requested_urls.append(url)
        return FakeResponse()

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    connector = RfeaRankingConnector()

    combos = connector._discover_filter_combinations(
        base="https://atletismorfea.es",
        season="2025",
        include_foreign=False,
        all_modes=False,
        style_values=["AL"],
        gender_values=["2"],
    )

    assert requested_urls
    assert combos == [
        {
            "style": "AL",
            "style_label": "Pista",
            "category_key": "145",
            "category_label": "Absoluta",
            "master": "0",
            "gender": "2",
            "gender_label": "Femenino",
            "type": "4",
            "type_label": "Velocidad",
            "event": "a1v7Q000000twiaQAA",
            "event_label": "200m ST",
            "event_variant": "1",
            "wind": "false",
            "all": "false",
            "foreign": "0",
            "fed": "0",
            "club": "0",
            "circuito": "false",
            "crono": "false",
        }
    ]


def test_event_variant(monkeypatch):
    class FakeResponse:
        status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Dict[str, Any]:
            return {
                "event": [{"key": "a1v7Q000000twiaQAA::1", "value": "200m ST"}],
                "type": [{"key": "4", "value": "Velocidad"}],
            }

        @property
        def text(self) -> str:
            return ""

    monkeypatch.setattr(
        "src.connectors.sources.rfea_ranking.requests.get", lambda *args, **kwargs: FakeResponse()
    )
    connector = RfeaRankingConnector()

    combos = connector._discover_filter_combinations(
        base="https://atletismorfea.es",
        season="2025",
        include_foreign=False,
        all_modes=False,
    )

    assert combos[0]["event"] == "a1v7Q000000twiaQAA"
    assert combos[0]["event_variant"] == "1"
    assert "short" not in combos[0]


def test_run_respects_max_pages_per_scope(monkeypatch):
    connector = RfeaRankingConnector()
    requested_pages = []

    monkeypatch.setattr(
        connector,
        "_discover_filter_space",
        lambda **kwargs: [{"scope_type": "ranking", "season": "2025", "event": "60ml"}],
    )
    monkeypatch.setattr(
        connector, "_extract_rows_from_response", lambda payload: [{"athlete_id": "A1"}]
    )

    def fake_fetch_scope_page(*args: Any, **kwargs: Any) -> Dict[str, Any]:
        requested_pages.append(kwargs["page"])
        return {"rows": [{"athlete_id": "A1"}]}

    monkeypatch.setattr(connector, "_fetch_scope_page", fake_fetch_scope_page)

    rows = connector.run(
        mode="season",
        seasons=["2025"],
        discovery_mode="ranking",
        max_pages=10,
        max_pages_per_scope=2,
    )

    assert requested_pages == [1, 2]
    assert len(rows) == 2


def test_row_hash_ignores_fetched_at():
    connector = RfeaRankingConnector()

    first = connector._normalize_row_payload(
        row={"ATLETA": "Runner One", "MARCA": "6.60"},
        source_url="https://example.test/one",
        page_number=1,
        filters={"season": "2025"},
        scope_key="scope-1",
    )
    second = connector._normalize_row_payload(
        row={"ATLETA": "Runner One", "MARCA": "6.60"},
        source_url="https://example.test/one",
        page_number=1,
        filters={"season": "2025"},
        scope_key="scope-1",
    )

    assert first["row_hash"] == second["row_hash"]


def test_discover_filter_combinations_uses_backend_type_keys(monkeypatch):
    class FakeResponse:
        status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Dict[str, Any]:
            return {
                "event": [{"key": "evt::0"}],
                "type": [{"key": ""}, {"key": "4"}, {"key": "113"}],
            }

        @property
        def text(self) -> str:
            return ""

    def fake_get(*args: Any, **kwargs: Any) -> FakeResponse:
        return FakeResponse()

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    connector = RfeaRankingConnector()
    combos = connector._discover_filter_combinations(
        base="https://atletismorfea.es",
        season="2025",
        include_foreign=False,
        all_modes=False,
    )
    assert {c["type"] for c in combos} == {"4", "113"}


def test_discovery_covers_all_styles_and_genders(monkeypatch):
    requested_urls = []

    class FakeResponse:
        status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Dict[str, Any]:
            return {
                "event": [{"key": "evt::0", "value": "100m"}],
                "type": [{"key": "4", "value": "Velocidad"}],
            }

        @property
        def text(self) -> str:
            return ""

    def fake_get(url: str, *args: Any, **kwargs: Any) -> FakeResponse:
        requested_urls.append(url)
        return FakeResponse()

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    connector = RfeaRankingConnector()

    combos = connector._resolve_filters_by_season(
        base="https://atletismorfea.es",
        season="2025",
        include_foreign=False,
        all_modes=False,
        reuse_filters=False,
    )

    assert {scope["style"] for scope in combos} == {"PC", "AL", "RT", "MA"}
    assert {scope["gender"] for scope in combos} == {"1", "2"}
    assert all(scope["scope_type"] == "ranking" for scope in combos)
    assert any("/options/ranking/2025/PC/145/0/1/0" in url for url in requested_urls)
    assert any("/options/ranking/2025/AL/145/0/2/0" in url for url in requested_urls)
    assert any("/options/ranking/2025/RT/145/0/1/0" in url for url in requested_urls)
    assert any("/options/ranking/2025/MA/145/0/2/0" in url for url in requested_urls)


def test_ranking_discovery_stops_on_no_new_ids(monkeypatch):
    class FakeResponse:
        def __init__(self, payload: Any) -> None:
            self._payload = payload
            self.status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Any:
            return self._payload

        @property
        def text(self) -> str:
            return str(self._payload)

    calls = {"ranking": 0}

    def fake_get(url: str, *args: Any, **kwargs: Any) -> FakeResponse:
        if "/options/ranking/" in url:
            if not url.endswith("/AL/145/0/2/0"):
                return FakeResponse({"prueba": [], "type": [{"key": "4"}]})
            return FakeResponse({"prueba": [{"id": "60ml"}]})
        if "/ranking/" in url:
            calls["ranking"] += 1
            if calls["ranking"] == 1:
                return FakeResponse(
                    """
                    <table class='tabla_ranking'>
                      <th>MARCA</th>
                      <tr><td>6.60</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr>
                    </table>
                    """
                )
            return FakeResponse(
                """
                <table class='tabla_ranking'>
                  <th>MARCA</th>
                  <tr><td>6.61</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr>
                </table>
                """
            )
        raise AssertionError(f"Unexpected URL {url}")

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    connector = RfeaRankingConnector()
    scopes = connector._discover_ranking_scopes(
        base="https://atletismorfea.es",
        season="2025",
        page_size=4000,
        max_pages=10,
        include_foreign=False,
        all_modes=False,
    )
    assert len(scopes) == 1
    assert calls["ranking"] == 2


def test_run_ranking_mode_builds_rows(monkeypatch):
    class FakeResponse:
        def __init__(self, payload: Any) -> None:
            self._payload = payload
            self.status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Any:
            if isinstance(self._payload, Exception):
                raise self._payload
            return self._payload

        @property
        def text(self) -> str:
            return str(self._payload)

    call_order = []

    def fake_get(url: str, *args: Any, **kwargs: Any) -> FakeResponse:
        call_order.append(url)
        if "/options/ranking/" in url:
            return FakeResponse({"prueba": [{"id": "60ml"}]})
        if "/ranking/2025/" in url and "/4000/1/" in url:
            return FakeResponse(
                """
                <div class='c_e_accordion_container'>
                  <table class='tabla_ranking'>
                    <th>MARCA</th><th>PAÍS</th>
                    <tr>
                      <td>6.60</td><td>ESP</td>
                      <td><a href='/ranking/atleta?atleta=A1'>Athlete</a></td>
                    </tr>
                  </table>
                </div>
                """
            )
        if "/ranking/2025/" in url and "/4000/2/" in url:
            return FakeResponse("")
        return FakeResponse("")

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    connector = RfeaRankingConnector()
    rows = connector.run(
        mode="season",
        seasons=["2025"],
        discovery_mode="ranking",
        page_size=4000,
        max_pages_per_scope=5,
    )
    assert rows
    assert rows[0]["athlete_id"] == "A1"
    assert rows[0]["MARCA"] == "6.60"
    assert any("/options/ranking/2025" in url for url in call_order)


def test_normalize_row_payload_has_no_top_level_filter_columns():
    connector = RfeaRankingConnector()
    filters = {
        "season": "2025",
        "style": "AL",
        "style_label": "Pista",
        "category_key": "145",
        "category_label": "Absoluta",
        "master": "0",
        "gender": "2",
        "gender_label": "Femenino",
        "type": "4",
        "type_label": "Velocidad",
        "event": "a1v7Q000000twiaQAA",
        "event_label": "200m ST",
        "event_variant": "1",
        "wind": "false",
        "foreign": "1",
        "fed": "0",
        "club": "0",
        "circuito": "false",
        "crono": "false",
    }

    row = connector._normalize_row_payload(
        row={
            "ATLETA": "Ana Runner",
            "MARCA": "6.60",
            "CLUB": "Club Sprint",
            "FED.": "CAT",
            "athlete_id": "A1",
        },
        source_url="https://atletismorfea.es/ranking/atleta",
        page_number=1,
        filters=filters,
        scope_key="scope-1",
    )

    assert row["athlete_id"] == "A1"
    assert row["event_name"] == "200m ST"
    assert row["CLUB"] == "Club Sprint"
    assert row["FED."] == "CAT"
    assert "athlete_name" not in row
    for field in filters:
        assert field not in row
    assert json.loads(row["filters"]) == filters


def test_request_with_retries_records_failure(monkeypatch):
    class FakeResponse:
        def __init__(self, status_code: int, body: str = "") -> None:
            self.status_code = status_code
            self._body = body

        @property
        def text(self) -> str:
            return self._body

    calls = {"count": 0}

    def fake_get(*args: Any, **kwargs: Any) -> FakeResponse:
        calls["count"] += 1
        return FakeResponse(403, "blocked")

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    monkeypatch.setattr("src.connectors.sources.rfea_ranking.time.sleep", lambda *_: None)

    connector = RfeaRankingConnector(
        retry_max_attempts=3, retry_base_seconds=1, retry_max_seconds=360
    )
    response = connector._request_with_retries(
        "https://atletismorfea.es/ranking/2025/test",
        context={"stage": "fetch_page", "page": 1},
    )

    assert response is None
    assert calls["count"] == 3
    assert len(connector.get_failures()) == 1
    assert connector.get_failures()[0]["status_code"] == 403
    assert connector.get_failures()[0]["attempts"] == 3


def test_run_fetches_distinct_discovered_ranking_scopes(monkeypatch):
    connector = RfeaRankingConnector()
    scopes = [
        {
            "scope_type": "ranking",
            "season": "2025",
            "style": "AL",
            "style_label": "Pista",
            "category_key": "145",
            "category_label": "Absoluta",
            "master": "0",
            "gender": "2",
            "gender_label": "Femenino",
            "type": "4",
            "type_label": "Velocidad",
            "wind": "false",
            "all": "false",
            "foreign": "1",
            "event": "evt-a",
            "event_label": "100m",
            "event_variant": "0",
            "fed": "0",
            "club": "0",
            "circuito": "false",
            "crono": "false",
        },
        {
            "scope_type": "ranking",
            "season": "2025",
            "style": "PC",
            "style_label": "Short track",
            "category_key": "145",
            "category_label": "Absoluta",
            "master": "0",
            "gender": "1",
            "gender_label": "Masculino",
            "type": "4",
            "type_label": "Velocidad",
            "wind": "false",
            "all": "false",
            "foreign": "1",
            "event": "evt-b",
            "event_label": "200m ST",
            "event_variant": "1",
            "fed": "0",
            "club": "0",
            "circuito": "false",
            "crono": "false",
        },
    ]
    seen_events = []

    monkeypatch.setattr(connector, "_discover_filter_space", lambda **kwargs: scopes)

    def fake_fetch_scope_page(source, filters, page, page_size):
        seen_events.append(filters["event"])
        return (
            "<table class='tabla_ranking'><th>MARCA</th><tr><td>6.60</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr></table>"
            if page == 1
            else ""
        )

    monkeypatch.setattr(connector, "_fetch_scope_page", fake_fetch_scope_page)

    connector.run(mode="season", seasons=["2025"], discovery_mode="ranking", max_pages=2)

    assert seen_events.count("evt-a") == 2
    assert seen_events.count("evt-b") == 2


def test_request_with_retries_logs_attempts_and_backoff(monkeypatch):
    class FakeResponse:
        def __init__(self, status_code: int, body: str = "") -> None:
            self.status_code = status_code
            self._body = body

        @property
        def text(self) -> str:
            return self._body

    def fake_get(*args: Any, **kwargs: Any) -> FakeResponse:
        return FakeResponse(403, "blocked")

    debug_logs = []
    warning_logs = []

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)
    monkeypatch.setattr("src.connectors.sources.rfea_ranking.time.sleep", lambda *_: None)
    monkeypatch.setattr(
        ranking_module.logger,
        "debug",
        lambda message, *args: debug_logs.append(str(message).format(*args)),
    )
    monkeypatch.setattr(
        ranking_module.logger,
        "warning",
        lambda message, *args: warning_logs.append(str(message).format(*args)),
    )

    connector = RfeaRankingConnector(
        retry_max_attempts=3, retry_base_seconds=1, retry_max_seconds=360
    )
    response = connector._request_with_retries(
        "https://atletismorfea.es/ranking/2025/test",
        context={"stage": "fetch_page", "page": 1, "season": "2025", "event": "60"},
    )

    assert response is None
    assert any("retrying" in msg for msg in debug_logs)
    assert any("sleep=1.0s" in msg for msg in debug_logs)
    assert any("attempt 2/3" in msg for msg in debug_logs)
    assert any("request failed after retries" in msg for msg in warning_logs)


def test_run_stops_after_three_distinct_403_targets(monkeypatch):
    connector = RfeaRankingConnector(retry_max_attempts=1)

    monkeypatch.setattr(
        connector,
        "_discover_filter_space",
        lambda **kwargs: [
            {
                "scope_type": "ranking",
                "season": "2025",
                "event": "a",
                "cat": "145",
                "master": "0",
                "wind": "false",
                "all": "false",
                "foreign": "1",
                "fed": "0",
                "club": "0",
                "short": "0",
                "circuito": "false",
                "crono": "false",
            },
            {
                "scope_type": "ranking",
                "season": "2025",
                "event": "b",
                "cat": "145",
                "master": "0",
                "wind": "false",
                "all": "false",
                "foreign": "1",
                "fed": "0",
                "club": "0",
                "short": "0",
                "circuito": "false",
                "crono": "false",
            },
            {
                "scope_type": "ranking",
                "season": "2025",
                "event": "c",
                "cat": "145",
                "master": "0",
                "wind": "false",
                "all": "false",
                "foreign": "1",
                "fed": "0",
                "club": "0",
                "short": "0",
                "circuito": "false",
                "crono": "false",
            },
            {
                "scope_type": "ranking",
                "season": "2025",
                "event": "d",
                "cat": "145",
                "master": "0",
                "wind": "false",
                "all": "false",
                "foreign": "1",
                "fed": "0",
                "club": "0",
                "short": "0",
                "circuito": "false",
                "crono": "false",
            },
        ],
    )

    class FakeResponse:
        def __init__(self, status_code: int, body: str = "") -> None:
            self.status_code = status_code
            self._body = body

        @property
        def text(self) -> str:
            return self._body

    monkeypatch.setattr(
        "src.connectors.sources.rfea_ranking.requests.get",
        lambda *args, **kwargs: FakeResponse(403, "blocked"),
    )
    monkeypatch.setattr("src.connectors.sources.rfea_ranking.time.sleep", lambda *_: None)

    rows = connector.run(mode="season", seasons=["2025"], discovery_mode="ranking", max_pages=1)
    assert rows == []
    assert connector.get_run_status()["stopped_on_ban"] is True
    assert connector.get_run_status()["blocked_target_count"] == 3


def test_run_counts_repeated_403_pages_in_same_scope_as_one_blocked_target(monkeypatch):
    connector = RfeaRankingConnector(retry_max_attempts=1)
    scope = _ranking_scope(event="solo")

    monkeypatch.setattr(connector, "_discover_filter_space", lambda **kwargs: [scope])

    class FakeResponse:
        def __init__(self, status_code: int, body: str = "") -> None:
            self.status_code = status_code
            self._body = body

        @property
        def text(self) -> str:
            return self._body

    monkeypatch.setattr(
        "src.connectors.sources.rfea_ranking.requests.get",
        lambda *args, **kwargs: FakeResponse(403, "blocked"),
    )
    monkeypatch.setattr("src.connectors.sources.rfea_ranking.time.sleep", lambda *_: None)

    rows = connector.run(mode="season", seasons=["2025"], discovery_mode="ranking", max_pages=3)

    assert rows == []
    assert connector.get_run_status()["stopped_on_ban"] is False
    assert connector.get_run_status()["blocked_target_count"] == 1


def test_run_resumes_after_checkpoint_scope_page(monkeypatch):
    connector = RfeaRankingConnector()

    scopes = [
        {
            "scope_type": "ranking",
            "season": "2025",
            "event": "a",
            "cat": "145",
            "master": "0",
            "wind": "false",
            "all": "false",
            "foreign": "1",
            "fed": "0",
            "club": "0",
            "short": "0",
            "circuito": "false",
            "crono": "false",
        },
        {
            "scope_type": "ranking",
            "season": "2025",
            "event": "b",
            "cat": "145",
            "master": "0",
            "wind": "false",
            "all": "false",
            "foreign": "1",
            "fed": "0",
            "club": "0",
            "short": "0",
            "circuito": "false",
            "crono": "false",
        },
    ]
    monkeypatch.setattr(connector, "_discover_filter_space", lambda **kwargs: scopes)

    first_scope_key = connector.build_scope_key(scopes[0])
    calls = []

    def fake_fetch_scope_page(source, filters, page, page_size):
        calls.append((filters["event"], page))
        if filters["event"] == "a" and page == 3:
            return ""
        if filters["event"] == "b" and page == 2:
            return ""
        return "<table class='tabla_ranking'><th>MARCA</th><tr><td>6.60</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr></table>"

    monkeypatch.setattr(connector, "_fetch_scope_page", fake_fetch_scope_page)

    rows = connector.run(
        mode="season",
        seasons=["2025"],
        discovery_mode="ranking",
        max_pages=3,
        resume_scope_key=first_scope_key,
        resume_page=1,
    )
    assert rows
    assert ("a", 1) not in calls
    assert ("a", 2) in calls


def test_run_reuses_cached_filters_for_current_season_when_override_enabled(monkeypatch):
    connector = RfeaRankingConnector()
    current_season = str(ranking_module.datetime.now().year)
    cached_scope = _ranking_scope(season=current_season)
    calls = {"discover": 0}

    def fail_if_discovery_runs(*args: Any, **kwargs: Any):
        calls["discover"] += 1
        raise AssertionError("filter discovery should not run when cached filters are reused")

    monkeypatch.setattr(connector, "_discover_filter_combinations", fail_if_discovery_runs)
    monkeypatch.setattr(connector, "_fetch_scope_page", lambda *args, **kwargs: "")

    connector.run(
        mode="season",
        seasons=[current_season],
        discovery_mode="ranking",
        filters_by_season={current_season: [cached_scope]},
        reuse_current_season_filters=True,
    )

    assert calls["discover"] == 0


def test_run_ranking_mode_does_not_duplicate_page_requests_between_scope_validation_and_ingest(
    monkeypatch,
):
    class FakeResponse:
        def __init__(self, payload: Any) -> None:
            self._payload = payload
            self.status_code = 200

        def raise_for_status(self) -> None:
            return None

        def json(self) -> Any:
            if isinstance(self._payload, Exception):
                raise self._payload
            return self._payload

        @property
        def text(self) -> str:
            return str(self._payload)

    ranking_page_hits = {1: 0, 2: 0}

    def fake_get(url: str, *args: Any, **kwargs: Any) -> FakeResponse:
        if "/options/ranking/" in url:
            if not url.endswith("/AL/145/0/2/0"):
                return FakeResponse({"prueba": [], "type": [{"key": "4"}]})
            return FakeResponse({"prueba": [{"id": "60ml"}], "type": [{"key": "4"}]})
        if "/ranking/2025/" in url and "/4000/1/" in url:
            ranking_page_hits[1] += 1
            return FakeResponse(
                """
                <table class='tabla_ranking'>
                  <th>MARCA</th>
                  <tr><td>6.60</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr>
                </table>
                """
            )
        if "/ranking/2025/" in url and "/4000/2/" in url:
            ranking_page_hits[2] += 1
            return FakeResponse("")
        raise AssertionError(f"Unexpected URL {url}")

    monkeypatch.setattr("src.connectors.sources.rfea_ranking.requests.get", fake_get)

    rows = RfeaRankingConnector().run(
        mode="season",
        seasons=["2025"],
        discovery_mode="ranking",
        page_size=4000,
        max_pages_per_scope=5,
    )

    assert rows
    assert ranking_page_hits[1] == 1
    assert ranking_page_hits[2] == 1


def test_run_resumes_scope_from_saved_status_last_page_succeeded(monkeypatch):
    connector = RfeaRankingConnector()
    scope = _ranking_scope(event="a")
    calls = []

    monkeypatch.setattr(connector, "_discover_filter_space", lambda **kwargs: [scope])

    def fake_fetch_scope_page(source, filters, page, page_size):
        calls.append(page)
        if page == 9:
            return ""
        return "<table class='tabla_ranking'><th>MARCA</th><tr><td>6.60</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr></table>"

    monkeypatch.setattr(connector, "_fetch_scope_page", fake_fetch_scope_page)

    connector.run(
        mode="season",
        seasons=["2025"],
        discovery_mode="ranking",
        max_pages=9,
        scope_ingest_status={
            connector.build_scope_key(scope): {
                "status": "in_progress",
                "last_page_succeeded": 7,
            }
        },
    )

    assert calls == [8, 9]


def test_scope_status_marks_invalid_when_first_page_is_empty(monkeypatch):
    connector = RfeaRankingConnector()
    scope = _ranking_scope(event="empty")

    monkeypatch.setattr(connector, "_discover_filter_space", lambda **kwargs: [scope])
    monkeypatch.setattr(connector, "_fetch_scope_page", lambda *args, **kwargs: "")

    connector.run(mode="season", seasons=["2025"], discovery_mode="ranking", max_pages=3)

    scope_key = connector.build_scope_key(scope)
    assert connector.get_scope_ingest_status()[scope_key]["status"] == "invalid"


def test_scope_status_marks_completed_when_later_page_is_empty(monkeypatch):
    connector = RfeaRankingConnector()
    scope = _ranking_scope(event="done")

    monkeypatch.setattr(connector, "_discover_filter_space", lambda **kwargs: [scope])

    def fake_fetch_scope_page(source, filters, page, page_size):
        if page == 1:
            return "<table class='tabla_ranking'><th>MARCA</th><tr><td>6.60</td><td><a href='/ranking/atleta?atleta=A1'>A1</a></td></tr></table>"
        return ""

    monkeypatch.setattr(connector, "_fetch_scope_page", fake_fetch_scope_page)

    connector.run(mode="season", seasons=["2025"], discovery_mode="ranking", max_pages=3)

    scope_key = connector.build_scope_key(scope)
    assert connector.get_scope_ingest_status()[scope_key]["status"] == "completed"
