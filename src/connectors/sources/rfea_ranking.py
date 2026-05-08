from __future__ import annotations

"""RFEA ranking source connector.

Quick guide:
- Preferred discovery: ranking scopes (deterministic), not autocomplete.
- Default page size is 4000 rows (`page_size`).
- `max_pages_per_scope` caps pagination per scope (default 25).
- `include_foreign` is enabled by default.
- `all_modes` expands scope combinations for `wind` and `short` flags.
"""

import hashlib
import json
import re
import time
from datetime import datetime
from typing import Any, Dict, Iterable, List, Optional, Set
from urllib.parse import urljoin

import requests
from lxml import html as lxml_html
from loguru import logger

from .base import SourceConnector

BASE_URL = "https://atletismorfea.es/ranking/atleta"

STYLE_LABELS: dict[str, str] = {
    "PC": "Short track",
    "AL": "Pista",
    "RT": "Ruta",
    "MA": "Marcha",
}

GENDER_LABELS: dict[str, str] = {
    "1": "Masculino",
    "2": "Femenino",
}

DEFAULT_CATEGORY_KEY = "145"
DEFAULT_CATEGORY_LABEL = "Absoluta"

SOURCE_TO_CANONICAL_FIELDS: dict[str, str] = {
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


class RfeaRankingConnector(SourceConnector):
    BASE_URL = BASE_URL
    """Fetches and normalizes RFEA ranking rows for bronze ingestion."""

    def __init__(
        self,
        timeout: int = 20,
        retry_base_seconds: float = 1.0,
        retry_max_seconds: float = 360.0,
        retry_max_attempts: int = 8,
        ban_distinct_target_threshold: int = 3,
    ) -> None:
        super().__init__()
        self.timeout = timeout
        self.retry_base_seconds = retry_base_seconds
        self.retry_max_seconds = retry_max_seconds
        self.retry_max_attempts = retry_max_attempts
        self.ban_distinct_target_threshold = ban_distinct_target_threshold
        self.failures: List[Dict[str, Any]] = []
        self.stopped_on_ban = False
        self.stop_reason = ""
        self.last_success_scope_key = ""
        self.last_success_page = 0
        self._blocked_targets_streak: List[str] = []
        self._filters_by_season: Dict[str, List[Dict[str, str]]] = {}
        self._scope_ingest_status: Dict[str, Dict[str, Any]] = {}
        self._page_success_callback: Optional[Any] = None

    @staticmethod
    def build_scope_key(filters: Dict[str, str]) -> str:
        canonical = "|".join(f"{k}={filters[k]}" for k in sorted(filters))
        return hashlib.sha1(canonical.encode("utf-8")).hexdigest()

    def run(self, source: str = BASE_URL, **kwargs: Any) -> List[Dict[str, Any]]:
        self.failures = []
        self.stopped_on_ban = False
        self.stop_reason = ""
        self.last_success_scope_key = ""
        self.last_success_page = 0
        self._blocked_targets_streak = []
        self._filters_by_season = {
            str(season): [dict(scope) for scope in scopes]
            for season, scopes in dict(kwargs.get("filters_by_season") or {}).items()
        }
        self._scope_ingest_status = {
            str(scope_key): dict(status)
            for scope_key, status in dict(kwargs.get("scope_ingest_status") or {}).items()
        }
        self._page_success_callback = kwargs.get("page_success_callback")
        mode = kwargs.get("mode", "full")
        seasons = kwargs.get("seasons") or ["2025"]
        discovery_mode = kwargs.get("discovery_mode", "ranking")
        search_terms = kwargs.get("search_terms") or ["garcia", "martin", "lopez"]
        max_athletes = int(kwargs.get("max_athletes", 5000))
        start_page = int(kwargs.get("start_page", 1))
        max_pages = int(kwargs.get("max_pages", 100))
        page_size = int(kwargs.get("page_size", 4000))
        max_pages_per_scope = int(kwargs.get("max_pages_per_scope", 25))
        include_foreign = bool(kwargs.get("include_foreign", True))
        all_modes = bool(kwargs.get("all_modes", False))
        resume_scope_key = str(kwargs.get("resume_scope_key") or "").strip()
        resume_page = int(kwargs.get("resume_page", 0) or 0)
        reuse_filters = bool(
            kwargs.get("reuse_current_season_filters", kwargs.get("reuse_filters", False))
        )
        logger.info(
            "[rfea_ranking] connector start mode={} seasons={} discovery={} page_size={} max_pages_per_scope={} include_foreign={} all_modes={} resume_scope={} resume_page={}",
            mode,
            seasons,
            discovery_mode,
            page_size,
            max_pages_per_scope,
            include_foreign,
            all_modes,
            bool(resume_scope_key),
            resume_page,
        )

        filter_space = self._discover_filter_space(
            source=source,
            mode=mode,
            seasons=seasons,
            discovery_mode=discovery_mode,
            search_terms=search_terms,
            max_athletes=max_athletes,
            page_size=page_size,
            max_pages_per_scope=max_pages_per_scope,
            include_foreign=include_foreign,
            all_modes=all_modes,
            reuse_filters=reuse_filters,
        )
        scope_requests = self._build_scope_requests(filter_space, mode=mode)

        rows: List[Dict[str, Any]] = []
        resume_active = bool(resume_scope_key)
        for scope in scope_requests:
            if self.stopped_on_ban:
                break
            scope_key = self.build_scope_key(scope)
            scope_status = self._scope_ingest_status.setdefault(
                scope_key, self._new_scope_status(scope=scope, scope_key=scope_key)
            )
            logger.debug("[rfea_ranking] scope start key={} filters={}", scope_key, scope)
            if not resume_active and str(scope_status.get("status") or "") in {
                "completed",
                "invalid",
            }:
                continue
            scope_start_page = start_page
            if resume_active:
                if scope_key != resume_scope_key:
                    continue
                scope_start_page = max(start_page, resume_page + 1)
                resume_active = False
                logger.info(
                    "[rfea_ranking] resume hit scope={} start_page={}", scope_key, scope_start_page
                )
            else:
                scope_start_page = self._resume_page_for_scope(
                    scope_status=scope_status, start_page=start_page
                )

            scope_status.update(
                {
                    "status": "in_progress",
                    "filters": dict(scope),
                    "scope_key": scope_key,
                }
            )

            scope_page_limit = max(1, min(max_pages, max_pages_per_scope))
            for page in range(scope_start_page, scope_start_page + scope_page_limit):
                if self.stopped_on_ban:
                    break
                scope_status["last_page_attempted"] = page
                try:
                    logger.debug("[rfea_ranking] fetch scope={} page={}", scope_key, page)
                    fetch_filters = dict(scope)
                    fetch_filters["scope_key"] = scope_key
                    payload = self._fetch_scope_page(
                        source=source,
                        filters=fetch_filters,
                        page=page,
                        page_size=page_size,
                    )
                except requests.RequestException:
                    scope_status["status"] = "failed"
                    logger.warning(
                        "[rfea_ranking] request exception scope={} page={} stopping scope",
                        scope_key,
                        page,
                    )
                    break
                if payload is None:
                    scope_status["status"] = "blocked" if self.stopped_on_ban else "failed"
                    logger.debug(
                        "[rfea_ranking] empty payload scope={} page={} stopping scope",
                        scope_key,
                        page,
                    )
                    break
                extracted = self._extract_rows_from_response(payload)
                if not extracted:
                    scope_status["status"] = "invalid" if page == scope_start_page else "completed"
                    logger.debug(
                        "[rfea_ranking] no rows scope={} page={} stopping scope", scope_key, page
                    )
                    break
                page_athlete_ids = {str(row.get("athlete_id", "")).strip() for row in extracted}
                page_athlete_ids.discard("")
                if page > scope_start_page and not page_athlete_ids:
                    scope_status["status"] = "completed"
                    logger.debug(
                        "[rfea_ranking] no athlete ids scope={} page={} stopping scope",
                        scope_key,
                        page,
                    )
                    break
                self.last_success_scope_key = scope_key
                self.last_success_page = page
                scope_status.update(
                    {
                        "status": "valid",
                        "last_page_succeeded": page,
                    }
                )
                normalized_rows = []
                for row in extracted:
                    normalized_rows.append(
                        self._normalize_row_payload(
                            row=row,
                            source_url=source,
                            page_number=page,
                            filters=scope,
                            scope_key=scope_key,
                        )
                    )
                rows.extend(normalized_rows)
                if callable(self._page_success_callback):
                    self._page_success_callback(
                        rows=list(normalized_rows),
                        filters_by_season=self.get_filters_by_season(),
                        scope_ingest_status=self.get_scope_ingest_status(),
                        run_status=self.get_run_status(),
                    )
            logger.debug(
                "[rfea_ranking] scope end key={} last_page={} total_rows={}",
                scope_key,
                self.last_success_page,
                len(rows),
            )
        logger.info(
            "[rfea_ranking] connector finished rows={} failures={} stopped_on_ban={} blocked_targets={}",
            len(rows),
            len(self.failures),
            self.stopped_on_ban,
            len(self._blocked_targets_streak),
        )
        return rows

    def get_failures(self) -> List[Dict[str, Any]]:
        return list(self.failures)

    def get_filters_by_season(self) -> Dict[str, List[Dict[str, str]]]:
        return {
            season: [dict(scope) for scope in scopes]
            for season, scopes in self._filters_by_season.items()
        }

    def get_scope_ingest_status(self) -> Dict[str, Dict[str, Any]]:
        return {scope_key: dict(status) for scope_key, status in self._scope_ingest_status.items()}

    def get_run_status(self) -> Dict[str, Any]:
        return {
            "stopped_on_ban": self.stopped_on_ban,
            "stop_reason": self.stop_reason,
            "blocked_target_count": len(self._blocked_targets_streak),
            "last_success_scope_key": self.last_success_scope_key,
            "last_success_page": self.last_success_page,
        }

    def _discover_filter_space(
        self,
        source: str,
        mode: str,
        seasons: List[str],
        discovery_mode: str,
        search_terms: List[str],
        max_athletes: int,
        page_size: int,
        max_pages_per_scope: int,
        include_foreign: bool,
        all_modes: bool,
        reuse_filters: bool,
    ) -> List[Dict[str, str]]:
        base = self._base_host(source)
        if discovery_mode == "autocomplete":
            athletes = self._discover_athletes_autocomplete(base, search_terms, max_athletes)
            if not athletes:
                return []

            scope_space: List[Dict[str, str]] = []
            season_values = seasons if (mode in {"season", "delta"} and seasons) else [seasons[0]]
            for athlete in athletes:
                for season in season_values:
                    scope_space.append(
                        {
                            "athlete_id": athlete["athlete_id"],
                            "athlete_name": athlete["athlete_name"],
                            "season": season,
                        }
                    )
            return scope_space

        scope_space: List[Dict[str, str]] = []
        season_values = seasons if (mode in {"season", "delta"} and seasons) else [seasons[0]]
        for season in season_values:
            ranking_scopes = self._resolve_filters_by_season(
                base=base,
                season=season,
                include_foreign=include_foreign,
                all_modes=all_modes,
                reuse_filters=reuse_filters,
            )
            scope_space.extend(ranking_scopes)
        return scope_space

    def _resolve_filters_by_season(
        self,
        base: str,
        season: str,
        include_foreign: bool,
        all_modes: bool,
        reuse_filters: bool,
    ) -> List[Dict[str, str]]:
        cached = [dict(scope) for scope in self._filters_by_season.get(season, [])]
        current_season = str(datetime.now().year)
        use_cached = bool(cached) and (season != current_season or reuse_filters)
        if use_cached:
            return cached

        combos = self._discover_filter_combinations(
            base, season, include_foreign=include_foreign, all_modes=all_modes
        )
        scopes = []
        for combo in combos:
            scope = dict(combo)
            scope["season"] = season
            scope["scope_type"] = "ranking"
            scopes.append(scope)
        self._filters_by_season[season] = [dict(scope) for scope in scopes]
        return scopes

    @staticmethod
    def _resume_page_for_scope(scope_status: Dict[str, Any], start_page: int) -> int:
        status = str(scope_status.get("status") or "")
        if status not in {"valid", "in_progress", "blocked", "failed"}:
            return start_page
        last_page_succeeded = int(scope_status.get("last_page_succeeded") or 0)
        if last_page_succeeded <= 0:
            return start_page
        return max(start_page, last_page_succeeded + 1)

    @staticmethod
    def _new_scope_status(scope: Dict[str, str], scope_key: str) -> Dict[str, Any]:
        return {
            "scope_key": scope_key,
            "status": "not_checked",
            "season": str(scope.get("season") or ""),
            "filters": dict(scope),
            "last_page_attempted": 0,
            "last_page_succeeded": 0,
        }

    def _build_scope_requests(
        self, filter_space: Iterable[Dict[str, str]], mode: str
    ) -> List[Dict[str, str]]:
        return [dict(scope) for scope in filter_space]

    def _fetch_scope_page(
        self,
        source: str,
        filters: Dict[str, str],
        page: int,
        page_size: int,
    ) -> Optional[Any]:
        base = self._base_host(source)
        if filters.get("scope_type") == "ranking":
            endpoint = self._build_ranking_scope_endpoint(
                base=base, filters=filters, page=page, count=page_size
            )
        else:
            athlete_id = filters.get("athlete_id", "")
            season = filters.get("season", "")
            display = f"{athlete_id} - Marcas {season}".strip()
            endpoint = f"{base}/ajax/ranking-athlete/{athlete_id}/{season}//{display}"
        headers = {
            "User-Agent": "Mozilla/5.0",
            "X-Requested-With": "XMLHttpRequest",
            "Accept": "application/json, text/javascript, */*; q=0.01",
        }
        response = self._request_with_retries(
            endpoint,
            headers=headers,
            context={"stage": "fetch_page", "page": page, **filters},
        )
        if response is None:
            return None

        try:
            return response.json()
        except Exception:
            return response.text

    def _extract_rows_from_response(self, payload: Any) -> List[Dict[str, Any]]:
        if isinstance(payload, dict):
            for candidate in ("rows", "data", "results", "items"):
                if isinstance(payload.get(candidate), list):
                    return payload[candidate]
            return []
        if isinstance(payload, list):
            html_chunks = [cmd.get("data", "") for cmd in payload if isinstance(cmd, dict)]
            html_doc = "\n".join(chunk for chunk in html_chunks if isinstance(chunk, str))
            if not html_doc:
                return []
            return self._extract_rows_from_html(html_doc)
        if isinstance(payload, str):
            return self._extract_rows_from_html(payload)
        return []

    def _extract_rows_from_html(self, html_doc: str) -> List[Dict[str, Any]]:
        if not (html_doc or "").strip():
            return []
        root = lxml_html.fromstring(html_doc)
        rows: List[Dict[str, Any]] = []

        blocks = root.xpath("//div[contains(@class,'c_e_accordion_container')]")
        if not blocks:
            blocks = [root]
        for block in blocks:
            event_title = block.xpath("./preceding-sibling::a[1]/text()")
            event_name = event_title[0].strip() if event_title else ""

            table = block.xpath(
                "self::table[contains(@class,'tabla_ranking')] | .//table[contains(@class,'tabla_ranking')]"
            )
            if not table:
                continue
            table_el = table[0]

            header_nodes = table_el.xpath(".//th")
            headers = [
                self._normalize_header(h.text_content() or h.get("title") or "")
                for h in header_nodes
            ]
            if not headers:
                headers = list(SOURCE_TO_CANONICAL_FIELDS.keys())

            for tr in table_el.xpath(".//tr"):
                cells = tr.xpath("./td")
                if not cells:
                    continue
                row: Dict[str, Any] = {}
                for i, cell in enumerate(cells):
                    header_key = headers[i] if i < len(headers) else ""
                    if not header_key:
                        header_key = self._normalize_header(cell.get("title") or "")
                    if not header_key:
                        continue
                    row[header_key] = cell.text_content().strip()
                row["event_name"] = event_name
                anchors = tr.xpath(".//a[contains(@href, '/ranking/atleta?atleta=')]/@href")
                if anchors:
                    athlete_id = self._extract_athlete_id_from_href(anchors[0])
                    if athlete_id:
                        row["athlete_id"] = athlete_id
                rows.append(row)

        return rows

    @staticmethod
    def _base_host(source: str) -> str:
        return "https://atletismorfea.es"

    def _discover_athletes_autocomplete(
        self, base: str, search_terms: List[str], max_athletes: int
    ) -> List[Dict[str, str]]:
        discovered: List[Dict[str, str]] = []
        seen_ids = set()
        headers = {"User-Agent": "Mozilla/5.0", "Accept": "application/json,text/plain,*/*"}

        for term in search_terms:
            endpoint = f"{base}/ranking/athlete/autocomplete/byname"
            response = requests.get(
                endpoint, params={"q": term}, headers=headers, timeout=self.timeout
            )
            response.raise_for_status()
            for entry in response.json():
                value = entry.get("value", "")
                match = re.search(r"\(([^)]+)\)$", value)
                if not match:
                    continue
                athlete_id = match.group(1).strip()
                athlete_name = value[: value.rfind("(")].strip()
                if not athlete_id or athlete_id in seen_ids:
                    continue
                seen_ids.add(athlete_id)
                discovered.append({"athlete_id": athlete_id, "athlete_name": athlete_name})
                if len(discovered) >= max_athletes:
                    return discovered
        return discovered

    def _discover_ranking_scopes(
        self,
        base: str,
        season: str,
        page_size: int,
        max_pages: int,
        include_foreign: bool,
        all_modes: bool,
    ) -> List[Dict[str, str]]:
        combos = self._discover_filter_combinations(
            base, season, include_foreign=include_foreign, all_modes=all_modes
        )
        scopes: List[Dict[str, str]] = []

        for combo in combos:
            combo_with_season = {**combo, "season": season}
            discovered_ids: Set[str] = set()
            for page in range(1, max_pages + 1):
                endpoint = self._build_ranking_scope_endpoint(
                    base=base,
                    filters=combo_with_season,
                    page=page,
                    count=page_size,
                )
                response = self._request_with_retries(
                    endpoint,
                    headers={"User-Agent": "Mozilla/5.0"},
                    context={
                        "stage": "discover_scope",
                        "season": season,
                        "page": page,
                        **combo_with_season,
                    },
                )
                if response is None:
                    break
                payload: Any
                try:
                    payload = response.json()
                except Exception:
                    payload = response.text
                rows = self._extract_rows_from_response(payload)
                if not rows:
                    break

                page_ids = {str(row.get("athlete_id", "")).strip() for row in rows}
                page_ids.discard("")
                if not page_ids:
                    break
                growth = page_ids - discovered_ids
                if not growth:
                    break
                discovered_ids.update(page_ids)

            if discovered_ids:
                scope = dict(combo_with_season)
                scope["scope_type"] = "ranking"
                scopes.append(scope)

        return scopes

    def _discover_filter_combinations(
        self,
        base: str,
        season: str,
        include_foreign: bool,
        all_modes: bool,
        style_values: Optional[List[str]] = None,
        gender_values: Optional[List[str]] = None,
        category_key: str = DEFAULT_CATEGORY_KEY,
        master: str = "0",
    ) -> List[Dict[str, str]]:
        styles = style_values or list(STYLE_LABELS)
        genders = gender_values or list(GENDER_LABELS)

        if all_modes:
            wind_values = ["true", "false"]
        else:
            wind_values = ["false"]

        combos: List[Dict[str, str]] = []
        foreign = "1" if include_foreign else "0"
        for style in styles:
            for gender in genders:
                endpoint = (
                    f"{base}/options/ranking/{season}/{style}/{category_key}/{master}/{gender}/0"
                )
                response = self._request_with_retries(
                    endpoint,
                    headers={"User-Agent": "Mozilla/5.0"},
                    context={
                        "stage": "discover_options",
                        "season": season,
                        "style": style,
                        "category_key": category_key,
                        "master": master,
                        "gender": gender,
                    },
                    record_failure=False,
                )
                if response is None:
                    raise RuntimeError(
                        f"Failed ranking options discovery after retries: {endpoint}"
                    )
                try:
                    response.raise_for_status()
                except requests.HTTPError as exc:
                    status_code = getattr(response, "status_code", "unknown")
                    body_preview = (getattr(response, "text", "") or "")[:300]
                    raise RuntimeError(
                        f"Failed ranking options discovery: {endpoint} returned {status_code}. Body: {body_preview}"
                    ) from exc
                payload = response.json()
                events = payload.get("event") or payload.get("prueba") or []
                types = payload.get("type") or []
                type_options = []
                for item in types:
                    type_key = str(item.get("key") or "").strip()
                    if not type_key:
                        continue
                    type_options.append((type_key, str(item.get("value") or type_key).strip()))
                if not type_options:
                    type_options = [("0", "0")]

                for event in events:
                    raw_value = str(event.get("key") or event.get("id") or "").strip()
                    if "::" in raw_value:
                        event_id, discovered_variant = raw_value.split("::", 1)
                    else:
                        event_id, discovered_variant = raw_value, "0"
                    event_key = event_id.strip()
                    if not event_key:
                        continue
                    event_label = str(event.get("value") or event.get("label") or event_key).strip()
                    for type_key, type_label in type_options:
                        for wind in wind_values:
                            combos.append(
                                {
                                    "style": style,
                                    "style_label": STYLE_LABELS.get(style, style),
                                    "category_key": category_key,
                                    "category_label": (
                                        str(payload.get("category_label") or "").strip()
                                        or (
                                            DEFAULT_CATEGORY_LABEL
                                            if category_key == DEFAULT_CATEGORY_KEY
                                            else category_key
                                        )
                                    ),
                                    "master": master,
                                    "gender": gender,
                                    "gender_label": GENDER_LABELS.get(gender, gender),
                                    "type": type_key,
                                    "type_label": type_label,
                                    "wind": wind,
                                    "all": "false",
                                    "foreign": foreign,
                                    "event": event_key,
                                    "event_label": event_label,
                                    "event_variant": discovered_variant,
                                    "fed": "0",
                                    "club": "0",
                                    "circuito": "false",
                                    "crono": "false",
                                }
                            )
        return combos

    def _request_with_retries(
        self,
        endpoint: str,
        headers: Optional[Dict[str, str]] = None,
        context: Optional[Dict[str, Any]] = None,
        record_failure: bool = True,
    ) -> Optional[requests.Response]:
        effective_headers = headers or {"User-Agent": "Mozilla/5.0"}
        delay_seconds = self.retry_base_seconds
        attempts = max(1, int(self.retry_max_attempts))
        retriable_statuses = {403, 429, 500, 502, 503, 504}
        last_error = ""
        last_status: Optional[int] = None

        for attempt in range(1, attempts + 1):
            try:
                response = requests.get(endpoint, timeout=self.timeout, headers=effective_headers)
            except requests.RequestException as exc:
                last_error = str(exc)
                response = None
                logger.debug(
                    "[rfea_ranking] request error attempt {}/{} endpoint={} error={}",
                    attempt,
                    attempts,
                    endpoint,
                    last_error,
                )
            else:
                last_status = response.status_code
                if 200 <= response.status_code < 300:
                    self._blocked_targets_streak = []
                    return response
                if response.status_code not in retriable_statuses:
                    if record_failure:
                        self._record_failure(
                            endpoint=endpoint,
                            status_code=response.status_code,
                            error=(response.text or "")[:300],
                            attempts=attempt,
                            context=context,
                        )
                    return None
                last_error = (response.text or "")[:300]
                logger.debug(
                    "[rfea_ranking] retriable status attempt {}/{} endpoint={} status={} context={}",
                    attempt,
                    attempts,
                    endpoint,
                    response.status_code,
                    context,
                )

            if attempt < attempts:
                sleep_for = min(delay_seconds, self.retry_max_seconds)
                logger.debug(
                    "[rfea_ranking] retrying attempt {}/{} endpoint={} sleep={}s",
                    attempt + 1,
                    attempts,
                    endpoint,
                    float(sleep_for),
                )
                time.sleep(sleep_for)
                delay_seconds = min(delay_seconds * 2, self.retry_max_seconds)

        if record_failure:
            self._record_failure(
                endpoint=endpoint,
                status_code=last_status,
                error=last_error,
                attempts=attempts,
                context=context,
            )
        logger.warning(
            "[rfea_ranking] request failed after retries endpoint={} attempts={} status={} context={}",
            endpoint,
            attempts,
            last_status,
            context,
        )
        if last_status == 403:
            self._track_forbidden_target(context=context, endpoint=endpoint)
        return None

    def _track_forbidden_target(self, context: Optional[Dict[str, Any]], endpoint: str) -> None:
        target = self._target_from_context(context, endpoint)
        if not target:
            return
        if target in self._blocked_targets_streak:
            return
        self._blocked_targets_streak.append(target)
        logger.warning(
            "[rfea_ranking] blocked target {} ({}/{})",
            target,
            len(self._blocked_targets_streak),
            self.ban_distinct_target_threshold,
        )
        if len(self._blocked_targets_streak) < self.ban_distinct_target_threshold:
            return
        self.stopped_on_ban = True
        self.stop_reason = f"Stopped after {len(self._blocked_targets_streak)} consecutive 403 responses on distinct targets"
        logger.error("[rfea_ranking] {}", self.stop_reason)

    def _target_from_context(self, context: Optional[Dict[str, Any]], endpoint: str) -> str:
        if not context:
            return endpoint
        stage = str(context.get("stage") or "")
        if stage == "fetch_page":
            scope_key = str(context.get("scope_key") or "").strip()
            if scope_key:
                return f"scope:{scope_key}"
            scope_fields = [
                "season",
                "style",
                "event",
                "category_key",
                "cat",
                "master",
                "gender",
                "wind",
                "all",
                "foreign",
                "fed",
                "club",
                "event_variant",
                "short",
                "circuito",
                "crono",
                "athlete_id",
            ]
            parts = [
                f"{k}={context.get(k, '')}" for k in scope_fields if str(context.get(k, "")).strip()
            ]
            if parts:
                return "|".join(parts)
        return endpoint

    def _record_failure(
        self,
        endpoint: str,
        status_code: Optional[int],
        error: str,
        attempts: int,
        context: Optional[Dict[str, Any]],
    ) -> None:
        entry: Dict[str, Any] = {
            "failed_at": datetime.now().isoformat(),
            "endpoint": endpoint,
            "status_code": status_code,
            "error": error,
            "attempts": attempts,
        }
        if context:
            entry.update(context)
        self.failures.append(entry)

    @staticmethod
    def _build_ranking_scope_endpoint(
        base: str, filters: Dict[str, str], page: int, count: int
    ) -> str:
        season = filters.get("season", "")
        cat = filters.get("category_key", filters.get("cat", "absoluto"))
        master = filters.get("master", "false")
        wind = filters.get("wind", "false")
        all_val = filters.get("all", "false")
        foreign = filters.get("foreign", "false")
        event = filters.get("event", "")
        fed = filters.get("fed", "0")
        club = filters.get("club", "0")
        # style is the top mode; event_variant is the later URL slot observed as 0|1.
        short = filters.get("event_variant", filters.get("short", "false"))
        circuito = filters.get("circuito", "false")
        crono = filters.get("crono", "false")
        return (
            f"{base}/ranking/{season}/{cat}/{master}/{wind}/{all_val}/{foreign}/"
            f"{event}/{fed}/{club}/{count}/{page}/{short}/{circuito}/{crono}"
        )

    @staticmethod
    def _extract_athlete_id_from_href(href: str) -> str:
        full = urljoin("https://atletismorfea.es", href)
        match = re.search(r"[?&]atleta=([^&]+)", full)
        if not match:
            return ""
        return match.group(1).strip()

    @staticmethod
    def _normalize_header(value: str) -> str:
        clean = (value or "").strip().upper().replace("PA�S", "PAÍS")
        if clean.startswith("PA") and clean.endswith("S") and clean not in {"PAÍS", "PAIS"}:
            clean = "PAÍS"
        if clean in SOURCE_TO_CANONICAL_FIELDS:
            return clean
        return clean

    def _normalize_row_payload(
        self,
        row: Dict[str, Any],
        source_url: str,
        page_number: int,
        filters: Dict[str, str],
        scope_key: str,
    ) -> Dict[str, Any]:
        normalized = dict(row)
        normalized.setdefault(
            "event_name", row.get("PRUEBA") or row.get("event_name") or filters.get("event_label")
        )
        normalized["source_url"] = source_url
        normalized["page_number"] = page_number
        normalized["filters"] = json.dumps(filters, ensure_ascii=False, sort_keys=True)
        normalized["fetched_at"] = datetime.now().isoformat()
        normalized["scope_key"] = scope_key
        hash_payload = dict(normalized)
        hash_payload.pop("fetched_at", None)
        hash_payload.pop("row_hash", None)
        hash_base = json.dumps(hash_payload, ensure_ascii=False, sort_keys=True)
        normalized["row_hash"] = hashlib.sha1(hash_base.encode("utf-8")).hexdigest()
        return normalized
