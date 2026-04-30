"""Text normalization utilities."""
from __future__ import annotations

import re
import unicodedata
from typing import Optional


_WHITESPACE_RE = re.compile(r"\s+")


def normalize_name(value: Optional[str]) -> str:
    """Lowercase, strip accents (NFKD), collapse whitespace, trim.

    Used by `LookupStep` and the alias-generation pipeline in
    `AthletesFlow` to produce a stable join key across name variants
    that differ only in casing, accents, or whitespace.
    """
    if not value:
        return ""
    decomposed = unicodedata.normalize("NFKD", value)
    stripped = "".join(c for c in decomposed if not unicodedata.combining(c))
    collapsed = _WHITESPACE_RE.sub(" ", stripped)
    return collapsed.strip().lower()
