"""Shared wire limits, identifiers and canonical rendering for governance exports."""

from datetime import datetime, timezone
import json
import re

IDENTIFIER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.:-]{0,127}")
TABLE = re.compile(r"[A-Z0-9_$#]+\.[A-Z0-9_$#]+")
MAX_ROWS = 50_000
MAX_BYTES = 24 * 1024 * 1024


def serialize(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def _timestamp(value: datetime | None) -> str:
    if value is None or value.utcoffset() is None:
        raise ValueError("verified observation with explicit timezone required")
    return value.astimezone(timezone.utc).isoformat()
