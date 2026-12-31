"""Normalise and hash customer data before it leaves Google Cloud.

Facebook matches on SHA-256 digests of normalised values. Values that are
already SHA-256 digests are passed through, so hashed and plain-text source
tables both work.
"""

from __future__ import annotations

import hashlib
import re
from collections.abc import Callable

_SHA256_HEX = re.compile(r"[0-9a-fA-F]{64}")


def _normalize_email(value: str) -> str:
    return value.strip().lower()


def _normalize_name(value: str) -> str:
    return "".join(char for char in value.lower() if char.isalpha())


def _normalize_phone(value: str) -> str:
    """Keep digits only. The number must already include its country code."""
    return re.sub(r"[^0-9]", "", value).lstrip("0")


def _hash(value: object, normalize: Callable[[str], str]) -> str:
    """Return a SHA-256 digest, or an empty string when there is no value."""
    if value is None:
        return ""
    text = str(value).strip()
    if _SHA256_HEX.fullmatch(text):
        return text.lower()
    normalized = normalize(text)
    return hashlib.sha256(normalized.encode("utf-8")).hexdigest() if normalized else ""


def hash_email(value: object) -> str:
    return _hash(value, _normalize_email)


def hash_name(value: object) -> str:
    return _hash(value, _normalize_name)


def hash_phone(value: object) -> str:
    return _hash(value, _normalize_phone)
