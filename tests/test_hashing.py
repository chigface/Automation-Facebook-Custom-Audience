import hashlib

import pytest

from audience_sync.hashing import hash_email, hash_name, hash_phone


def sha(value):
    return hashlib.sha256(value.encode()).hexdigest()


@pytest.mark.parametrize(
    ("func", "raw", "normalized"),
    [
        (hash_email, "  Jane@Example.COM ", "jane@example.com"),
        (hash_name, "O'Brien-Smith", "obriensmith"),
        (hash_name, "José", "josé"),
        (hash_phone, "+1 (555) 010-9999", "15550109999"),
        (hash_phone, 15550109999, "15550109999"),
    ],
)
def test_normalizes_before_hashing(func, raw, normalized):
    assert func(raw) == sha(normalized)


@pytest.mark.parametrize("func", [hash_email, hash_name, hash_phone])
def test_does_not_hash_twice(func):
    digest = sha("already hashed")
    assert func(digest) == digest
    assert func(digest.upper()) == digest


@pytest.mark.parametrize("value", [None, "", "  "])
def test_missing_values_stay_empty(value):
    assert hash_email(value) == ""
