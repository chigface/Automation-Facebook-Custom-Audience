"""Read audience segments from BigQuery. Each table is one segment."""

from __future__ import annotations

import re
from collections.abc import Iterator

from google.cloud import bigquery

from audience_sync.hashing import hash_email, hash_name, hash_phone

UserRow = list[str]

_LABELS = {"cat": "vehicle category:", "event": "event name:", "channel": "channel:"}
_LABEL_WORD = re.compile(rf"\b({'|'.join(_LABELS)})\b")


def format_audience_name(table_id: str) -> str:
    """Convert a table ID to its audience name, e.g. ``cat_suv`` to
    ``VEHICLE CATEGORY: SUV O2O`` (O2O = offline to online).

    Audiences are looked up by this name. Changing the output creates new
    audiences and leaves the existing ones without updates.
    """
    name = _LABEL_WORD.sub(lambda match: _LABELS[match[0]], table_id.replace("_", " "))
    return f"{name.upper()} O2O"


def format_legacy_audience_name(table_id: str) -> str:
    """Return the name used by earlier versions, which also replaced labels
    inside longer words. Used to find and rename those audiences.
    """
    name = (
        table_id.replace("_", " ")
        .replace("cat", "vehicle category:")
        .replace("event", "event name:")
        .replace("channel", "channel:")
    )
    return f"{name.upper()} O2O"


class BigQuerySource:
    def __init__(self, client: bigquery.Client, project_id: str, dataset_id: str) -> None:
        self._client = client
        self._dataset = f"{project_id}.{dataset_id}"

    def get_row_counts(self) -> dict[str, int]:
        """Map each table ID to its row count. Views are left out."""
        counts = {}
        for item in self._client.list_tables(self._dataset):
            # num_rows is None for views, which cannot be sized without a query.
            num_rows = self._client.get_table(item.reference).num_rows
            if num_rows is not None:
                counts[item.table_id] = num_rows
        return counts

    def iter_users(self, table_id: str) -> Iterator[UserRow]:
        """Yield hashed rows in the order of ``facebook_audiences.USER_SCHEMA``.

        Rows without any usable value are skipped.
        """
        query = f"""
            SELECT
                mailing_address_first_name,
                email,
                mailing_address_last_name,
                phone
            FROM `{self._dataset}.{table_id}`
        """
        for row in self._client.query(query).result():
            user = [
                hash_name(row["mailing_address_first_name"]),
                hash_email(row["email"]),
                hash_name(row["mailing_address_last_name"]),
                hash_phone(row["phone"]),
            ]
            if any(user):
                yield user
