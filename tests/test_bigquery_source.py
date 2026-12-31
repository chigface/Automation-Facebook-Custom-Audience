from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from audience_sync.bigquery_source import (
    BigQuerySource,
    format_audience_name,
    format_legacy_audience_name,
)


@pytest.mark.parametrize(
    ("table_id", "expected"),
    [
        ("cat_suv", "VEHICLE CATEGORY: SUV O2O"),
        ("event_test_drive", "EVENT NAME: TEST DRIVE O2O"),
        ("channel_web", "CHANNEL: WEB O2O"),
        ("web_event", "WEB EVENT NAME: O2O"),
        # Labels inside longer words are left alone.
        ("location_x", "LOCATION X O2O"),
        ("category_events", "CATEGORY EVENTS O2O"),
        ("multichannel", "MULTICHANNEL O2O"),
    ],
)
def test_format_audience_name(table_id, expected):
    assert format_audience_name(table_id) == expected


def test_legacy_name_matches_earlier_versions():
    assert format_legacy_audience_name("location_x") == "LOVEHICLE CATEGORY:ION X O2O"
    # Names that were already correct have not changed.
    for table_id in ("cat_suv", "event_test_drive", "channel_web", "cat-suv", "vip"):
        assert format_legacy_audience_name(table_id) == format_audience_name(table_id)


def test_get_row_counts_skips_views():
    rows = {"big": 1000, "small": 999, "view": None}
    client = MagicMock()
    client.list_tables.return_value = [SimpleNamespace(table_id=t, reference=t) for t in rows]
    client.get_table.side_effect = lambda ref: SimpleNamespace(num_rows=rows[ref])

    assert BigQuerySource(client, "p", "d").get_row_counts() == {"big": 1000, "small": 999}


def test_iter_users_hashes_and_skips_empty_rows():
    empty = dict.fromkeys(
        ["mailing_address_first_name", "email", "mailing_address_last_name", "phone"]
    )
    client = MagicMock()
    client.query.return_value.result.return_value = [empty, {**empty, "email": "a@b.co"}]

    users = list(BigQuerySource(client, "p", "d").iter_users("t"))

    assert len(users) == 1
    assert users[0][0] == users[0][2] == users[0][3] == ""
    assert len(users[0][1]) == 64
    assert "`p.d.t`" in client.query.call_args.args[0]
