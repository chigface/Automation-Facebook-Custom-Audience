"""Exercise the real Facebook SDK, with only the HTTP session replaced."""

import json
from unittest.mock import MagicMock

import pytest
from facebook_business.api import FacebookAdsApi
from facebook_business.session import FacebookSession

from audience_sync import facebook_audiences
from audience_sync.facebook_audiences import FacebookAudiences


@pytest.fixture
def http():
    return MagicMock()


@pytest.fixture
def facebook(http):
    session = FacebookSession("app", "secret", "token")
    session.requests = http
    return FacebookAudiences(FacebookAdsApi(session), "act_1")


def reply(body):
    return MagicMock(text=json.dumps(body), status_code=200, headers={})


def test_get_existing_prefers_newest_duplicate(facebook, http):
    http.request.return_value = reply(
        {
            "data": [
                {"id": "new", "name": "A", "time_created": 200},
                {"id": "old", "name": "A", "time_created": 100},
                {"id": "b", "name": "B", "time_created": 50},
            ]
        }
    )
    assert facebook.get_existing() == {"A": "new", "B": "b"}


def test_create_returns_id(facebook, http):
    http.request.return_value = reply({"id": "42"})
    assert facebook.create("A") == "42"
    method, url = http.request.call_args.args[:2]
    assert method == "POST"
    assert url.endswith("/act_1/customaudiences")


def test_add_users_sends_batches_and_totals_results(facebook, http, monkeypatch):
    monkeypatch.setattr(facebook_audiences, "UPLOAD_BATCH_SIZE", 2)
    http.request.side_effect = [
        reply({"audience_id": "42", "num_received": 2, "num_invalid_entries": 1}),
        reply({"audience_id": "42", "num_received": 1, "num_invalid_entries": 0}),
    ]

    result = facebook.add_users("42", (["f", "e", "l", str(i)] for i in range(3)))

    assert (result.received, result.invalid) == (3, 1)
    calls = http.request.call_args_list
    assert all(call.args[1].endswith("/42/users") for call in calls)
    payloads = [json.loads(call.kwargs["data"]["payload"]) for call in calls]
    assert [len(p["data"]) for p in payloads] == [2, 1]
    assert payloads[0]["schema"] == ["FN", "EMAIL", "LN", "PHONE"]
