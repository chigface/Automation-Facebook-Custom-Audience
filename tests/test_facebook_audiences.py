"""Exercise the real Facebook SDK, with only the HTTP session replaced."""

import json
from unittest.mock import MagicMock

import pytest
import requests
from facebook_business.api import FacebookAdsApi
from facebook_business.exceptions import FacebookRequestError
from facebook_business.session import FacebookSession

from audience_sync import facebook_audiences
from audience_sync.facebook_audiences import FacebookAudiences, NoUsersError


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


def test_rename_updates_the_same_audience(facebook, http):
    http.request.return_value = reply({"success": True})
    facebook.rename("42", "LOCATION X O2O")
    call = http.request.call_args
    assert call.args[0] == "POST"
    assert call.args[1].rstrip("/").endswith("/42")
    assert call.kwargs["data"]["name"] == "LOCATION X O2O"


def test_add_users_sends_batches_and_totals_results(facebook, http, monkeypatch):
    monkeypatch.setattr(facebook_audiences, "UPLOAD_BATCH_SIZE", 2)
    http.request.side_effect = [
        reply({"audience_id": "42", "num_received": 2, "num_invalid_entries": 1}),
        reply({"audience_id": "42", "num_received": 1, "num_invalid_entries": 0}),
    ]

    result = facebook.add_users("42", (["f", "e", "l", str(i)] for i in range(3)))

    assert (result.sent, result.invalid) == (3, 1)
    calls = http.request.call_args_list
    assert all(call.args[1].endswith("/42/users") for call in calls)
    payloads = [json.loads(call.kwargs["data"]["payload"]) for call in calls]
    assert [len(p["data"]) for p in payloads] == [2, 1]
    assert payloads[0]["schema"] == ["FN", "EMAIL", "LN", "PHONE"]


def users(count):
    return (["f", "e", "l", str(i)] for i in range(count))


def transient_error():
    body = {"error": {"code": 2, "message": "Try later", "is_transient": True}}
    return MagicMock(text=json.dumps(body), status_code=500, headers={})


def sent_sessions(http):
    return [json.loads(c.kwargs["data"]["session"]) for c in http.request.call_args_list]


@pytest.mark.parametrize(
    ("count", "flags"), [(1, [True]), (4, [False, True]), (5, [False] * 2 + [True])]
)
def test_replace_users_sends_one_complete_session(facebook, http, monkeypatch, count, flags):
    monkeypatch.setattr(facebook_audiences, "UPLOAD_BATCH_SIZE", 2)
    http.request.return_value = reply({"num_invalid_entries": 1})

    result = facebook.replace_users("42", users(count))

    assert (result.sent, result.invalid) == (count, 1)
    assert all(c.args[1].endswith("/42/usersreplace") for c in http.request.call_args_list)
    sessions = sent_sessions(http)
    assert [s["batch_seq"] for s in sessions] == list(range(1, len(flags) + 1))
    assert [s["last_batch_flag"] for s in sessions] == flags
    assert len({s["session_id"] for s in sessions}) == 1
    assert 0 < sessions[0]["session_id"] < 2**63


def test_replace_users_refuses_empty_list(facebook, http):
    with pytest.raises(NoUsersError):
        facebook.replace_users("42", [])
    http.request.assert_not_called()


@pytest.mark.parametrize("error", [transient_error(), requests.ConnectionError()])
def test_replace_users_retries_later_batches(facebook, http, monkeypatch, error):
    monkeypatch.setattr(facebook_audiences, "UPLOAD_BATCH_SIZE", 2)
    monkeypatch.setattr(facebook_audiences.time, "sleep", lambda _: None)
    http.request.side_effect = [reply({}), error, reply({})]

    assert facebook.replace_users("42", users(3)).sent == 3
    assert [s["batch_seq"] for s in sent_sessions(http)] == [1, 2, 2]


def test_replace_users_does_not_resend_first_batch(facebook, http):
    http.request.side_effect = [transient_error()]
    with pytest.raises(FacebookRequestError):
        facebook.replace_users("42", users(1))
    assert http.request.call_count == 1
