from unittest.mock import MagicMock

import requests
from facebook_business.exceptions import FacebookRequestError

import main
from audience_sync.facebook_audiences import UploadResult
from audience_sync.sync import SyncReport, sync_audiences


def make_source(row_counts):
    source = MagicMock()
    source.get_row_counts.return_value = row_counts
    source.iter_users.side_effect = lambda table_id: iter([["f", "e", "l", "p"]])
    return source


def make_facebook():
    facebook = MagicMock()
    facebook.get_existing.return_value = {"CHANNEL: WEB O2O": "1"}
    facebook.create.return_value = "2"
    facebook.add_users.return_value = UploadResult(sent=1)
    facebook.replace_users.return_value = UploadResult(sent=1)
    return facebook


def test_replaces_existing_and_fills_new_audiences():
    source, facebook = make_source({"channel_web": 1000, "cat_suv": 1000}), make_facebook()

    report = sync_audiences(source, facebook, 1000)

    assert report.synced == ["channel_web", "cat_suv"]
    facebook.create.assert_called_once_with("VEHICLE CATEGORY: SUV O2O")
    assert [c.args[0] for c in facebook.replace_users.call_args_list] == ["1"]
    assert [c.args[0] for c in facebook.add_users.call_args_list] == ["2"]


def test_small_tables_update_existing_audiences_but_create_none():
    source, facebook = make_source({"channel_web": 5, "cat_suv": 999}), make_facebook()

    assert sync_audiences(source, facebook, 1000).synced == ["channel_web"]
    facebook.replace_users.assert_called_once()
    facebook.create.assert_not_called()


def test_misnamed_audience_is_renamed_and_reused():
    source, facebook = make_source({"location_x": 1000}), make_facebook()
    facebook.get_existing.return_value = {"LOVEHICLE CATEGORY:ION X O2O": "7"}

    assert sync_audiences(source, facebook, 1000).synced == ["location_x"]
    facebook.rename.assert_called_once_with("7", "LOCATION X O2O")
    assert facebook.replace_users.call_args.args[0] == "7"
    facebook.create.assert_not_called()


def test_correctly_named_audience_is_preferred_over_misnamed_one():
    source, facebook = make_source({"location_x": 1000}), make_facebook()
    facebook.get_existing.return_value = {
        "LOVEHICLE CATEGORY:ION X O2O": "7",
        "LOCATION X O2O": "8",
    }

    sync_audiences(source, facebook, 1000)

    facebook.rename.assert_not_called()
    assert facebook.replace_users.call_args.args[0] == "8"


def test_tables_sharing_an_audience_are_not_synced():
    source, facebook = make_source({"web": 1000, "Web": 1000}), make_facebook()
    facebook.get_existing.return_value = {"WEB O2O": "1"}

    assert set(sync_audiences(source, facebook, 1000).failed) == {"web", "Web"}
    facebook.replace_users.assert_not_called()


def test_failure_is_isolated_and_payload_is_not_logged(caplog):
    source, facebook = make_source({"channel_web": 1000, "cat_suv": 1000}), make_facebook()
    error = FacebookRequestError(
        message="failed",
        request_context={"method": "POST", "path": "/", "params": {"payload": "PRIVATE"}},
        http_status=400,
        http_headers={},
        body='{"error": {"code": 100, "message": "Invalid parameter"}}',
    )
    facebook.replace_users.side_effect = error

    report = sync_audiences(source, facebook, 1000)

    assert (report.failed, report.synced) == (["channel_web"], ["cat_suv"])
    assert "Invalid parameter" in caplog.text
    assert "PRIVATE" not in caplog.text


def test_network_errors_do_not_log_the_access_token(caplog):
    facebook = make_facebook()
    facebook.replace_users.side_effect = requests.ConnectionError("/x?access_token=PRIVATE")

    report = sync_audiences(make_source({"channel_web": 1000}), facebook, 1000)

    assert report.failed == ["channel_web"]
    assert "ConnectionError" in caplog.text
    assert "PRIVATE" not in caplog.text


def test_no_audience_is_created_without_usable_rows():
    source, facebook = make_source({"cat_suv": 1000}), make_facebook()
    source.iter_users.side_effect = lambda table_id: iter([])

    assert sync_audiences(source, facebook, 1000).failed == ["cat_suv"]
    facebook.create.assert_not_called()


def test_new_audience_receives_every_user():
    source, facebook = make_source({"cat_suv": 1000}), make_facebook()
    source.iter_users.side_effect = lambda table_id: iter([["1"], ["2"], ["3"]])

    sync_audiences(source, facebook, 1000)

    assert list(facebook.add_users.call_args.args[1]) == [["1"], ["2"], ["3"]]


def test_summary():
    assert SyncReport(["a"], ["b"]).summary().startswith("1 audience(s) synced. 1 failed: b.")
    assert SyncReport().summary() == "No tables to sync."


def test_entry_point_reports_bad_config(monkeypatch):
    monkeypatch.setattr("os.environ", {})
    body, status = main.main(None)
    assert status == 500
    assert "not configured" in body
