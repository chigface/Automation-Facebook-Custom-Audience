from unittest.mock import MagicMock

from facebook_business.exceptions import FacebookRequestError

import main
from audience_sync.facebook_audiences import UploadResult
from audience_sync.sync import SyncReport, sync_audiences


def make_facebook():
    facebook = MagicMock()
    facebook.get_existing.return_value = {"CHANNEL: WEB O2O": "1"}
    facebook.create.return_value = "2"
    facebook.add_users.return_value = UploadResult(received=1)
    return facebook


def test_reuses_existing_and_creates_missing_audiences():
    source, facebook = MagicMock(), make_facebook()
    source.list_segments.return_value = ["channel_web", "cat_suv"]

    report = sync_audiences(source, facebook, 1000)

    assert report.synced == ["channel_web", "cat_suv"]
    facebook.create.assert_called_once_with("VEHICLE CATEGORY: SUV O2O")
    assert [call.args[0] for call in facebook.add_users.call_args_list] == ["1", "2"]


def test_failure_is_isolated_and_payload_is_not_logged(caplog):
    source, facebook = MagicMock(), make_facebook()
    source.list_segments.return_value = ["channel_web", "cat_suv"]
    error = FacebookRequestError(
        message="failed",
        request_context={"method": "POST", "path": "/", "params": {"payload": "PRIVATE"}},
        http_status=400,
        http_headers={},
        body='{"error": {"code": 100, "message": "Invalid parameter"}}',
    )
    facebook.add_users.side_effect = [error, UploadResult()]

    report = sync_audiences(source, facebook, 1000)

    assert (report.failed, report.synced) == (["channel_web"], ["cat_suv"])
    assert "Invalid parameter" in caplog.text
    assert "PRIVATE" not in caplog.text


def test_summary():
    assert SyncReport(["a"], ["b"]).summary().startswith("1 audience(s) synced. 1 failed: b.")
    assert SyncReport().summary() == "No tables were large enough to sync."


def test_entry_point_reports_bad_config(monkeypatch):
    monkeypatch.setattr("os.environ", {})
    body, status = main.main(None)
    assert status == 500
    assert "not configured" in body
