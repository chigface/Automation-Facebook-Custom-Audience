import pytest

from audience_sync.config import Config, ConfigError

ENV = {
    "FB_APP_ID": "app",
    "FB_APP_SECRET": "s3cret",
    "FB_ACCESS_TOKEN": "t0ken",
    "FB_AD_ACCOUNT_ID": "123",
    "GCP_PROJECT_ID": "project",
    "BQ_DATASET_ID": "dataset",
}


def test_loads_values_and_adds_account_prefix():
    config = Config.from_env(ENV)
    assert config.ad_account_id == "act_123"
    assert config.min_audience_size == 1000


def test_reports_all_missing_variables():
    with pytest.raises(ConfigError, match="FB_APP_SECRET, BQ_DATASET_ID"):
        Config.from_env({**ENV, "FB_APP_SECRET": "", "BQ_DATASET_ID": " "})


def test_rejects_non_integer_size():
    with pytest.raises(ConfigError, match="MIN_AUDIENCE_SIZE"):
        Config.from_env({**ENV, "MIN_AUDIENCE_SIZE": "many"})


def test_repr_hides_secrets():
    text = repr(Config.from_env(ENV))
    assert "s3cret" not in text
    assert "t0ken" not in text
