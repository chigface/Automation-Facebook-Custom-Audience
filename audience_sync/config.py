"""Runtime configuration, read from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field

DEFAULT_MIN_AUDIENCE_SIZE = 1000


class ConfigError(ValueError):
    """Raised when the environment does not describe a valid configuration."""


@dataclass(frozen=True)
class Config:
    app_id: str
    app_secret: str = field(repr=False)
    access_token: str = field(repr=False)
    ad_account_id: str
    project_id: str
    dataset_id: str
    min_audience_size: int = DEFAULT_MIN_AUDIENCE_SIZE

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> Config:
        """Build a Config, reporting every missing variable at once."""
        env = os.environ if env is None else env
        required = {
            "app_id": "FB_APP_ID",
            "app_secret": "FB_APP_SECRET",
            "access_token": "FB_ACCESS_TOKEN",
            "ad_account_id": "FB_AD_ACCOUNT_ID",
            "project_id": "GCP_PROJECT_ID",
            "dataset_id": "BQ_DATASET_ID",
        }
        values = {name: env.get(var, "").strip() for name, var in required.items()}
        missing = [required[name] for name, value in values.items() if not value]
        if missing:
            raise ConfigError(f"Missing environment variables: {', '.join(missing)}")

        if not values["ad_account_id"].startswith("act_"):
            values["ad_account_id"] = f"act_{values['ad_account_id']}"

        raw_size = env.get("MIN_AUDIENCE_SIZE", "").strip()
        try:
            min_size = int(raw_size) if raw_size else DEFAULT_MIN_AUDIENCE_SIZE
        except ValueError as exc:
            raise ConfigError("MIN_AUDIENCE_SIZE must be an integer") from exc

        return cls(**values, min_audience_size=min_size)
