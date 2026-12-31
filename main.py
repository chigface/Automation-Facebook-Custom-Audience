"""Google Cloud Function entry point."""

import logging

from facebook_business.api import FacebookAdsApi
from facebook_business.exceptions import FacebookRequestError
from google.cloud import bigquery

from audience_sync.bigquery_source import BigQuerySource
from audience_sync.config import Config, ConfigError
from audience_sync.facebook_audiences import FacebookAudiences
from audience_sync.sync import sync_audiences

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


def main(request) -> tuple[str, int]:
    """Handle an HTTP trigger. Responds with a plain-text summary."""
    try:
        config = Config.from_env()
    except ConfigError as exc:
        logger.error("Invalid configuration: %s", exc)
        return "The function is not configured correctly. See the logs.", 500

    api = FacebookAdsApi.init(
        app_id=config.app_id,
        app_secret=config.app_secret,
        access_token=config.access_token,
    )
    source = BigQuerySource(
        bigquery.Client(project=config.project_id), config.project_id, config.dataset_id
    )
    facebook = FacebookAudiences(api, config.ad_account_id)

    try:
        report = sync_audiences(source, facebook, config.min_audience_size)
    except FacebookRequestError as exc:
        logger.error(
            "Could not list audiences: status=%s code=%s message=%s",
            exc.http_status(),
            exc.api_error_code(),
            exc.api_error_message(),
        )
        return "Facebook rejected the request. See the logs.", 502

    return report.summary(), 500 if report.failed else 200
