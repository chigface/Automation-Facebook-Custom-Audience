"""Coordinate the BigQuery to Facebook sync."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field

from facebook_business.exceptions import FacebookRequestError

from audience_sync.bigquery_source import BigQuerySource, format_audience_name
from audience_sync.facebook_audiences import FacebookAudiences

logger = logging.getLogger(__name__)


@dataclass
class SyncReport:
    synced: list[str] = field(default_factory=list)
    failed: list[str] = field(default_factory=list)

    def summary(self) -> str:
        if not self.synced and not self.failed:
            return "No tables were large enough to sync."
        message = f"{len(self.synced)} audience(s) synced."
        if self.failed:
            message += f" {len(self.failed)} failed: {', '.join(self.failed)}. See the logs."
        return message


def sync_audiences(
    source: BigQuerySource, facebook: FacebookAudiences, min_rows: int
) -> SyncReport:
    """Sync every eligible table. One failing table does not stop the others."""
    report = SyncReport()
    segments = source.list_segments(min_rows)
    if not segments:
        return report

    existing = facebook.get_existing()
    for table_id in segments:
        name = format_audience_name(table_id)
        try:
            audience_id = existing.get(name) or facebook.create(name)
            result = facebook.add_users(audience_id, source.iter_users(table_id))
        except FacebookRequestError as exc:
            # str(exc) includes the request payload, so log only the error details.
            logger.error(
                "Facebook rejected table %s: status=%s code=%s message=%s",
                table_id,
                exc.http_status(),
                exc.api_error_code(),
                exc.api_error_message(),
            )
            report.failed.append(table_id)
        except Exception:
            logger.exception("Failed to sync table %s", table_id)
            report.failed.append(table_id)
        else:
            logger.info(
                "Synced table %s to audience %s: received=%d invalid=%d",
                table_id,
                audience_id,
                result.received,
                result.invalid,
            )
            report.synced.append(table_id)
    return report
