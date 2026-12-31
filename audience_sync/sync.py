"""Coordinate the BigQuery to Facebook sync."""

from __future__ import annotations

import logging
from collections import Counter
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
            return "No tables to sync."
        message = f"{len(self.synced)} audience(s) synced."
        if self.failed:
            message += f" {len(self.failed)} failed: {', '.join(self.failed)}. See the logs."
        return message


def sync_audiences(
    source: BigQuerySource, facebook: FacebookAudiences, min_rows: int
) -> SyncReport:
    """Make each audience match its table. One failure does not stop the others.

    ``min_rows`` applies only to creating audiences. Existing ones are always
    synced, so that removals still take effect when a table shrinks.
    """
    report = SyncReport()
    row_counts = source.get_row_counts()
    if not row_counts:
        return report

    existing = facebook.get_existing()
    names = {table_id: format_audience_name(table_id) for table_id in row_counts}
    name_counts = Counter(names.values())
    for table_id, name in names.items():
        audience_id = existing.get(name)
        if audience_id is None and row_counts[table_id] < min_rows:
            continue
        if name_counts[name] > 1:
            # Each table would overwrite the other's users.
            logger.error("Table %s shares the audience name %r with another", table_id, name)
            report.failed.append(table_id)
            continue
        try:
            users = source.iter_users(table_id)
            if audience_id is None:
                audience_id = facebook.create(name)
                result = facebook.add_users(audience_id, users)
            else:
                result = facebook.replace_users(audience_id, users)
        except FacebookRequestError as exc:
            # str(exc) includes the request payload, so log only the error details.
            logger.error(
                "Facebook rejected table %s: status=%s code=%s subcode=%s message=%s",
                table_id,
                exc.http_status(),
                exc.api_error_code(),
                exc.api_error_subcode(),
                exc.api_error_message(),
            )
            report.failed.append(table_id)
        except Exception:
            logger.exception("Failed to sync table %s", table_id)
            report.failed.append(table_id)
        else:
            logger.info(
                "Synced table %s to audience %s: sent=%d invalid=%d",
                table_id,
                audience_id,
                result.sent,
                result.invalid,
            )
            report.synced.append(table_id)
    return report
