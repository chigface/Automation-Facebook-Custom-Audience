"""Create and populate Custom Audiences through the Facebook Marketing API."""

from __future__ import annotations

import logging
from collections.abc import Iterable
from dataclasses import dataclass
from itertools import islice

from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.customaudience import CustomAudience
from facebook_business.api import FacebookAdsApi

logger = logging.getLogger(__name__)

USER_SCHEMA = ["FN", "EMAIL", "LN", "PHONE"]
# The Marketing API accepts at most 10,000 users per request.
UPLOAD_BATCH_SIZE = 10_000
AUDIENCE_PAGE_SIZE = 200
AUDIENCE_DESCRIPTION = (
    "This audience list is extracted from the O2O master table "
    "based on the segmentation rule provided"
)


@dataclass
class UploadResult:
    received: int = 0
    invalid: int = 0


class FacebookAudiences:
    def __init__(self, api: FacebookAdsApi, ad_account_id: str) -> None:
        self._api = api
        self._account = AdAccount(ad_account_id, api=api)

    def get_existing(self) -> dict[str, str]:
        """Map audience name to ID. The newest audience wins on duplicate names."""
        audiences = self._account.get_custom_audiences(
            fields=[
                CustomAudience.Field.id,
                CustomAudience.Field.name,
                CustomAudience.Field.time_created,
            ],
            params={"limit": AUDIENCE_PAGE_SIZE},
        )
        oldest_first = sorted(audiences, key=lambda a: int(a[CustomAudience.Field.time_created]))
        return {a[CustomAudience.Field.name]: a[CustomAudience.Field.id] for a in oldest_first}

    def create(self, name: str) -> str:
        """Create an empty customer-file audience and return its ID."""
        audience = self._account.create_custom_audience(
            params={
                CustomAudience.Field.name: name,
                CustomAudience.Field.description: AUDIENCE_DESCRIPTION,
                CustomAudience.Field.subtype: CustomAudience.Subtype.custom,
                CustomAudience.Field.customer_file_source: (
                    CustomAudience.CustomerFileSource.user_provided_only
                ),
            },
        )
        return audience[CustomAudience.Field.id]

    def add_users(self, audience_id: str, users: Iterable[list[str]]) -> UploadResult:
        """Upload hashed users in batches. Existing members are not removed."""
        audience = CustomAudience(audience_id, api=self._api)
        result = UploadResult()
        remaining = iter(users)
        while batch := list(islice(remaining, UPLOAD_BATCH_SIZE)):
            response = audience.create_user(
                params={"payload": {"schema": USER_SCHEMA, "data": batch}},
            )
            result.received += int(response.get("num_received", 0))
            result.invalid += int(response.get("num_invalid_entries", 0))
            logger.info("Audience %s: uploaded a batch of %d users", audience_id, len(batch))
        return result
