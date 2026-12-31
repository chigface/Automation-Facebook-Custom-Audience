"""Create and populate Custom Audiences through the Facebook Marketing API."""

from __future__ import annotations

import logging
import secrets
import time
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from itertools import islice

import requests
from facebook_business.adobjects.adaccount import AdAccount
from facebook_business.adobjects.customaudience import CustomAudience
from facebook_business.api import FacebookAdsApi
from facebook_business.exceptions import FacebookRequestError

logger = logging.getLogger(__name__)

UserRow = list[str]

USER_SCHEMA = ["FN", "EMAIL", "LN", "PHONE"]
# The Marketing API accepts at most 10,000 users per request.
UPLOAD_BATCH_SIZE = 10_000
AUDIENCE_PAGE_SIZE = 200
MAX_ATTEMPTS = 3
AUDIENCE_DESCRIPTION = (
    "This audience list is extracted from the O2O master table "
    "based on the segmentation rule provided"
)


@dataclass
class UploadResult:
    sent: int = 0
    invalid: int = 0


class NoUsersError(ValueError):
    """Raised instead of creating an empty audience or emptying an existing one."""


# Everything a Marketing API call can raise. Log these with describe_error only.
API_ERRORS = (FacebookRequestError, requests.RequestException)


def describe_error(exc: Exception) -> str:
    """Describe an API error without leaking secrets or customer data.

    The text of a FacebookRequestError includes the request payload, and that of
    a network error includes the URL, which carries the access token.
    """
    if isinstance(exc, FacebookRequestError):
        return (
            f"status={exc.http_status()} code={exc.api_error_code()} "
            f"subcode={exc.api_error_subcode()} message={exc.api_error_message()}"
        )
    return f"network error ({type(exc).__name__})"


def _is_temporary(exc: Exception) -> bool:
    return not isinstance(exc, FacebookRequestError) or bool(exc.api_transient_error())


def _batches(users: Iterable[UserRow]) -> Iterator[list[UserRow]]:
    remaining = iter(users)
    while batch := list(islice(remaining, UPLOAD_BATCH_SIZE)):
        yield batch


def _payload(batch: list[UserRow]) -> dict[str, list]:
    return {"schema": USER_SCHEMA, "data": batch}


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

    def rename(self, audience_id: str, name: str) -> None:
        """Rename an audience. Its ID, and any ads that use it, are unaffected."""
        CustomAudience(audience_id, api=self._api).api_update(
            params={CustomAudience.Field.name: name}
        )

    def add_users(self, audience_id: str, users: Iterable[UserRow]) -> UploadResult:
        """Fill a newly created audience. Existing members are not removed."""
        audience = CustomAudience(audience_id, api=self._api)
        result = UploadResult()
        for batch in _batches(users):
            response = audience.create_user(params={"payload": _payload(batch)})
            result.sent += len(batch)
            result.invalid += int(response.get("num_invalid_entries", 0))
        return result

    def replace_users(self, audience_id: str, users: Iterable[UserRow]) -> UploadResult:
        """Make ``users`` the only members, removing everyone else.

        Unlike deleting users, this does not reset the learning phase of active
        ad sets. If it fails after the first batch, the audience may be left
        incomplete until the next successful run.

        Raises:
            NoUsersError: if ``users`` is empty. The audience is left unchanged.
        """
        batches = _batches(users)
        batch = next(batches, None)
        if batch is None:
            raise NoUsersError("Refusing to replace an audience with an empty list")

        audience = CustomAudience(audience_id, api=self._api)
        session_id = secrets.randbelow(2**63 - 1) + 1
        result = UploadResult()
        batch_seq = 1
        while batch is not None:
            # Read ahead, because the final batch must be flagged.
            next_batch = next(batches, None)
            response = self._send_replace_batch(
                audience,
                batch,
                {
                    "session_id": session_id,
                    "batch_seq": batch_seq,
                    "last_batch_flag": next_batch is None,
                },
            )
            result.sent += len(batch)
            # Counts in a session may be cumulative, so do not add them up.
            result.invalid = max(result.invalid, int(response.get("num_invalid_entries", 0)))
            batch = next_batch
            batch_seq += 1
        return result

    @staticmethod
    def _send_replace_batch(
        audience: CustomAudience, batch: list[UserRow], session: dict[str, int | bool]
    ) -> CustomAudience:
        """Send one batch, retrying temporary errors.

        Batch 1 is never resent because it starts a new replacement. Facebook
        accepts duplicates of the others.
        """
        attempts = 1 if session["batch_seq"] == 1 else MAX_ATTEMPTS
        for attempt in range(1, attempts + 1):
            try:
                return audience.create_users_replace(
                    params={"payload": _payload(batch), "session": session}
                )
            except API_ERRORS as exc:
                if attempt == attempts or not _is_temporary(exc):
                    raise
                logger.warning(
                    "Retrying batch %s after %s", session["batch_seq"], describe_error(exc)
                )
                time.sleep(2**attempt)
        raise AssertionError("unreachable")
