"""
ROI CRM connector for CCEF connections library.

This module provides access to the ROI CRM API v1.0 for managing donors,
donations, pledges, memberships, and other fundraising data.

Uses OAuth2 Client Credentials via Auth0 for authentication, with direct
HTTP via the requests library.
"""

import logging
import time
from datetime import date, datetime, timezone
from datetime import time as dt_time
from typing import Any, Dict, List, Optional, Union
from zoneinfo import ZoneInfo

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_roi_crm_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

ROI_TOKEN_URL = "https://roisolutions.us.auth0.com/oauth/token"
ROI_API_BASE = "https://app.roicrm.net/api/1.0"
ROI_AUDIENCE = "https://app.roicrm.net/api/1.0/"  # trailing slash required by Auth0

# ROI keeps its calendar dates in US Eastern time.
ROI_TIMEZONE = ZoneInfo("America/New_York")

# Pledge fields create_pledge passes through roi_datetime().
PLEDGE_DATE_FIELDS = ("pledge_date", "first_payment_date")


def roi_datetime(value: Union[str, date, datetime]) -> str:
    """
    Turn a date into the ISO-8601 UTC timestamp ROI's write API expects.

    ROI rejects a bare date (``"2026-11-17"``) with a generic 500
    PLEDGE:3100, and it stores a timestamp as the US Eastern date the
    timestamp falls on. So midnight UTC (``"2026-11-17T00:00:00.000Z"``)
    lands as 11-16 (7 PM Eastern the day before). Both were found live on
    2026-12-07. This function sends midnight Eastern, which is 05:00Z in
    standard time and 04:00Z in daylight time.

    Args:
        value: A ``date`` or ``"YYYY-MM-DD"`` string (midnight Eastern on
            that day); a naive ``datetime`` (read as Eastern); an aware
            ``datetime`` (converted to UTC). A string that already has a
            time part is passed through unchanged.

    Returns:
        A string such as ``"2026-11-17T05:00:00.000Z"``.

    Examples:
        >>> roi_datetime("2026-11-17")
        '2026-11-17T05:00:00.000Z'
        >>> roi_datetime("2026-07-15")
        '2026-07-15T04:00:00.000Z'
    """
    if isinstance(value, str):
        if "T" in value:
            return value
        value = date.fromisoformat(value)
    if isinstance(value, datetime):
        moment = value if value.tzinfo else value.replace(tzinfo=ROI_TIMEZONE)
    else:
        moment = datetime.combine(value, dt_time(0), tzinfo=ROI_TIMEZONE)
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.000Z")


class ROICRMConnector(BaseConnection):
    """
    ROI CRM connector for donor and fundraising data management.

    Provides access to donors, donations, pledges, memberships, payment
    tokens, and other CRM objects using OAuth2 Client Credentials via Auth0.

    Credentials are stored as JSON in ROI_CRM_CREDENTIALS_PASSWORD env var:
    {
        "client_id": "...",
        "client_secret": "...",
        "audience": "...",
        "roi_client_code": "..."
    }

    Examples:
        >>> connector = ROICRMConnector()
        >>> connector.connect()
        >>> donor = connector.get_donor(12345)
        >>> donations = connector.list_donations(12345)
    """

    def __init__(self) -> None:
        """Initialize the ROI CRM connector."""
        super().__init__()
        self._access_token: Optional[str] = None
        self._token_expires_at: float = 0.0
        self._roi_client_code: Optional[str] = None

    def connect(self) -> None:
        """
        Establish connection to ROI CRM by obtaining an OAuth2 access token.

        Raises:
            CredentialError: If ROI CRM credentials are missing or invalid
            AuthenticationError: If OAuth token request fails
            ConnectionError: If connection setup fails
        """
        try:
            creds = self._credential_manager.get_roi_crm_credentials()
            self._roi_client_code = creds["roi_client_code"]
            self._fetch_token(creds)
            self._is_connected = True
            logger.info("Successfully connected to ROI CRM")
        except CredentialError:
            # Re-raised as-is: a missing credential is not a connection
            # failure, and the two are sibling classes so wrapping meant
            # `except CredentialError` could never fire. Matches the docstring
            # above and SheetsConnector/BigQueryConnector/etc.
            logger.error("Failed to connect to ROI CRM: credentials missing")
            raise
        except AuthenticationError:
            logger.error("Failed to connect to ROI CRM: authentication failed")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to ROI CRM: {str(e)}")
            raise ConnectionError(f"Failed to connect to ROI CRM: {str(e)}") from e

    def disconnect(self) -> None:
        """Clear the ROI CRM connection and token."""
        self._access_token = None
        self._token_expires_at = 0.0
        self._is_connected = False
        logger.debug("Disconnected from ROI CRM")

    def health_check(self) -> bool:
        """
        Check if the ROI CRM connection is healthy.

        Verifies the token is valid by calling GET /ping/, which answers with
        the plain string "pong!" — not JSON. It therefore cannot go through
        ``_request()``, whose ``resp.json()`` raises on a text body and made
        this method return False even on a healthy connection.

        Returns:
            True if connected and the API answers the ping, False otherwise
        """
        if not self._is_connected or not self._access_token:
            return False
        try:
            return "pong" in self.ping().lower()
        except Exception:
            return False

    # ── Token management ──────────────────────────────────────────────

    def _fetch_token(self, creds: Dict[str, str]) -> None:
        """
        Fetch an OAuth2 Client Credentials access token from Auth0.

        Args:
            creds: Dict with client_id, client_secret, audience, roi_client_code

        Raises:
            AuthenticationError: If token request fails
            ConnectionError: If the token endpoint is unreachable
        """
        try:
            resp = requests.post(
                ROI_TOKEN_URL,
                json={
                    "grant_type": "client_credentials",
                    "client_id": creds["client_id"],
                    "client_secret": creds["client_secret"],
                    "audience": ROI_AUDIENCE,
                    "roi_client_code": creds["roi_client_code"],
                },
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(
                f"Failed to reach ROI CRM token endpoint: {e}"
            ) from e

        if resp.status_code != 200:
            raise AuthenticationError(
                f"ROI CRM OAuth token request failed ({resp.status_code}): {resp.text}"
            )

        data = resp.json()
        self._access_token = data["access_token"]
        # Token is valid for 24h; expire slightly early to avoid edge cases
        self._token_expires_at = time.time() + data.get("expires_in", 86400) - 60
        logger.debug("ROI CRM OAuth token obtained")

    def _refresh_token_if_needed(self) -> None:
        """Re-fetch the OAuth token if it has expired."""
        if time.time() >= self._token_expires_at:
            logger.debug("ROI CRM token expired, refreshing")
            creds = self._credential_manager.get_roi_crm_credentials()
            self._fetch_token(creds)

    def _get_headers(self) -> Dict[str, str]:
        """
        Return authorization headers, refreshing the token if needed.

        Returns:
            Dict with Authorization and Content-Type headers
        """
        self._refresh_token_if_needed()
        return {
            "Authorization": f"Bearer {self._access_token}",
            "Content-Type": "application/json",
            "roi-client-code": self._roi_client_code,
        }

    # ── HTTP helpers ──────────────────────────────────────────────────

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Central HTTP method with auth headers and auto-refresh on 401.

        Args:
            method: HTTP method (GET, POST, PATCH, DELETE)
            path: API path relative to /api/1.0 (e.g., '/donors/12345/')
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None for 204 No Content

        Raises:
            AuthenticationError: If authentication fails after retry
            RateLimitError: If rate limited (429) by the API
            ConnectionError: If the request fails or returns an error status
        """
        if not self._is_connected and not self._access_token:
            self.connect()

        url = f"{ROI_API_BASE}{path}"

        try:
            resp = requests.request(
                method,
                url,
                headers=self._get_headers(),
                params=params,
                json=json_body,
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"ROI CRM API request failed: {e}") from e

        # Auto-refresh on 401 and retry once
        if resp.status_code == 401:
            logger.debug("Received 401, refreshing token and retrying")
            self._token_expires_at = 0.0  # Force refresh
            try:
                resp = requests.request(
                    method,
                    url,
                    headers=self._get_headers(),
                    params=params,
                    json=json_body,
                    timeout=30,
                )
            except requests.RequestException as e:
                raise ConnectionError(
                    f"ROI CRM API request failed on retry: {e}"
                ) from e

            if resp.status_code == 401:
                raise AuthenticationError(
                    "ROI CRM authentication failed after token refresh"
                )

        # ROI signals throttling with HTTP 400 and a 429 in the JSON body
        # (title "TOO MANY REQUESTS", instanceCode "RATE_1001") -- not with a 429
        # status. Observed live 2026-09-01. Checking only resp.status_code made a
        # throttle look like a permanent 400, so it raised ConnectionError, which
        # retry_roi_crm_operation deliberately does not retry: every throttled row
        # failed outright instead of backing off. Detect both shapes.
        throttled = resp.status_code == 429
        if not throttled and resp.status_code == 400:
            try:
                body = resp.json()
            except ValueError:
                body = {}
            if isinstance(body, dict):
                throttled = (
                    str(body.get("statusCode")) == "429"
                    or str(body.get("instanceCode", "")).startswith("RATE_")
                )

        if throttled:
            retry_after = int(resp.headers.get("Retry-After", 30))
            raise RateLimitError(
                f"ROI CRM rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code == 204:
            return None

        if resp.status_code >= 400:
            raise ConnectionError(
                f"ROI CRM API error {resp.status_code}: {resp.text}"
            )

        return resp.json()

    def _paginate(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        per_page: int = 100,
    ) -> List[Dict[str, Any]]:
        """
        Generic pagination helper using page/per_page parameters.

        ROI CRM returns paginated responses with an 'items' array and
        'next'/'prev' links. Iterates through all pages and returns
        a combined list.

        Args:
            path: API path
            params: Query parameters for the first request
            per_page: Number of records per page

        Returns:
            Combined list of all items across pages
        """
        results: List[Dict[str, Any]] = []
        current_params = dict(params or {})
        current_params["per_page"] = per_page
        current_params.setdefault("page", 1)

        while True:
            data = self._request("GET", path, params=dict(current_params))
            if data is None:
                break

            items = data.get("items", [])
            results.extend(items)

            if not data.get("next"):
                break

            current_params["page"] = current_params["page"] + 1

        return results

    # ── System ────────────────────────────────────────────────────────

    def ping(self) -> str:
        """
        Ping the ROI CRM API to verify connectivity.

        Returns:
            Plain text response from the ping endpoint (e.g. "pong!")

        Examples:
            >>> result = connector.ping()
        """
        self._refresh_token_if_needed()
        resp = requests.get(
            f"{ROI_API_BASE}/ping/",
            headers=self._get_headers(),
            timeout=30,
        )
        return resp.text

    # ── Donors ────────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def search_donors(self, **kwargs: Any) -> List[Dict[str, Any]]:
        """
        Search for donors using filter parameters.

        Args:
            **kwargs: Filter parameters such as name_last, name_first,
                email, phone, zip, roi-id, etc.

        Returns:
            List of donor dicts matching the search criteria. Key fields in
            each result item:
              - roi_family_id: individual donor identifier (unique per member)
              - roi_id: household identifier (shared by all household members)
              - name_first, name_last, name_full: name fields
              - address_line, household_address_line: formatted addresses
              - account_status, do_not_contact, is_deceased: status flags
              - family_member_type_code: "HEAD_OF_HOUSEHOLD" or "SECONDARY_CONTACT"
            Note: ``search_donors(**{"roi-id": roi_id})`` returns all members
            of a household (typically 1–2). For the head of household,
            ``roi_family_id == roi_id``.

        Examples:
            >>> donors = connector.search_donors(name_last="Smith", zip="20001")
            >>> donors = connector.search_donors(email="donor@example.com")
            >>> members = connector.search_donors(**{"roi-id": "12345"})
        """
        return self._paginate("/donors/", params=kwargs)

    @retry_roi_crm_operation
    def get_donor(self, donor_id: int) -> Dict[str, Any]:
        """
        Get a donor record by ID.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            Donor record dict

        Examples:
            >>> donor = connector.get_donor(12345)
            >>> print(donor["name_first"], donor["name_last"])
        """
        result = self._request("GET", f"/donors/{donor_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_donor(self, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a new donor record.

        Args:
            **kwargs: Donor field values (name_first, name_last, email, etc.)

        Returns:
            The newly created donor record dict

        Examples:
            >>> donor = connector.create_donor(
            ...     name_first="Jane", name_last="Doe", email="jane@example.com"
            ... )
        """
        result = self._request("POST", "/donors/", json_body=kwargs)
        return result or {}

    @retry_roi_crm_operation
    def update_donor(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Update an existing donor record.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Field values to update

        Returns:
            The updated donor record dict

        Examples:
            >>> donor = connector.update_donor(12345, email="newemail@example.com")
        """
        result = self._request("PATCH", f"/donors/{donor_id}/", json_body=kwargs)
        return result or {}

    @retry_roi_crm_operation
    def get_donor_flextable(self, donor_id: int, table_name: str) -> Dict[str, Any]:
        """
        Get a donor's flextable (custom field table) by name.

        Args:
            donor_id: The ROI CRM donor ID
            table_name: The flextable name

        Returns:
            Flextable data dict

        Examples:
            >>> flex = connector.get_donor_flextable(12345, "custom_fields")
        """
        result = self._request("GET", f"/donors/{donor_id}/flextables/{table_name}/")
        return result or {}

    # ── Donations ─────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def get_donation_summary(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Get a summary of donations for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Optional filter parameters (e.g., start_date, end_date)

        Returns:
            Donation summary dict with totals and statistics

        Examples:
            >>> summary = connector.get_donation_summary(12345)
            >>> summary = connector.get_donation_summary(12345, start_date="2024-01-01")
        """
        result = self._request(
            "GET", f"/donors/{donor_id}/donations/summary/", params=kwargs or None
        )
        return result or {}

    @retry_roi_crm_operation
    def list_donations(self, donor_id: int, **kwargs: Any) -> List[Dict[str, Any]]:
        """
        List all donations for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Optional filter parameters

        Returns:
            List of donation dicts

        Examples:
            >>> donations = connector.list_donations(12345)
        """
        return self._paginate(f"/donors/{donor_id}/donations/", params=kwargs or None)

    @retry_roi_crm_operation
    def get_donation(self, donor_id: int, txn_id: int) -> Dict[str, Any]:
        """
        Get a specific donation transaction.

        Args:
            donor_id: The ROI CRM donor ID
            txn_id: The transaction ID

        Returns:
            Donation transaction dict

        Examples:
            >>> donation = connector.get_donation(12345, 67890)
        """
        result = self._request("GET", f"/donors/{donor_id}/donations/{txn_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_donation(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a new donation for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Donation field values (amount, date, fund_code, etc.)

        Returns:
            The newly created donation dict

        Examples:
            >>> donation = connector.create_donation(
            ...     12345, amount=100.00, date="2024-01-15", fund_code="GEN"
            ... )
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/donations/", json_body=kwargs
        )
        return result or {}

    @retry_roi_crm_operation
    def add_donation_flag(
        self, donor_id: int, txn_id: int, **kwargs: Any
    ) -> Dict[str, Any]:
        """
        Add a flag to a specific donation transaction.

        Args:
            donor_id: The ROI CRM donor ID
            txn_id: The transaction ID
            **kwargs: Flag field values

        Returns:
            The created flag dict

        Examples:
            >>> flag = connector.add_donation_flag(12345, 67890, flag_code="MATCH")
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/donations/{txn_id}/flags/", json_body=kwargs
        )
        return result or {}

    @retry_roi_crm_operation
    def get_related_transactions(
        self, donor_id: int, txn_id: int
    ) -> List[Dict[str, Any]]:
        """
        Get all related transactions for a donation.

        Args:
            donor_id: The ROI CRM donor ID
            txn_id: The transaction ID

        Returns:
            List of related transaction dicts

        Examples:
            >>> related = connector.get_related_transactions(12345, 67890)
        """
        return self._paginate(f"/donors/{donor_id}/donations/{txn_id}/related/")

    @retry_roi_crm_operation
    def get_related_transaction(
        self, donor_id: int, txn_id: int, rel_id: int
    ) -> Dict[str, Any]:
        """
        Get a specific related transaction.

        Args:
            donor_id: The ROI CRM donor ID
            txn_id: The transaction ID
            rel_id: The related transaction ID

        Returns:
            Related transaction dict

        Examples:
            >>> rel = connector.get_related_transaction(12345, 67890, 11111)
        """
        result = self._request(
            "GET", f"/donors/{donor_id}/donations/{txn_id}/related/{rel_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def get_honoree_transactions(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        Get donations where this donor is listed as an honoree.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of honoree transaction dicts

        Examples:
            >>> honoree_txns = connector.get_honoree_transactions(12345)
        """
        return self._paginate(f"/donors/{donor_id}/honoree-transactions/")

    # ── Pledges ───────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_pledges(self, donor_id: int, **kwargs: Any) -> List[Dict[str, Any]]:
        """
        List all pledges for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Optional filter parameters

        Returns:
            List of pledge dicts

        Examples:
            >>> pledges = connector.list_pledges(12345)
        """
        return self._paginate(f"/donors/{donor_id}/pledges/", params=kwargs or None)

    @retry_roi_crm_operation
    def get_pledge(self, donor_id: int, pledge_id: int) -> Dict[str, Any]:
        """
        Get a specific pledge.

        Args:
            donor_id: The ROI CRM donor ID
            pledge_id: The pledge ID

        Returns:
            Pledge dict

        Examples:
            >>> pledge = connector.get_pledge(12345, 999)
        """
        result = self._request("GET", f"/donors/{donor_id}/pledges/{pledge_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_pledge(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a new pledge for a donor.

        ``pledge_date`` and ``first_payment_date`` go through
        :func:`roi_datetime`, so a ``date`` or ``"YYYY-MM-DD"`` lands on that
        day in ROI. A bare date would be rejected, and a midnight-UTC
        timestamp would land a day early. When ``custom_fields`` is given,
        the request carries ``?pledges.custom=true``, as in the call that
        was verified live.

        Code values (``payment_method_code``, ``pledge_ack_code``, ...) must
        come from the ``/codes/`` endpoints (:meth:`get_codes`). The Swagger
        example's values (``GENERIC_CC``, ``NEW_NO_ACKNOWLEDGEMENT``) are not
        valid for CMNC.

        Args:
            donor_id: The ROI CRM donor ID (roi_family_id)
            **kwargs: Pledge field values, as GET returns them

        Returns:
            The newly created pledge dict

        Examples:
            Verified live 2026-12-07 (an ActBlue sustainer with no token):

            >>> pledge = connector.create_pledge(
            ...     14625493,
            ...     origination_vendor="ACTBLUE",
            ...     pledge_date="2026-11-17",
            ...     first_payment_date="2026-11-17",
            ...     pledge_type_code="SUSTAINER",
            ...     pledge_duration_code="SUSTAINER",
            ...     payment_plan_code="MONTHLY",
            ...     pledge_ack_code="NO_ACKNOWLEDGEMENT",
            ...     payment_method_code="GENERIC CREDITCARD",
            ...     payment_amount="5.00",
            ...     currency_code="USD",
            ...     payment_token_id="",
            ...     auto_renew="false",
            ...     origination_code="AHQ000MSWNPE",
            ...     response_code="AHQ000MSWNPE",
            ...     fund_allocation_code="C4",
            ...     custom_fields=[{"code": "EXTERNAL_PLEDGE_ID", "value": "AB426687357"}],
            ... )
        """
        body = dict(kwargs)
        for field in PLEDGE_DATE_FIELDS:
            if body.get(field):
                body[field] = roi_datetime(body[field])
        params = {"pledges.custom": "true"} if "custom_fields" in body else None
        result = self._request(
            "POST", f"/donors/{donor_id}/pledges/", params=params, json_body=body
        )
        return result or {}

    @retry_roi_crm_operation
    def update_pledge(
        self, donor_id: int, pledge_id: int, **kwargs: Any
    ) -> Dict[str, Any]:
        """
        Update an existing pledge.

        Args:
            donor_id: The ROI CRM donor ID
            pledge_id: The pledge ID
            **kwargs: Field values to update

        Returns:
            The updated pledge dict

        Examples:
            >>> pledge = connector.update_pledge(12345, 999, amount=75.00)
        """
        result = self._request(
            "PATCH", f"/donors/{donor_id}/pledges/{pledge_id}/", json_body=kwargs
        )
        return result or {}

    @retry_roi_crm_operation
    def add_pledge_flag(
        self, donor_id: int, pledge_id: int, **kwargs: Any
    ) -> Dict[str, Any]:
        """
        Add a flag to a specific pledge.

        Args:
            donor_id: The ROI CRM donor ID
            pledge_id: The pledge ID
            **kwargs: Flag field values

        Returns:
            The created flag dict

        Examples:
            >>> flag = connector.add_pledge_flag(12345, 999, flag_code="PAUSE")
        """
        result = self._request(
            "POST",
            f"/donors/{donor_id}/pledges/{pledge_id}/flags/",
            json_body=kwargs,
        )
        return result or {}

    # ── Payment Tokens ────────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_payment_tokens(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all stored payment tokens for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of payment token dicts

        Examples:
            >>> tokens = connector.list_payment_tokens(12345)
        """
        return self._paginate(f"/donors/{donor_id}/payment-tokens/")

    @retry_roi_crm_operation
    def get_payment_token(self, donor_id: int, token_id: int) -> Dict[str, Any]:
        """
        Get a specific payment token.

        Args:
            donor_id: The ROI CRM donor ID
            token_id: The payment token ID

        Returns:
            Payment token dict

        Examples:
            >>> token = connector.get_payment_token(12345, 777)
        """
        result = self._request(
            "GET", f"/donors/{donor_id}/payment-tokens/{token_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def create_payment_token(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Store a new payment token for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Payment token field values (token, type, last_four, etc.)

        Returns:
            The newly created payment token dict

        Examples:
            >>> token = connector.create_payment_token(
            ...     12345, token="tok_abc123", type="credit_card", last_four="4242"
            ... )
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/payment-tokens/", json_body=kwargs
        )
        return result or {}

    @retry_roi_crm_operation
    def update_payment_token(
        self, donor_id: int, token_id: int, **kwargs: Any
    ) -> Dict[str, Any]:
        """
        Update an existing payment token.

        Args:
            donor_id: The ROI CRM donor ID
            token_id: The payment token ID
            **kwargs: Field values to update

        Returns:
            The updated payment token dict

        Examples:
            >>> token = connector.update_payment_token(12345, 777, is_default=True)
        """
        result = self._request(
            "PATCH",
            f"/donors/{donor_id}/payment-tokens/{token_id}/",
            json_body=kwargs,
        )
        return result or {}

    # ── Contact Info ──────────────────────────────────────────────────

    @retry_roi_crm_operation
    def get_primary_address(self, donor_id: int) -> Dict[str, Any]:
        """
        Get the primary address for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            Address dict with street, city, state, zip, etc.

        Raises:
            ConnectionError: On API errors, including 404 when the donor has
                no address on file. Callers should catch ConnectionError and
                treat a 404-originated exception as an empty result.

        Examples:
            >>> try:
            ...     address = connector.get_primary_address(12345)
            ... except ConnectionError:
            ...     address = {}  # donor has no address on record
            >>> print(address.get("city"), address.get("state"))
        """
        result = self._request("GET", f"/donors/{donor_id}/primary-address/")
        return result or {}

    @retry_roi_crm_operation
    def list_other_addresses(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all non-primary addresses for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of address dicts

        Examples:
            >>> addresses = connector.list_other_addresses(12345)
        """
        return self._paginate(f"/donors/{donor_id}/addresses/")

    @retry_roi_crm_operation
    def list_emails(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all email addresses for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of email dicts

        Examples:
            >>> emails = connector.list_emails(12345)
            >>> for e in emails:
            ...     print(e["address"], e["is_primary"])
        """
        return self._paginate(f"/donors/{donor_id}/emails/")

    @retry_roi_crm_operation
    def list_phones(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all phone numbers for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of phone dicts. Verified live 2026-09-01 — keys are
            ``phone_id``, ``phone_number``, ``phone_type_code`` (e.g.
            ``"HOME1"``), ``phone_type`` (display, e.g. ``"Primary Home"``),
            ``ok_to_use``, ``bad_phone_number``, ``roi_id``,
            ``roi_family_id``, ``last_change_date``, ``last_change_user``
            and ``links``. Note the read shape matches the write shape for
            the four fields they share.

        Examples:
            >>> phones = connector.list_phones(12345)
            >>> for p in phones:
            ...     print(p["phone_number"], p["phone_type_code"])
        """
        return self._paginate(f"/donors/{donor_id}/phones/")

    @retry_roi_crm_operation
    def create_phone(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Add a phone number to a donor record.

        Field names below are from ROI's OpenAPI schema for
        ``POST /donors/{roi_family_id}/phones/``. ``donor_id`` is the
        ROI Family ID (the individual), not the household ROI ID.

        Args:
            donor_id: The ROI Family ID
            **kwargs: Phone field values — ``phone_number`` (digits only,
                no punctuation), ``phone_type_code`` (e.g. ``"CELL_1"``),
                ``ok_to_use`` (``"Y"``/``"N"``), ``bad_phone_number``
                (``"Y"``/``"N"``), ``origination_vendor``,
                ``last_change_user_extra``, ``verification_date``
                (ISO 8601, e.g. ``"2026-08-31T23:49:41.993Z"``)

        Returns:
            The newly created phone dict

        Examples:
            >>> phone = connector.create_phone(
            ...     82720199,
            ...     phone_number="7813968787",
            ...     phone_type_code="CELL_1",
            ...     ok_to_use="Y",
            ...     bad_phone_number="N",
            ...     origination_vendor="MY_VENDOR_CODE",
            ... )
        """
        result = self._request("POST", f"/donors/{donor_id}/phones/", json_body=kwargs)
        return result or {}

    # ── Comments & Flags ──────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_comments(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all comments for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of comment dicts

        Examples:
            >>> comments = connector.list_comments(12345)
        """
        return self._paginate(f"/donors/{donor_id}/comments/")

    @retry_roi_crm_operation
    def add_comment(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Add a comment to a donor record.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Comment field values (text, date, etc.)

        Returns:
            The created comment dict

        Examples:
            >>> comment = connector.add_comment(12345, text="Donor called to update address.")
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/comments/", json_body=kwargs
        )
        return result or {}

    @retry_roi_crm_operation
    def get_comment(self, donor_id: int, comment_id: int) -> Dict[str, Any]:
        """
        Get a specific comment for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            comment_id: The comment ID

        Returns:
            Comment dict

        Examples:
            >>> comment = connector.get_comment(12345, 555)
        """
        result = self._request(
            "GET", f"/donors/{donor_id}/comments/{comment_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def list_donor_flags(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all flags on a donor record.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of flag dicts

        Examples:
            >>> flags = connector.list_donor_flags(12345)
        """
        return self._paginate(f"/donors/{donor_id}/flags/")

    @retry_roi_crm_operation
    def add_donor_flag(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Add a flag to a donor record.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Flag field values (flag_code, date, etc.)

        Returns:
            The created flag dict

        Examples:
            >>> flag = connector.add_donor_flag(12345, flag_code="VIP")
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/flags/", json_body=kwargs
        )
        return result or {}

    # ── Memberships ───────────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_memberships(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all memberships for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of membership dicts

        Examples:
            >>> memberships = connector.list_memberships(12345)
        """
        return self._paginate(f"/donors/{donor_id}/memberships/")

    @retry_roi_crm_operation
    def get_membership(self, donor_id: int, membership_id: int) -> Dict[str, Any]:
        """
        Get a specific membership for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            membership_id: The membership ID

        Returns:
            Membership dict

        Examples:
            >>> membership = connector.get_membership(12345, 888)
        """
        result = self._request(
            "GET", f"/donors/{donor_id}/memberships/{membership_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def list_submemberships(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all sub-memberships for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of sub-membership dicts

        Examples:
            >>> subs = connector.list_submemberships(12345)
        """
        return self._paginate(f"/donors/{donor_id}/submemberships/")

    @retry_roi_crm_operation
    def get_mvault(self, donor_id: int) -> Dict[str, Any]:
        """
        Get the MVault membership record for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            MVault record dict

        Examples:
            >>> mvault = connector.get_mvault(12345)
        """
        result = self._request("GET", f"/donors/{donor_id}/mvault/")
        return result or {}

    # ── Orders ────────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_orders(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List all orders for a donor.

        Args:
            donor_id: The ROI CRM donor ID

        Returns:
            List of order dicts

        Examples:
            >>> orders = connector.list_orders(12345)
        """
        return self._paginate(f"/donors/{donor_id}/orders/")

    @retry_roi_crm_operation
    def get_order(self, donor_id: int, order_id: int) -> Dict[str, Any]:
        """
        Get a specific order for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            order_id: The order ID

        Returns:
            Order dict

        Examples:
            >>> order = connector.get_order(12345, 333)
        """
        result = self._request("GET", f"/donors/{donor_id}/orders/{order_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_order(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a new order for a donor.

        Args:
            donor_id: The ROI CRM donor ID
            **kwargs: Order field values

        Returns:
            The newly created order dict

        Examples:
            >>> order = connector.create_order(12345, product_code="TSHIRT", quantity=2)
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/orders/", json_body=kwargs
        )
        return result or {}

    # ── Code Tables ───────────────────────────────────────────────────

    @retry_roi_crm_operation
    def get_codes(self, entity: str) -> List[Dict[str, Any]]:
        """
        Get the code table for a given entity type.

        Code tables provide valid values for coded fields (e.g., fund codes,
        flag codes, source codes) for a given entity.

        Args:
            entity: The entity type (e.g., 'donors', 'donations', 'pledges')

        Returns:
            List of code dicts with code and description

        Examples:
            >>> fund_codes = connector.get_codes("donations")
            >>> flag_codes = connector.get_codes("donors")
        """
        return self._paginate(f"/codes/{entity}/")
