"""
ROI CRM connector: donors, donations, pledges, memberships and related records.

Uses the ROI CRM API v1.0 with OAuth2 Client Credentials via Auth0.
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

    ROI rejects a bare date (``"2026-11-17"``) with a generic 500 PLEDGE:3100, and
    it stores a timestamp as the US Eastern date it falls on, so midnight UTC lands
    a day early. This sends midnight Eastern instead.

    Args:
        value: A ``date`` or ``"YYYY-MM-DD"`` string (midnight Eastern on that
            day); a naive ``datetime`` (read as Eastern); or an aware
            ``datetime``. A string containing ``T`` is passed through unchanged.

    Raises:
        ValueError: If a string without a ``T`` is not an ISO date

    Examples:
        >>> roi_datetime("2026-11-17")
        '2026-11-17T05:00:00.000Z'
        >>> roi_datetime("2026-07-15")  # daylight time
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
    ROI CRM connector for donor and fundraising data.

    Credentials are JSON in the ``ROI_CRM_CREDENTIALS_PASSWORD`` env var:
    {
        "client_id": "...",
        "client_secret": "...",
        "audience": "...",
        "roi_client_code": "..."
    }

    ``donor_id`` is the ROI Family ID (``roi_family_id``), which identifies one
    person, not the household ``roi_id``. For a head of household the two are equal.

    Methods that take ``**kwargs`` pass them through unchecked, as query parameters
    when reading and as the JSON body when writing. Values of coded fields must come
    from :meth:`get_codes`. List methods return every page combined.

    All methods raise ConnectionError on an API error status, including 404,
    AuthenticationError if the token is refused, and RateLimitError if still throttled
    after 5 attempts.

    Examples:
        >>> connector = ROICRMConnector()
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
        Get an OAuth2 access token. API methods call this themselves if needed.

        Raises:
            CredentialError: If ROI CRM credentials are missing or invalid
            AuthenticationError: If the token request is refused
            ConnectionError: If the token endpoint cannot be reached
        """
        try:
            creds = self._credential_manager.get_roi_crm_credentials()
            self._roi_client_code = creds["roi_client_code"]
            self._fetch_token(creds)
            self._is_connected = True
            logger.info("Successfully connected to ROI CRM")
        except CredentialError:
            # Not wrapped in ConnectionError, so callers can catch CredentialError.
            logger.error("Failed to connect to ROI CRM: credentials missing")
            raise
        except AuthenticationError:
            logger.error("Failed to connect to ROI CRM: authentication failed")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to ROI CRM: {str(e)}")
            raise ConnectionError(f"Failed to connect to ROI CRM: {str(e)}") from e

    def disconnect(self) -> None:
        """Forget the access token."""
        self._access_token = None
        self._token_expires_at = 0.0
        self._is_connected = False
        logger.debug("Disconnected from ROI CRM")

    def health_check(self) -> bool:
        """
        Return True if connected and GET /ping/ answers "pong!", False otherwise.

        Uses :meth:`ping`, not ``_request()``, because the answer is plain text and
        ``_request()`` expects JSON.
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
            creds: Dict with client_id, client_secret and roi_client_code. Its
                'audience' is not used; ROI_AUDIENCE is sent instead.

        Raises:
            AuthenticationError: If the token request is refused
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
        # Expire a minute early to avoid edge cases.
        self._token_expires_at = time.time() + data.get("expires_in", 86400) - 60
        logger.debug("ROI CRM OAuth token obtained")

    def _refresh_token_if_needed(self) -> None:
        """Re-fetch the OAuth token if it has expired."""
        if time.time() >= self._token_expires_at:
            logger.debug("ROI CRM token expired, refreshing")
            creds = self._credential_manager.get_roi_crm_credentials()
            self._fetch_token(creds)

    def _get_headers(self) -> Dict[str, str]:
        """Return the request headers, refreshing the token if it has expired."""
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
        Send a request. On a 401, refresh the token and try once more.

        Args:
            method: HTTP method (GET, POST, PATCH, DELETE)
            path: API path relative to /api/1.0 (e.g., '/donors/12345/')
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None for 204 No Content

        Raises:
            AuthenticationError: If the second attempt also gets a 401
            RateLimitError: If ROI throttles the request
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

        # ROI signals throttling with HTTP 400 and a 429 in the JSON body (title
        # "TOO MANY REQUESTS", instanceCode "RATE_1001"), not with a 429 status.
        # Detect both, or a throttled call would look like a permanent error and
        # not be retried.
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
        Fetch every page of a list endpoint and return the combined ``items``.

        Args:
            path: API path
            params: Query parameters. ``page`` sets the first page to fetch;
                ``per_page`` is overwritten by the argument of that name.
            per_page: Number of records per page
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
        Call the ping endpoint and return its plain-text answer ("pong!").

        Does not check the HTTP status, so an error page also comes back as text.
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
        Search for donors.

        Args:
            **kwargs: Filters such as name_last, name_first, email, phone, zip and
                roi-id

        Returns:
            List of matching donor dicts. Key fields:
              - roi_family_id: individual donor identifier (unique per member)
              - roi_id: household identifier (shared by all household members)
              - name_first, name_last, name_full: name fields
              - address_line, household_address_line: formatted addresses
              - account_status, do_not_contact, is_deceased: status flags
              - family_member_type_code: "HEAD_OF_HOUSEHOLD" or "SECONDARY_CONTACT"

        Examples:
            >>> donors = connector.search_donors(name_last="Smith", zip="20001")
            >>> # Every member of a household; roi-id is not a valid Python name
            >>> members = connector.search_donors(**{"roi-id": "12345"})
        """
        return self._paginate("/donors/", params=kwargs)

    @retry_roi_crm_operation
    def get_donor(self, donor_id: int) -> Dict[str, Any]:
        """Get a donor record by ID."""
        result = self._request("GET", f"/donors/{donor_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_donor(self, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a new donor record and return it.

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
        Update the given fields of a donor record and return it.

        Examples:
            >>> donor = connector.update_donor(12345, email="newemail@example.com")
        """
        result = self._request("PATCH", f"/donors/{donor_id}/", json_body=kwargs)
        return result or {}

    @retry_roi_crm_operation
    def get_donor_flextable(self, donor_id: int, table_name: str) -> Dict[str, Any]:
        """Get one of a donor's flextables (custom field tables) by name."""
        result = self._request("GET", f"/donors/{donor_id}/flextables/{table_name}/")
        return result or {}

    # ── Donations ─────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def get_donation_summary(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Get donation totals and statistics for a donor.

        Examples:
            >>> summary = connector.get_donation_summary(12345, start_date="2024-01-01")
        """
        result = self._request(
            "GET", f"/donors/{donor_id}/donations/summary/", params=kwargs or None
        )
        return result or {}

    @retry_roi_crm_operation
    def list_donations(self, donor_id: int, **kwargs: Any) -> List[Dict[str, Any]]:
        """List a donor's donations. ``**kwargs`` are optional filters."""
        return self._paginate(f"/donors/{donor_id}/donations/", params=kwargs or None)

    @retry_roi_crm_operation
    def get_donation(self, donor_id: int, txn_id: int) -> Dict[str, Any]:
        """Get one donation transaction."""
        result = self._request("GET", f"/donors/{donor_id}/donations/{txn_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_donation(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a donation for a donor and return it.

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
        Add a flag to a donation transaction and return the flag.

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
        """List the transactions related to a donation."""
        return self._paginate(f"/donors/{donor_id}/donations/{txn_id}/related/")

    @retry_roi_crm_operation
    def get_related_transaction(
        self, donor_id: int, txn_id: int, rel_id: int
    ) -> Dict[str, Any]:
        """Get one related transaction; ``rel_id`` is its ID."""
        result = self._request(
            "GET", f"/donors/{donor_id}/donations/{txn_id}/related/{rel_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def get_honoree_transactions(self, donor_id: int) -> List[Dict[str, Any]]:
        """List donations where this donor is the honoree."""
        return self._paginate(f"/donors/{donor_id}/honoree-transactions/")

    # ── Pledges ───────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_pledges(self, donor_id: int, **kwargs: Any) -> List[Dict[str, Any]]:
        """List a donor's pledges. ``**kwargs`` are optional filters."""
        return self._paginate(f"/donors/{donor_id}/pledges/", params=kwargs or None)

    @retry_roi_crm_operation
    def get_pledge(self, donor_id: int, pledge_id: int) -> Dict[str, Any]:
        """Get one pledge."""
        result = self._request("GET", f"/donors/{donor_id}/pledges/{pledge_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_pledge(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Create a pledge for a donor and return it.

        ``pledge_date`` and ``first_payment_date`` go through :func:`roi_datetime`, so a
        ``date`` or ``"YYYY-MM-DD"`` lands on that day in ROI. When ``custom_fields`` is
        given, the request carries ``?pledges.custom=true``.

        Code values (``payment_method_code``, ``pledge_ack_code``, ...) must come from
        :meth:`get_codes`. The values in ROI's Swagger example (``GENERIC_CC``,
        ``NEW_NO_ACKNOWLEDGEMENT``) are not valid for CMNC.

        Args:
            donor_id: The ROI Family ID
            **kwargs: Pledge field values, as GET returns them

        Examples:
            An ActBlue sustainer with no payment token:

            >>> pledge = connector.create_pledge(
            ...     12345,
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
            ...     custom_fields=[{"code": "EXTERNAL_PLEDGE_ID", "value": "AB000000000"}],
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
        Update the given fields of a pledge and return it.

        Unlike :meth:`create_pledge`, this sends dates as given; wrap them in
        :func:`roi_datetime`.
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
        Add a flag to a pledge and return the flag.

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
        """List a donor's stored payment tokens."""
        return self._paginate(f"/donors/{donor_id}/payment-tokens/")

    @retry_roi_crm_operation
    def get_payment_token(self, donor_id: int, token_id: int) -> Dict[str, Any]:
        """Get one payment token."""
        result = self._request(
            "GET", f"/donors/{donor_id}/payment-tokens/{token_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def create_payment_token(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Store a new payment token for a donor and return it.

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
        Update the given fields of a payment token and return it.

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

        Returns:
            Address dict with street, city, state, zip, etc.

        Raises:
            ConnectionError: On API errors, including the 404 ROI answers when the
                donor has no address on file

        Examples:
            >>> try:
            ...     address = connector.get_primary_address(12345)
            ... except ConnectionError:
            ...     address = {}  # no address on file, or another API error
        """
        result = self._request("GET", f"/donors/{donor_id}/primary-address/")
        return result or {}

    @retry_roi_crm_operation
    def list_other_addresses(self, donor_id: int) -> List[Dict[str, Any]]:
        """List a donor's non-primary addresses."""
        return self._paginate(f"/donors/{donor_id}/addresses/")

    @retry_roi_crm_operation
    def list_emails(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List a donor's email addresses.

        Examples:
            >>> for e in connector.list_emails(12345):
            ...     print(e["address"], e["is_primary"])
        """
        return self._paginate(f"/donors/{donor_id}/emails/")

    @retry_roi_crm_operation
    def list_phones(self, donor_id: int) -> List[Dict[str, Any]]:
        """
        List a donor's phone numbers.

        Returns:
            List of phone dicts with ``phone_id``, ``phone_number``,
            ``phone_type_code`` (e.g. ``"HOME1"``), ``phone_type`` (display, e.g.
            ``"Primary Home"``), ``ok_to_use``, ``bad_phone_number``, ``roi_id``,
            ``roi_family_id``, ``last_change_date``, ``last_change_user`` and
            ``links``
        """
        return self._paginate(f"/donors/{donor_id}/phones/")

    @retry_roi_crm_operation
    def create_phone(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Add a phone number to a donor record and return it.

        Args:
            donor_id: The ROI Family ID (the individual), not the household ROI ID
            **kwargs: Phone field values: ``phone_number`` (digits only, no
                punctuation), ``phone_type_code`` (e.g. ``"CELL_1"``),
                ``ok_to_use`` (``"Y"``/``"N"``), ``bad_phone_number``
                (``"Y"``/``"N"``), ``origination_vendor``,
                ``last_change_user_extra``, ``verification_date``
                (ISO 8601, e.g. ``"2026-08-31T23:49:41.993Z"``)

        Examples:
            >>> phone = connector.create_phone(
            ...     12345,
            ...     phone_number="2025550123",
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
        """List a donor's comments."""
        return self._paginate(f"/donors/{donor_id}/comments/")

    @retry_roi_crm_operation
    def add_comment(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Add a comment to a donor record and return it.

        Examples:
            >>> comment = connector.add_comment(12345, text="Donor called to update address.")
        """
        result = self._request(
            "POST", f"/donors/{donor_id}/comments/", json_body=kwargs
        )
        return result or {}

    @retry_roi_crm_operation
    def get_comment(self, donor_id: int, comment_id: int) -> Dict[str, Any]:
        """Get one comment."""
        result = self._request(
            "GET", f"/donors/{donor_id}/comments/{comment_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def list_donor_flags(self, donor_id: int) -> List[Dict[str, Any]]:
        """List the flags on a donor record."""
        return self._paginate(f"/donors/{donor_id}/flags/")

    @retry_roi_crm_operation
    def add_donor_flag(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Add a flag to a donor record and return the flag.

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
        """List a donor's memberships."""
        return self._paginate(f"/donors/{donor_id}/memberships/")

    @retry_roi_crm_operation
    def get_membership(self, donor_id: int, membership_id: int) -> Dict[str, Any]:
        """Get one membership."""
        result = self._request(
            "GET", f"/donors/{donor_id}/memberships/{membership_id}/"
        )
        return result or {}

    @retry_roi_crm_operation
    def list_submemberships(self, donor_id: int) -> List[Dict[str, Any]]:
        """List a donor's sub-memberships."""
        return self._paginate(f"/donors/{donor_id}/submemberships/")

    @retry_roi_crm_operation
    def get_mvault(self, donor_id: int) -> Dict[str, Any]:
        """Get a donor's MVault membership record."""
        result = self._request("GET", f"/donors/{donor_id}/mvault/")
        return result or {}

    # ── Orders ────────────────────────────────────────────────────────

    @retry_roi_crm_operation
    def list_orders(self, donor_id: int) -> List[Dict[str, Any]]:
        """List a donor's orders."""
        return self._paginate(f"/donors/{donor_id}/orders/")

    @retry_roi_crm_operation
    def get_order(self, donor_id: int, order_id: int) -> Dict[str, Any]:
        """Get one order."""
        result = self._request("GET", f"/donors/{donor_id}/orders/{order_id}/")
        return result or {}

    @retry_roi_crm_operation
    def create_order(self, donor_id: int, **kwargs: Any) -> Dict[str, Any]:
        """
        Create an order for a donor and return it.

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
        Get the valid values for an entity's coded fields (fund, flag, source codes...).

        Args:
            entity: The entity type (e.g., 'donors', 'donations', 'pledges')

        Returns:
            List of code dicts with code and description
        """
        return self._paginate(f"/codes/{entity}/")
