"""
Protect the Vote (PTV) connector: volunteer signups, users and shifts.

Read-only. Each endpoint returns one state's data as CSV, using HTTP Basic Auth
plus the API key as a query parameter.
"""

import csv
import io
import logging
from typing import Any, Dict, List, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_ptv_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

PTV_API_BASE = "https://app.protectthevote.net/api"
PTV_DEFAULT_USERNAME = "colab"

# Seconds. A large state's shift_volunteers export can take more than 60.
# 150 is deliberately above the ~100s origin timeout of the Cloudflare layer in
# front of PTV, so an export that never finishes comes back as HTTP 524. That
# says PTV cannot serve the state, which a longer timeout here can't fix. A lower
# value would turn it into a ReadTimeout and hide the difference.
PTV_DEFAULT_TIMEOUT = 150

_ENDPOINT_SHIFT_VOLUNTEERS = f"{PTV_API_BASE}/shift_volunteers_csv"
_ENDPOINT_USERS = f"{PTV_API_BASE}/users_csv"
_ENDPOINT_STATE_SHIFTS = f"{PTV_API_BASE}/state_shifts_csv"

# In the response when a state has no data: the API returns JSON, not CSV.
_NOT_FOUND_MARKER = '"errors"'


class PTVConnector(BaseConnection):
    """
    Protect the Vote (PTV) connector for reading shift and volunteer data.

    * ``get_shift_volunteers``: volunteer signups, each with its shift
    * ``get_users``: all registered volunteers and their attributes
    * ``get_state_shifts``: all shifts with volunteer counts and fill rates

    Each has a ``get_all_*`` version that takes a list of states and adds a
    'state' key to every row. An error in any state raises, and the rows already
    fetched are lost. A state with no data returns no rows.

    The API key is read from ``PTV_API_KEY_PASSWORD``. Methods connect on first
    use. They raise AuthenticationError on HTTP 401, RateLimitError on 429 (after
    5 attempts), and ConnectionError on any other HTTP or network error.

    Examples:
        >>> connector = PTVConnector()
        >>> signups = connector.get_shift_volunteers("PA")
        >>> volunteers = connector.get_all_users(["PA", "GA", "AZ"])
    """

    def __init__(self, username: str = PTV_DEFAULT_USERNAME,
                 timeout: int = PTV_DEFAULT_TIMEOUT) -> None:
        """
        Args:
            username: HTTP Basic Auth username. The default, 'colab', is the
                standard one for PTV API access.
            timeout: Per-request timeout in seconds. Raise it for a state whose
                export is slow but finishes; it cannot rescue one that returns
                524 (see PTV_DEFAULT_TIMEOUT).
        """
        super().__init__()
        self._timeout: int = timeout
        self._api_key: Optional[str] = None
        self._username: str = username

    def connect(self) -> None:
        """
        Load the PTV API key. Makes no API call.

        Raises:
            CredentialError: If PTV_API_KEY_PASSWORD is not set
            ConnectionError: If credential loading fails unexpectedly
        """
        try:
            self._api_key = self._credential_manager.get_ptv_api_key()
            self._is_connected = True
            logger.info("Successfully connected to PTV")
        except CredentialError:
            # Not wrapped in ConnectionError, which would tell the caller to
            # check the network when the fix is to set PTV_API_KEY_PASSWORD.
            logger.error("Failed to connect to PTV: PTV_API_KEY credential missing")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to PTV: {str(e)}")
            raise ConnectionError(f"Failed to connect to PTV: {str(e)}") from e

    def disconnect(self) -> None:
        self._api_key = None
        self._is_connected = False
        logger.debug("Disconnected from PTV")

    def health_check(self) -> bool:
        """Whether an API key is loaded. Makes no API call."""
        return self._is_connected and self._api_key is not None

    def _fetch_csv(self, endpoint: str, state_code: str,
                   timeout: Optional[int] = None) -> str:
        """
        Fetch one state's CSV text, or "" when the state has no data.

        Args:
            endpoint: Full PTV endpoint URL
            state_code: Two-letter state code (e.g. 'PA')
            timeout: Seconds, overriding the connector's timeout

        Raises:
            AuthenticationError: On 401 responses
            RateLimitError: On 429 responses
            ConnectionError: On other HTTP errors or network failures
        """
        if not self._is_connected:
            self.connect()

        params = {"key": self._api_key, "state_code": state_code}

        try:
            resp = requests.get(
                endpoint,
                params=params,
                auth=(self._username, self._api_key),
                timeout=timeout if timeout is not None else self._timeout,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"PTV API request failed: {e}") from e

        if resp.status_code == 401:
            raise AuthenticationError(
                f"PTV authentication failed ({resp.status_code}): {resp.text}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 1))
            raise RateLimitError(
                f"PTV rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code >= 400:
            raise ConnectionError(
                f"PTV API error {resp.status_code}: {resp.text}"
            )

        # With no data for a state, the API returns a JSON error body
        # (e.g. {"errors":{"detail":"Not Found"}}) instead of CSV.
        if _NOT_FOUND_MARKER in resp.text:
            logger.debug(f"No data for state {state_code} at {endpoint}")
            return ""

        return resp.text

    def _parse_csv(self, csv_text: str) -> List[Dict[str, Any]]:
        """Parse a CSV string into a list of dicts. Returns [] for empty input."""
        if not csv_text.strip():
            return []
        reader = csv.DictReader(io.StringIO(csv_text))
        return list(reader)

    @retry_ptv_operation
    def get_shift_volunteers(self, state_code: str) -> List[Dict[str, Any]]:
        """
        Fetch volunteer signups for one state (two-letter code).

        Returns:
            List of dicts with keys: shift_id, inserted_at, date, start_time,
            end_time, timezone, locations, county, first_name, last_name,
            phone_number, email, role, source.
        """
        csv_text = self._fetch_csv(_ENDPOINT_SHIFT_VOLUNTEERS, state_code)
        rows = self._parse_csv(csv_text)
        logger.info(f"[shift_volunteers] {state_code}: {len(rows)} rows")
        return rows

    def get_all_shift_volunteers(
        self, state_codes: List[str]
    ) -> List[Dict[str, Any]]:
        """get_shift_volunteers() for several states, with a 'state' key on each row."""
        return self._collect_all(
            state_codes, self.get_shift_volunteers, label="shift_volunteers"
        )

    @retry_ptv_operation
    def get_users(self, state_code: str) -> List[Dict[str, Any]]:
        """
        Fetch all registered volunteers for one state (two-letter code).

        Returns:
            List of dicts with keys: id, email, join_date, phone_number,
            first_name, last_name, county, zip_code, source_code,
            regional_admin, shifted, training, role.
        """
        csv_text = self._fetch_csv(_ENDPOINT_USERS, state_code)
        rows = self._parse_csv(csv_text)
        logger.info(f"[users] {state_code}: {len(rows)} rows")
        return rows

    def get_all_users(self, state_codes: List[str]) -> List[Dict[str, Any]]:
        """get_users() for several states, with a 'state' key on each row."""
        return self._collect_all(state_codes, self.get_users, label="users")

    @retry_ptv_operation
    def get_state_shifts(self, state_code: str) -> List[Dict[str, Any]]:
        """
        Fetch all shifts, with fill rates, for one state (two-letter code).

        Returns:
            List of dicts with keys: id, date, start_time, end_time,
            locations_string, volunteers, filled.
        """
        csv_text = self._fetch_csv(_ENDPOINT_STATE_SHIFTS, state_code)
        rows = self._parse_csv(csv_text)
        logger.info(f"[state_shifts] {state_code}: {len(rows)} rows")
        return rows

    def get_all_state_shifts(
        self, state_codes: List[str]
    ) -> List[Dict[str, Any]]:
        """get_state_shifts() for several states, with a 'state' key on each row."""
        return self._collect_all(
            state_codes, self.get_state_shifts, label="state_shifts"
        )

    def _collect_all(
        self,
        state_codes: List[str],
        fetch_fn: Any,
        label: str,
    ) -> List[Dict[str, Any]]:
        """
        Call fetch_fn for each state, add a 'state' key, and combine the rows.

        ``label`` names the data in progress log lines.
        """
        all_rows: List[Dict[str, Any]] = []
        total = len(state_codes)
        for i, state_code in enumerate(state_codes, start=1):
            rows = fetch_fn(state_code)
            for row in rows:
                row["state"] = state_code
            all_rows.extend(rows)
            logger.info(
                f"[{label}] {i}/{total} states done — "
                f"{len(rows)} rows from {state_code}, "
                f"{len(all_rows)} total"
            )
        return all_rows
