"""
Stripe connector: read access to charges, refunds, disputes, payouts and balance
transactions.

Uses the requests library, not the `stripe` SDK, so it needs only the base install.

⚠ **`fee` and `net` are on balance transactions, not on charges.** To reconcile
against a bank statement, use :meth:`StripeConnector.list_balance_transactions`. A
charge gives only the gross; the balance transaction also says what Stripe kept and
what actually moved.
"""

import logging
from datetime import date, datetime, timezone
from typing import Any, Dict, Iterable, List, Optional, Union

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_stripe_operation
from ..exceptions import AuthenticationError, ConnectionError, RateLimitError

logger = logging.getLogger(__name__)

STRIPE_API_BASE = "https://api.stripe.com/v1"

# Stripe caps `limit` at 100 for every list endpoint.
STRIPE_MAX_LIMIT = 100

# The account name given to a single bare key. With one key configured, callers can
# omit `account=`.
DEFAULT_ACCOUNT = "default"

TimeLike = Union[int, float, date, datetime]


def _to_unix(value: TimeLike, *, end_of_day: bool = False) -> int:
    """A Stripe `created` filter value (unix seconds) from a datetime, date, or timestamp.

    ⚠ **A bare `date` means that day in UTC**, the clock Stripe stamps `created` in.
    A local-midnight datetime used as a day boundary shifts the window by the UTC
    offset, so pass a `date` instead.

    Args:
        value: unix seconds, a `date`, or a `datetime` (naive is assumed UTC)
        end_of_day: for a `date`, use 23:59:59 instead of 00:00:00, so that
            `created[lte]` includes the whole day
    """
    if isinstance(value, (int, float)):
        return int(value)
    if isinstance(value, datetime):
        dt = value if value.tzinfo else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    if isinstance(value, date):
        t = (23, 59, 59) if end_of_day else (0, 0, 0)
        return int(datetime(value.year, value.month, value.day, *t,
                           tzinfo=timezone.utc).timestamp())
    raise TypeError(f"Cannot convert {type(value).__name__} to a Stripe timestamp")


class StripeConnector(BaseConnection):
    """
    Stripe connector for reconciliation-grade read access.

    **Several accounts at once.** A Stripe API key belongs to one account, and CCEF
    has several (C3/Action Network, C4 main, the online stores). One connector holds
    a key for each, and every read takes ``account=``. You can omit it only when one
    account is configured; otherwise the call raises ValueError.

    **Credentials: one variable per Stripe account**::

        STRIPE_C3_CREDENTIALS_PASSWORD={"api_name":"stripeclaudec3","key":"rk_live_..."}
        STRIPE_C4_CREDENTIALS_PASSWORD={"api_name":"stripeclaudec4","key":"rk_live_..."}

    The account name comes from the variable: ``STRIPE_C3_...`` -> ``"c3"``,
    ``STRIPE_STORE_TX_...`` -> ``"store_tx"``. A combined map, or a single bare key
    registered as ``"default"``, also works; see
    :meth:`CredentialManager.get_stripe_accounts`.

    **Use restricted keys (`rk_...`)** with read permission on Charges, Refunds,
    Disputes, Payouts and Balance transactions. A 403 means the key is good but lacks
    a permission, which can only be granted in the Stripe dashboard. A 401 means the
    key itself is bad. Both raise AuthenticationError, with ``status_code`` set.

    List methods return newest first, as Stripe does, except where noted.

    Examples:
        >>> connector = StripeConnector()
        >>> connector.connect()
        >>> connector.accounts
        ['c3', 'c4']
        >>> charges = connector.list_charges(
        ...     start=date(2026, 8, 8), end=date(2026, 8, 15), account="c3"
        ... )
    """

    def __init__(self, api_version: Optional[str] = None) -> None:
        """
        Args:
            api_version: Stripe API version to pin (e.g. "2024-06-20"). None uses
                the account's default, so a version bump in the Stripe dashboard can
                change this connector's output. Pin one for scheduled jobs, but
                check that it exists: Stripe rejects an unknown version.
        """
        super().__init__()
        self._keys: Dict[str, str] = {}
        self._api_names: Dict[str, str] = {}
        self._scope_limited: set = set()
        self._api_version = api_version

    def connect(self) -> None:
        """
        Load the configured Stripe keys and check every one against the API.

        A key that authenticates but cannot read ``/account`` (403) is logged as a
        warning and kept.

        Raises:
            CredentialError: If no Stripe credential is set, or one is invalid
            AuthenticationError: If Stripe rejects any configured key (401)
            ConnectionError: If the API is unreachable
        """
        records = self._credential_manager.get_stripe_accounts()
        self._keys = {n: r["key"] for n, r in records.items()}
        self._api_names = {n: r.get("api_name", "") for n, r in records.items()}
        self._scope_limited = set()
        for name in sorted(self._keys):
            try:
                info = self._request("GET", "/account", account=name)
                logger.info(
                    "Stripe account %r verified: stripe_id=%s api_name=%s live_key=%s",
                    name, info.get("id"), self._api_names.get(name) or "(unnamed)",
                    self._is_live(name),
                )
            except AuthenticationError as e:
                # A 403 proves the key authenticated; restricted keys routinely
                # lack `/account`. A 401 is a bad key and still raises.
                if getattr(e, "status_code", None) != 403:
                    raise
                self._scope_limited.add(name)
                logger.warning(
                    "Stripe account %r: key authenticated but cannot read /account "
                    "(no permission). Connected anyway — grant 'Account' read in the "
                    "Stripe dashboard if you want identity checks. api_name=%s",
                    name, self._api_names.get(name) or "(unnamed)",
                )
        self._is_connected = True
        logger.info("Successfully connected to Stripe (%d account(s))", len(self._keys))

    def disconnect(self) -> None:
        """Forget the loaded keys."""
        self._keys = {}
        self._api_names = {}
        self._scope_limited = set()
        self._is_connected = False
        logger.debug("Disconnected from Stripe")

    def health_check(self) -> bool:
        """Return True if connected and every configured account still answers."""
        if not self._is_connected or not self._keys:
            return False
        for name in self._keys:
            try:
                self._request("GET", "/account", account=name)
            except AuthenticationError as e:
                # As in connect(): a 403 still means the key authenticated.
                if getattr(e, "status_code", None) != 403:
                    return False
            except Exception:
                return False
        return True

    @property
    def accounts(self) -> List[str]:
        """The configured account names, sorted."""
        return sorted(self._keys)

    def api_name(self, account: Optional[str] = None) -> str:
        """
        The `api_name` stored with this account's key, or "".

        It should match the name the key is listed under in the Stripe dashboard.
        """
        if account is None and len(self._api_names) == 1:
            return next(iter(self._api_names.values()))
        return self._api_names.get(account or "", "")

    def _is_live(self, account: Optional[str] = None) -> bool:
        """Whether this account's key is a live-mode key, read off its prefix."""
        return "_live_" in self._key_for(account)

    def _key_for(self, account: Optional[str]) -> str:
        """
        Resolve an account name to its key.

        With several accounts configured, a missing `account=` raises ValueError.
        Picking one silently could reconcile the wrong entity's data.
        """
        if not self._keys:
            self.connect()
        if account is None:
            if len(self._keys) == 1:
                return next(iter(self._keys.values()))
            raise ValueError(
                f"account= is required: {len(self._keys)} Stripe accounts are "
                f"configured ({', '.join(self.accounts)}). Pass one explicitly."
            )
        try:
            return self._keys[account]
        except KeyError:
            raise ValueError(
                f"Unknown Stripe account {account!r}. Configured: "
                f"{', '.join(self.accounts) or '(none)'}"
            ) from None

    @retry_stripe_operation
    def get_account(self, account: Optional[str] = None) -> Dict[str, Any]:
        """
        Retrieve the Stripe Account object a key belongs to.

        Its `id` is the authoritative answer to "which of our accounts is this key
        for?". A restricted key may lack permission for this and get a 403.

        Examples:
            >>> connector.get_account("c3")["id"]
            'acct_1BWFYb...'
        """
        return self._request("GET", "/account", account=account)

    def _headers(self, account: Optional[str]) -> Dict[str, str]:
        headers = {
            "Authorization": f"Bearer {self._key_for(account)}",
            "Content-Type": "application/x-www-form-urlencoded",
        }
        if self._api_version:
            headers["Stripe-Version"] = self._api_version
        return headers

    def _request(
        self,
        method: str,
        path: str,
        account: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Make one Stripe API request.

        Raises:
            AuthenticationError: 401, or 403 for a missing restricted-key permission
            RateLimitError: 429
            ConnectionError: any other error status, or an unreachable API
        """
        url = f"{STRIPE_API_BASE}{path}"
        try:
            resp = requests.request(
                method, url, headers=self._headers(account),
                params=params, timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Stripe API request failed: {e}") from e

        if resp.status_code == 401:
            err = AuthenticationError(
                f"Stripe rejected the key for account "
                f"{account or DEFAULT_ACCOUNT!r}. A key truncated on paste looks "
                f"identical to a revoked one here — check its full length in the "
                f"Stripe dashboard."
            )
            err.status_code = 401
            raise err
        if resp.status_code == 403:
            # The key is good but lacks a permission. connect() reads `status_code`
            # to tell this from a 401.
            err = AuthenticationError(
                f"Stripe refused {method} {path} for account "
                f"{account or DEFAULT_ACCOUNT!r} (403). A restricted key needs a "
                f"read permission for this resource; grant it in the Stripe "
                f"dashboard under the key's permissions. Detail: {resp.text[:300]}"
            )
            err.status_code = 403
            raise err
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 5))
            raise RateLimitError(
                f"Stripe rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )
        if resp.status_code >= 400:
            raise ConnectionError(
                f"Stripe API error {resp.status_code} on {method} {path}: "
                f"{resp.text[:500]}"
            )
        return resp.json()

    @retry_stripe_operation
    def _page(self, path: str, account: Optional[str],
              params: Dict[str, Any]) -> Dict[str, Any]:
        """One page of a list endpoint, retried on rate limit."""
        return self._request("GET", path, account=account, params=params)

    def _paginate(
        self,
        path: str,
        account: Optional[str] = None,
        params: Optional[Dict[str, Any]] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Collect every page of a Stripe list endpoint, newest record first.

        Pages follow a cursor (``starting_after`` the last id seen). Only
        ``has_more`` says whether to continue; a short page does not mean the end.

        Args:
            path: API path, e.g. "/charges"
            account: Configured account name
            params: Filters to pass through
            limit: Return at most this many records (None = all)
        """
        out: List[Dict[str, Any]] = []
        page_params = dict(params or {})
        page_params["limit"] = min(STRIPE_MAX_LIMIT, limit or STRIPE_MAX_LIMIT)

        while True:
            data = self._page(path, account, dict(page_params))
            batch = data.get("data", [])
            out.extend(batch)

            if limit is not None and len(out) >= limit:
                return out[:limit]
            if not data.get("has_more") or not batch:
                return out
            page_params["starting_after"] = batch[-1]["id"]

    @staticmethod
    def _window(
        start: Optional[TimeLike], end: Optional[TimeLike],
        params: Dict[str, Any],
    ) -> Dict[str, Any]:
        """Add Stripe's `created[gte]` / `created[lte]` filters to `params`."""
        if start is not None:
            params["created[gte]"] = _to_unix(start)
        if end is not None:
            params["created[lte]"] = _to_unix(end, end_of_day=True)
        return params

    def list_balance_transactions(
        self,
        start: Optional[TimeLike] = None,
        end: Optional[TimeLike] = None,
        account: Optional[str] = None,
        types: Optional[Iterable[str]] = None,
        payout: Optional[str] = None,
        expand_source: bool = False,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Balance transactions: **the endpoint to reconcile against a bank statement.**

        Each record carries ``amount``, ``fee``, ``net`` and ``fee_details``. Charges
        have no fee, and they leave out payouts, platform fees and adjustments.

        Args:
            start: Earliest `created` (inclusive)
            end: Latest `created` (inclusive; a bare `date` covers the whole day)
            account: Configured account name
            types: Restrict to Stripe types, e.g. ``("charge", "refund",
                "payout", "stripe_fee", "adjustment")``. Stripe filters on one
                type per request, so this makes one pass per type and merges them.
            payout: Only transactions in this payout id. This itemises a single
                bank deposit.
            expand_source: Include the underlying charge/refund object, which is how
                you reach a donor email. Needs no extra requests.
            limit: Return at most this many records

        Returns:
            Balance transaction objects: newest first, or **oldest first when
            ``types`` is given**

        Examples:
            >>> # everything that settled in one bank deposit
            >>> connector.list_balance_transactions(payout="po_1Abc", account="c3")
        """
        base: Dict[str, Any] = {}
        if payout:
            base["payout"] = payout
        if expand_source:
            base["expand[]"] = "data.source"
        self._window(start, end, base)

        if not types:
            return self._paginate("/balance_transactions", account, base, limit)

        merged: List[Dict[str, Any]] = []
        seen: set = set()
        for t in types:
            for row in self._paginate(
                "/balance_transactions", account, {**base, "type": t}, limit
            ):
                if row["id"] not in seen:
                    seen.add(row["id"])
                    merged.append(row)
        merged.sort(key=lambda r: r.get("created", 0))
        return merged[:limit] if limit is not None else merged

    def list_charges(
        self,
        start: Optional[TimeLike] = None,
        end: Optional[TimeLike] = None,
        account: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Charges in a window: the donation side, for "did this reach the CRM?".

        ⚠ Carries **no fee**. Use :meth:`list_balance_transactions` for anything that
        has to match a bank figure.

        ⚠ Includes **failed and uncaptured** charges. Keep only those with
        ``c["paid"] and c["status"] == "succeeded"`` before calling one a donation,
        or a declined card looks like a missing gift.

        Args:
            start: Earliest `created` (inclusive)
            end: Latest `created` (inclusive; a bare `date` covers the whole day)
            account: Configured account name
            limit: Return at most this many records
        """
        return self._paginate("/charges", account, self._window(start, end, {}), limit)

    def list_refunds(
        self,
        start: Optional[TimeLike] = None,
        end: Optional[TimeLike] = None,
        account: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Refunds in a window. Each carries ``charge``, the id being refunded.

        Arguments are the same as for :meth:`list_charges`.
        """
        return self._paginate("/refunds", account, self._window(start, end, {}), limit)

    def list_disputes(
        self,
        start: Optional[TimeLike] = None,
        end: Optional[TimeLike] = None,
        account: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Disputes (chargebacks) in a window.

        ⚠ **A dispute's `amount` is the donation clawed back; Stripe's dispute fee is
        separate.** Reverse only `amount` in the CRM. The fee is on the matching
        balance transaction.

        Arguments are the same as for :meth:`list_charges`.
        """
        return self._paginate("/disputes", account, self._window(start, end, {}), limit)

    def list_payouts(
        self,
        start: Optional[TimeLike] = None,
        end: Optional[TimeLike] = None,
        account: Optional[str] = None,
        limit: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Payouts: money Stripe moved to the bank.

        ⚠ **Charges do not sum to a payout.** Fees, refunds and any balance carried
        over from before the window are in the payout and not in the charges. To
        explain a bank line, find its payout here, then itemise it with
        ``list_balance_transactions(payout=<id>)``.

        ⚠ `created`, which the window filters on, is when Stripe *initiated* the
        payout. ``arrival_date`` is when the bank gets it: match bank statements on
        that.

        Arguments are the same as for :meth:`list_charges`.
        """
        return self._paginate("/payouts", account, self._window(start, end, {}), limit)
