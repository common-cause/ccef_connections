"""
Airtable webhooks connector.

Separate from ``AirtableConnector`` because that one needs pyairtable (the
``[airtable]`` extra) and this one needs only ``requests``.

**A notification is only a ping.** It carries the base id, the webhook id and a
timestamp, and no cell data. The data is in a cursor-ordered payload stream that
you then read with ``get_payloads`` or ``iter_payloads``::

    GET /v0/bases/{baseId}/webhooks/{webhookId}/payloads?cursor=N

Payloads are kept 7 days, so a receiver that was down catches up by reading on
from its stored cursor.

Three traps:

- **Registrations expire** after at most 7 days, with no error or notice: the
  consumer just goes quiet. Call ``refresh_webhook`` on a schedule, and monitor
  the ``expirationTime`` that ``list_webhooks`` returns.
- **Payloads are keyed by field ID** (``fldXXXX``), and no option returns names.
  Some third-party write-ups mention ``includeCellValuesInFieldIdsOrNames``;
  Airtable rejects it with a 422. Translate with ``get_field_map``.
- **The signing secret is returned once**, by ``create_webhook``. Store it then,
  or no notification can be verified with ``verify_mac``.

PII: an EP incident-report payload carries voter name, address and phone. Log
lines in this module carry ids, counts and field names, never a cell value.
"""

import base64
import hashlib
import hmac
import logging
from typing import Any, Dict, List, Optional

import requests

from ..core.base import BaseConnection
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

API_ROOT = "https://api.airtable.com/v0"

# Airtable's ceiling on a registration's life, for working out a refresh schedule.
MAX_EXPIRATION_DAYS = 7

# Payloads per page, which is Airtable's maximum.
PAYLOAD_PAGE = 50


def verify_mac(mac_secret_base64: str, body: bytes, header_value: str) -> bool:
    """Whether ``header_value`` is Airtable's signature over ``body``.

    A module-level function, so a receiver needs no connector and no PAT.

    Args:
        mac_secret_base64: The ``macSecretBase64`` that ``create_webhook`` returned
        body: The EXACT bytes Airtable sent. In Flask use ``request.get_data()``,
            never ``json.dumps(request.json)``: re-serializing changes whitespace
            and key order, and the signature will not match.
        header_value: The ``X-Airtable-Content-MAC`` header, ``hmac-sha256=<hex>``

    A missing argument or an undecodable secret returns False. A header with
    non-ASCII characters raises TypeError.
    """
    if not mac_secret_base64 or not header_value:
        return False
    try:
        secret = base64.b64decode(mac_secret_base64)
    except Exception:
        return False
    expected = "hmac-sha256=" + hmac.new(secret, body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, header_value)


class AirtableWebhooksConnector(BaseConnection):
    """Create, refresh, list and drain Airtable webhooks over plain REST.

    Reads a PAT from ``AIRTABLE_API_KEY_PASSWORD``. It needs the
    ``webhook:manage`` scope, plus ``schema.bases:read`` for ``list_tables`` and
    ``get_field_map``. Methods connect on first use. Nothing here is retried: a
    rate limit raises RateLimitError straight away.

    Examples:
        >>> with AirtableWebhooksConnector() as hooks:
        ...     hook = hooks.create_webhook(
        ...         "appXXX",
        ...         "https://example.org/webhook/airtable",
        ...         table_id="tblXXX",
        ...     )
        ...     # store hook["macSecretBase64"] NOW: it is never returned again
        ...     batch = hooks.get_payloads("appXXX", hook["id"], cursor=1)
    """

    def __init__(self, timeout: int = 30) -> None:
        super().__init__()
        self._session: Optional[requests.Session] = None
        self._timeout = timeout

    def connect(self) -> None:
        """Build an authenticated session.

        Makes no API call, so a bad token shows up on the first request.

        Raises:
            CredentialError: If the token is missing
        """
        try:
            token = self._credential_manager.get_airtable_key()
        except CredentialError:
            logger.error("Airtable webhooks: missing AIRTABLE_API_KEY credential")
            raise
        session = requests.Session()
        session.headers.update(
            {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        )
        self._session = session
        self._is_connected = True
        logger.info("Airtable webhooks connector ready")

    def disconnect(self) -> None:
        if self._session is not None:
            self._session.close()
        self._session = None
        self._is_connected = False

    def health_check(self) -> bool:
        return self._is_connected and self._session is not None

    def _request(self, method: str, path: str, **kwargs: Any) -> Dict[str, Any]:
        """One API call, with Airtable's error codes mapped to ours.

        Raises:
            AuthenticationError: 401, or 403. Airtable returns the same 403 for a
                token missing the base, a token missing a scope, and a base id
                that does not exist.
            RateLimitError: 429
            ConnectionError: Any other error status. Network failures are not
                mapped and raise the ``requests`` exception.
        """
        if not self._is_connected or self._session is None:
            self.connect()
        assert self._session is not None

        response = self._session.request(
            method, f"{API_ROOT}{path}", timeout=self._timeout, **kwargs
        )

        if response.status_code == 401:
            raise AuthenticationError("Airtable rejected the PAT (401)")
        if response.status_code == 403:
            raise AuthenticationError(
                f"Airtable 403 on {method} {path}. A PAT is scoped per base AND "
                "per scope: check the base is on the token's access list, that "
                "the token carries webhook:manage, and that the base id is right "
                "— all three return this same error."
            )
        if response.status_code == 429:
            raise RateLimitError("Airtable rate limit (429)")
        if response.status_code >= 400:
            # The body says what went wrong, and it holds no cell data.
            raise ConnectionError(
                f"Airtable {response.status_code} on {method} {path}: "
                f"{response.text[:400]}"
            )
        if not response.content:
            return {}
        return response.json()

    def list_tables(self, base_id: str) -> List[Dict[str, Any]]:
        """Every table in a base: ``id``, ``name``, ``fields`` and more.

        Use it to find the table ID that scopes a webhook. It needs
        ``schema.bases:read`` on the PAT, so a token that can create a webhook
        can still fail here.
        """
        return self._request("GET", f"/meta/bases/{base_id}/tables").get("tables", [])

    def get_field_map(self, base_id: str, table_id: str) -> Dict[str, str]:
        """``{field_id: field_name}`` for one table, or {} if it isn't in the base.

        Payload cells are keyed by field ID, so every consumer needs this map.
        Refresh it on a schedule: when a field is renamed or added, a stale map
        gives the old name or no match, and no error.
        """
        for table in self.list_tables(base_id):
            if table.get("id") == table_id:
                return {
                    field["id"]: field["name"]
                    for field in table.get("fields", [])
                    if field.get("id") and field.get("name")
                }
        return {}

    def list_webhooks(self, base_id: str) -> List[Dict[str, Any]]:
        """Every webhook registered on a base.

        Each row carries ``id``, ``notificationUrl``, ``expirationTime``,
        ``isHookEnabled`` and ``cursorForNextPayload``, but not
        ``macSecretBase64``.

        Check ``lastSuccessfulNotificationResult`` on a schedule too: a hook that
        Airtable is failing to deliver to otherwise looks like a quiet base.
        """
        return self._request("GET", f"/bases/{base_id}/webhooks").get("webhooks", [])

    def create_webhook(
        self,
        base_id: str,
        notification_url: str,
        table_id: Optional[str] = None,
        data_types: Optional[List[str]] = None,
        include_previous_values: bool = False,
    ) -> Dict[str, Any]:
        """Register a webhook and return Airtable's response.

        Store ``macSecretBase64`` from the response in the same step. Airtable
        never returns it again, and without it no notification can be verified;
        the only fix is to delete the webhook and make a new one.

        Args:
            base_id: The base to watch
            notification_url: Where Airtable sends its pings
            table_id: Watch only this table. When None, a change in any table of
                the base pings.
            data_types: Airtable's ``dataTypes`` filter; defaults to
                ``["tableData"]``
            include_previous_values: Also put each cell's old value in payloads

        Airtable's ``includes`` accepts only ``includePreviousCellValues`` and
        ``includePreviousFieldDefinitions`` and rejects anything else with a 422,
        so test a new option against the live API before adding it here.
        """
        options: Dict[str, Any] = {
            "filters": {"dataTypes": data_types or ["tableData"]},
            "includes": {"includePreviousCellValues": include_previous_values},
        }
        if table_id:
            options["filters"]["recordChangeScope"] = table_id

        payload = {
            "notificationUrl": notification_url,
            "specification": {"options": options},
        }
        result = self._request("POST", f"/bases/{base_id}/webhooks", json=payload)
        logger.info(
            "Created Airtable webhook %s on base %s (table=%s)",
            result.get("id"), base_id, table_id or "<all>",
        )
        return result

    def refresh_webhook(self, base_id: str, webhook_id: str) -> Dict[str, Any]:
        """Reset a registration's expiry clock, returning the new expiry.

        Run this on a schedule well inside the 7-day limit. Airtable gives no
        warning before a webhook expires.
        """
        return self._request(
            "POST", f"/bases/{base_id}/webhooks/{webhook_id}/refresh"
        )

    def delete_webhook(self, base_id: str, webhook_id: str) -> None:
        self._request("DELETE", f"/bases/{base_id}/webhooks/{webhook_id}")
        logger.info("Deleted Airtable webhook %s on base %s", webhook_id, base_id)

    def get_payloads(
        self,
        base_id: str,
        webhook_id: str,
        cursor: Optional[int] = None,
        limit: int = PAYLOAD_PAGE,
    ) -> Dict[str, Any]:
        """One page of the payload stream.

        Args:
            base_id: The base ID
            webhook_id: The webhook ID
            cursor: Where to read from. None starts at the oldest payload
                Airtable still holds, which replays up to 7 days, so pass the
                stored cursor once you have one.
            limit: Payloads per page, at most 50

        Returns:
            ``{"payloads": [...], "cursor": <next>, "mightHaveMore": bool}``.
            Persist ``cursor``: it is where to read from next. Loop on
            ``mightHaveMore``, not on an empty ``payloads``, because Airtable can
            return an empty page with more behind it. ``iter_payloads`` does this.
        """
        params: Dict[str, Any] = {"limit": limit}
        if cursor is not None:
            params["cursor"] = cursor
        return self._request(
            "GET", f"/bases/{base_id}/webhooks/{webhook_id}/payloads", params=params
        )

    def iter_payloads(
        self,
        base_id: str,
        webhook_id: str,
        cursor: Optional[int] = None,
        max_pages: int = 200,
    ):
        """Yield ``(payload, cursor)`` from ``cursor`` to the end of the stream.

        The yielded cursor is the start of the NEXT PAGE, and is the same for
        every payload in a page. Persist it only once the whole page is handled
        (when the cursor changes, or the loop ends). Persisting it earlier and
        then crashing skips the rest of the page. Reading a page twice is safe if
        rows are upserted by record id.

        ``max_pages`` stops a stream that never ends. Reaching it logs a warning
        and ends the loop normally, with payloads still unread.
        """
        pages = 0
        while pages < max_pages:
            batch = self.get_payloads(base_id, webhook_id, cursor=cursor)
            next_cursor = batch.get("cursor")
            for payload in batch.get("payloads", []):
                yield payload, next_cursor
            cursor = next_cursor
            pages += 1
            if not batch.get("mightHaveMore"):
                return
        logger.warning(
            "Stopped draining base %s webhook %s at the %d-page bound; "
            "more payloads remain",
            base_id, webhook_id, max_pages,
        )
