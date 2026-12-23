"""
Tatango (MomoGood) connector: SMS lists over the Messaging API v2.

Covers subscribers (add / read / update / soft opt-out), per-list custom fields
and per-list webhook registrations. Full API notes are in the tatango-sync
project, ``docs/tatango_api.md``. What a caller must know:

- **A refused add still returns HTTP 201.** The refusal is only in the
  response body's ``status`` string. See :meth:`TatangoConnector.add_subscriber`,
  which also covers the double opt-in that is on by default.
- ``DELETE`` is a **soft** opt-out, and it fires the ``unsubscribe`` webhook
  exactly as a real STOP does. See :meth:`TatangoConnector.delete_subscriber`.
- REST timestamps come back with inconsistent UTC offsets, but each one names the
  right instant. Parse them *with* the offset; never strip it.
- A WAF answers 403 with an HTML block page when a request body contains a
  threat-listed hostname (seen with ``webhook.site``). That 403 is about the body,
  not the credentials.
- The rate limit is unpublished, so the connector spaces its requests by
  ``min_request_interval``.

There is no bulk export here: Tatango exports only through the in-app Report
Builder, which has no API.
"""

import logging
import time
from typing import Any, Dict, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_tatango_operation
from ..exceptions import (
    AuthenticationError,
    ConfigurationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

TATANGO_API_BASE = "https://app.tatango.com/api/v2"


class TatangoConnector(BaseConnection):
    """
    Tatango (MomoGood) connector for SMS list operations.

    Uses HTTP Basic auth: the username is the Tatango **login email**
    (``TATANGO_LOGIN_EMAIL_PASSWORD``) and the password is the API key
    (``TATANGO_API_KEY_PASSWORD``).

    Every operation is on one list. Pass ``default_list_id`` at construction
    (Common Cause has a single production list) or ``list_id`` per call, which
    wins. With neither, the call raises ConfigurationError.

    ``phone_number`` is always a bare 10-digit number with no country code.

    Examples:
        >>> connector = TatangoConnector(default_list_id="1061380")
        >>> connector.connect()
        >>> connector.add_subscriber(
        ...     "3125550123",
        ...     first_name="Jane",
        ...     bypass_opt_in_process=True,
        ...     bypass_opt_in_response=True,
        ... )
    """

    def __init__(
        self,
        default_list_id: Optional[str] = None,
        min_request_interval: float = 3.0,
    ) -> None:
        """
        Args:
            default_list_id: List used when a method's ``list_id`` is omitted
            min_request_interval: Minimum seconds between requests. The default
                rate has run clean; don't lower it without a rate limit confirmed
                by the vendor.
        """
        super().__init__()
        self._login_email: Optional[str] = None
        self._api_key: Optional[str] = None
        self._default_list_id: Optional[str] = (
            str(default_list_id) if default_list_id is not None else None
        )
        self._min_request_interval = min_request_interval
        self._last_request_at: Optional[float] = None

    def connect(self) -> None:
        """
        Load the credentials. Makes no API call, so a bad key is not detected here.

        Raises:
            CredentialError: If the Tatango credentials are missing or malformed
            ConnectionError: If credential loading fails for any other reason
        """
        try:
            creds = self._credential_manager.get_tatango_credentials()
            self._login_email = creds["email"]
            self._api_key = creds["api_key"]
            self._is_connected = True
            logger.info("Successfully connected to Tatango")
        except CredentialError:
            # Not wrapped: CredentialError and ConnectionError are siblings, so
            # wrapping would hide it from `except CredentialError`.
            logger.error("Failed to connect to Tatango: credentials missing")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Tatango: {str(e)}")
            raise ConnectionError(f"Failed to connect to Tatango: {str(e)}") from e

    def disconnect(self) -> None:
        """Clear the credentials from memory."""
        self._login_email = None
        self._api_key = None
        self._is_connected = False
        logger.debug("Disconnected from Tatango")

    def health_check(self) -> bool:
        """Return True if connected and a read of the default list (or of all lists) works."""
        if not self._is_connected or not self._api_key:
            return False
        try:
            if self._default_list_id:
                self._request("GET", f"/lists/{self._default_list_id}")
            else:
                self._request("GET", "/lists")
            return True
        except Exception:
            return False

    def _resolve_list_id(self, list_id: Optional[str]) -> str:
        """Return the per-call list id, else the default; raise ConfigurationError if neither."""
        effective = str(list_id) if list_id is not None else self._default_list_id
        if not effective:
            raise ConfigurationError(
                "No Tatango list id: pass list_id or construct the connector "
                "with default_list_id"
            )
        return effective

    def _throttle(self) -> None:
        """Sleep as needed to keep requests min_request_interval seconds apart."""
        if self._last_request_at is not None and self._min_request_interval > 0:
            elapsed = time.monotonic() - self._last_request_at
            wait = self._min_request_interval - elapsed
            if wait > 0:
                logger.debug(f"Tatango pacing: sleeping {wait:.2f}s")
                time.sleep(wait)
        self._last_request_at = time.monotonic()

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Send one paced request, connecting first if needed.

        Args:
            method: HTTP method (GET, POST, PUT, DELETE)
            path: API path relative to /api/v2 (e.g. '/lists/123/subscribers')
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None for 204 No Content

        Raises:
            AuthenticationError: On 401 responses
            RateLimitError: On 429 responses
            ConnectionError: On other HTTP errors (including WAF 403 body
                blocks), network failures, or non-JSON 2xx responses
        """
        if not self._is_connected and not self._api_key:
            self.connect()

        url = f"{TATANGO_API_BASE}{path}"
        self._throttle()

        try:
            resp = requests.request(
                method,
                url,
                auth=(self._login_email or "", self._api_key or ""),
                headers={"Accept": "application/json", "Content-Type": "application/json"},
                params=params,
                json=json_body,
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Tatango API request failed: {e}") from e

        if resp.status_code == 401:
            raise AuthenticationError(
                f"Tatango authentication failed ({resp.status_code}): {resp.text}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 3))
            raise RateLimitError(
                f"Tatango rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code == 204:
            return None

        if resp.status_code >= 400:
            raise ConnectionError(f"Tatango API error {resp.status_code}: {resp.text}")

        try:
            return resp.json()
        except ValueError as e:
            raise ConnectionError(
                f"Tatango API returned non-JSON response ({resp.status_code}): "
                f"{resp.text[:500]}"
            ) from e

    @retry_tatango_operation
    def list_lists(self, **params: Any) -> Dict[str, Any]:
        """
        Get the account's lists: one page, as the raw response body.

        The pagination shape is unverified. Pass paging query parameters
        through ``params``.
        """
        result = self._request("GET", "/lists", params=params or None)
        return result or {}

    @retry_tatango_operation
    def get_list(self, list_id: Optional[str] = None) -> Dict[str, Any]:
        """
        Get a list's configuration.

        Useful fields: ``opt_in_type`` (``single``/``double``) and ``counts``.
        """
        effective = self._resolve_list_id(list_id)
        result = self._request("GET", f"/lists/{effective}")
        return result or {}

    @retry_tatango_operation
    def list_subscribers(
        self, list_id: Optional[str] = None, **params: Any
    ) -> Dict[str, Any]:
        """
        Get a list's subscribers: one page, as the raw response body.

        The pagination shape is unverified, so further pages are not followed.
        Pass paging query parameters through ``params``.
        """
        effective = self._resolve_list_id(list_id)
        result = self._request(
            "GET", f"/lists/{effective}/subscribers", params=params or None
        )
        return result or {}

    @retry_tatango_operation
    def get_subscriber(
        self, phone_number: str, list_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Get a subscriber by phone number.

        An opted-out subscriber still returns 200, with ``opted_out_at`` set.
        ``optin_in_progress`` means a double opt-in is pending; ``opt_in_method``
        and ``api_source`` are also useful. ``subscribed_at`` is the *first*
        subscribe time: it does not change on opt-out and re-subscribe.
        """
        effective = self._resolve_list_id(list_id)
        result = self._request("GET", f"/lists/{effective}/subscribers/{phone_number}")
        return result or {}

    @retry_tatango_operation
    def add_subscriber(
        self,
        phone_number: str,
        first_name: Optional[str] = None,
        last_name: Optional[str] = None,
        email: Optional[str] = None,
        zip_code: Optional[str] = None,
        custom_fields: Optional[Dict[str, Any]] = None,
        bypass_opt_in_process: bool = False,
        bypass_opt_in_response: bool = False,
        list_id: Optional[str] = None,
        **extra_fields: Any,
    ) -> Dict[str, Any]:
        """
        Add (opt in) a subscriber to a list.

        By default this is DOUBLE opt-in, even on a single-opt-in list: the add
        lands with ``optin_in_progress: true`` and Tatango texts a confirmation
        that the person must answer ``YES``. The bypass flags change that:

        - ``bypass_opt_in_process=True, bypass_opt_in_response=True``:
          subscribed immediately, and no text is sent.
        - ``bypass_opt_in_process=True, bypass_opt_in_response=False``:
          subscribed immediately, and the list's response message (the welcome
          text, worded in the list's settings) is sent.

        ⚠️ **A refused add still returns HTTP 201**, for example during the
        ~48 h re-subscribe "security timeout" after any opt-out. Check the
        returned ``status`` string, or re-GET the subscriber and check
        ``optin_in_progress``, before treating the add as done.

        Args:
            phone_number: Bare 10-digit phone (no country code)
            first_name: First name
            last_name: Last name
            email: Email address
            zip_code: ZIP code
            custom_fields: Values keyed by field key, coerced to the field's
                declared type. The field must already exist on the list (see
                :meth:`create_custom_field`).
            bypass_opt_in_process: Skip the double-opt-in confirmation
            bypass_opt_in_response: Suppress the response message. Ignored
                unless ``bypass_opt_in_process`` is True.
            list_id: List id (falls back to default_list_id)
            **extra_fields: Additional subscriber fields (e.g. tags)

        Returns:
            Response dict; inspect its ``status`` string
        """
        effective = self._resolve_list_id(list_id)

        subscriber: Dict[str, Any] = {"phone_number": phone_number}
        if first_name:
            subscriber["first_name"] = first_name
        if last_name:
            subscriber["last_name"] = last_name
        if email:
            subscriber["email"] = email
        if zip_code:
            subscriber["zip_code"] = zip_code
        if bypass_opt_in_process:
            subscriber["bypass_opt_in_process"] = True
            subscriber["bypass_opt_in_response"] = bypass_opt_in_response
        if custom_fields:
            subscriber.update(custom_fields)
        subscriber.update(extra_fields)

        result = self._request(
            "POST",
            f"/lists/{effective}/subscribers",
            json_body={"subscriber": subscriber},
        )
        return result or {}

    @retry_tatango_operation
    def update_subscriber(
        self,
        phone_number: str,
        fields: Dict[str, Any],
        list_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Update a subscriber in place. Fields you omit are left unchanged.

        Tags are *added* to the existing ones, per Tatango's docs. Datetime
        custom fields accept a plain ISO date (``"2026-07-15"``) and store it as
        midnight UTC.

        Args:
            phone_number: Bare 10-digit phone (no country code)
            fields: Fields and custom-field values to update
            list_id: List id (falls back to default_list_id)

        Returns:
            Updated subscriber response dict
        """
        effective = self._resolve_list_id(list_id)
        body = {"subscriber": {"phone_number": phone_number, **fields}}
        result = self._request(
            "PUT", f"/lists/{effective}/subscribers/{phone_number}", json_body=body
        )
        return result or {}

    @retry_tatango_operation
    def delete_subscriber(
        self, phone_number: str, list_id: Optional[str] = None
    ) -> Dict[str, Any]:
        """
        Unsubscribe (soft opt-out) a subscriber.

        The record is kept with ``opted_out_at`` set, and a later GET returns
        200, not 404. Two consequences for the caller:

        - **The** ``unsubscribe`` **webhook fires**, with a payload identical
          to a real STOP. If you consume that webhook, log this write *before*
          calling so that you can recognise the echo.
        - **A ~48 h re-subscribe cooldown starts.** A re-add inside it is refused
          with an HTTP 201 (see :meth:`add_subscriber`).

        Returns:
            Response dict (observed ``status``: "successfully unsubscribed")
        """
        effective = self._resolve_list_id(list_id)
        result = self._request(
            "DELETE", f"/lists/{effective}/subscribers/{phone_number}"
        )
        return result or {}

    @retry_tatango_operation
    def list_custom_fields(self, list_id: Optional[str] = None) -> Dict[str, Any]:
        """Get a list's custom-field definitions, as the raw response body."""
        effective = self._resolve_list_id(list_id)
        result = self._request("GET", f"/lists/{effective}/custom_fields")
        return result or {}

    @retry_tatango_operation
    def create_custom_field(
        self,
        key: str,
        label: str,
        content_type: str,
        max_length: int = 100,
        list_id: Optional[str] = None,
        **extra_fields: Any,
    ) -> Dict[str, Any]:
        """
        Create a custom field on a list.

        Tatango's docs are wrong twice here: the path is the plural
        ``/custom_fields`` (the documented singular one 404s), and
        ``max_length`` is required, not optional (omitting it gives a 422).

        Args:
            key: Field key, used to write values on subscribers
            label: Display label
            content_type: One of 'text', 'datetime', 'number'
            max_length: Max characters; must be > 0
            list_id: List id (falls back to default_list_id)
            **extra_fields: Additional field attributes (merge tag, etc.)

        Returns:
            Created custom-field response dict
        """
        effective = self._resolve_list_id(list_id)
        body = {
            "custom_field": {
                "key": key,
                "label": label,
                "content_type": content_type,
                "max_length": max_length,
                **extra_fields,
            }
        }
        result = self._request(
            "POST", f"/lists/{effective}/custom_fields", json_body=body
        )
        return result or {}

    @retry_tatango_operation
    def list_webhooks(self, list_id: Optional[str] = None) -> Dict[str, Any]:
        """List a list's webhook registrations, as the raw response body."""
        effective = self._resolve_list_id(list_id)
        result = self._request("GET", f"/lists/{effective}/webhooks")
        return result or {}

    @retry_tatango_operation
    def create_webhook(
        self,
        callback_url: str,
        subscribe: bool = True,
        unsubscribe: bool = True,
        message_sent: bool = False,
        cleaned: bool = True,
        reply_received: bool = False,
        list_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Register a webhook on a list. All five event types can be set here.

        For the receiver: deliveries carry no signature header, so rely on a
        secret in the URL and an IP allowlist. Tatango retries a failed delivery
        10 times, and can deliver twice even on success, so dedupe on ``opt_id``.

        Args:
            callback_url: Receiver URL (put a secret in the path or query)
            subscribe: Fire on subscribes (on *confirmation*, not a pending add)
            unsubscribe: Fire on unsubscribes, including :meth:`delete_subscriber`
            message_sent: Fire on mass-message sends
            cleaned: Fire when a carrier cleans a number (treat as an opt-out)
            reply_received: Fire on replies to mass messages
            list_id: List id (falls back to default_list_id)

        Returns:
            Created webhook response dict; keep its id to delete it later
        """
        effective = self._resolve_list_id(list_id)
        body = {
            "webhook": {
                "callback_url": callback_url,
                "subscribe": subscribe,
                "unsubscribe": unsubscribe,
                "message_sent": message_sent,
                "cleaned": cleaned,
                "reply_received": reply_received,
            }
        }
        result = self._request(
            "POST", f"/lists/{effective}/webhooks", json_body=body
        )
        return result or {}

    @retry_tatango_operation
    def delete_webhook(
        self, webhook_id: str, list_id: Optional[str] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Delete a webhook registration.

        Args:
            webhook_id: Webhook id (from create/list responses)
            list_id: List id (falls back to default_list_id)

        Returns:
            Response dict, or None on 204
        """
        effective = self._resolve_list_id(list_id)
        return self._request("DELETE", f"/lists/{effective}/webhooks/{webhook_id}")
