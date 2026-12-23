"""
HelpScout connector (API v2) for automated email processing.

Reads conversations and messages from shared inboxes, replies, adds notes, and
changes conversation status. It uses the OAuth2 client credentials flow.
"""

import logging
import time
from typing import Any, Dict, List, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_helpscout_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

HELPSCOUT_TOKEN_URL = "https://api.helpscout.net/v2/oauth2/token"
HELPSCOUT_API_BASE = "https://api.helpscout.net/v2"


class HelpScoutConnector(BaseConnection):
    """
    HelpScout connector for automated email processing.

    Reads ``HELPSCOUT_CREDENTIALS_PASSWORD``, a JSON object with ``app_id`` and
    ``app_secret``. List methods follow every page.

    Examples:
        >>> connector = HelpScoutConnector()
        >>> connector.connect()
        >>> mailboxes = connector.list_mailboxes()
        >>> conversations = connector.list_conversations(mailbox_id=12345)
    """

    def __init__(self) -> None:
        super().__init__()
        self._access_token: Optional[str] = None
        self._token_expires_at: float = 0.0

    def connect(self) -> None:
        """
        Load the credentials and get an OAuth2 token.

        Raises:
            CredentialError: If HelpScout credentials are missing or invalid
            AuthenticationError: If HelpScout refuses the token request
            ConnectionError: If the connection fails for any other reason
        """
        try:
            creds = self._credential_manager.get_helpscout_credentials()
            self._fetch_token(creds["app_id"], creds["app_secret"])
            self._is_connected = True
            logger.info("Successfully connected to HelpScout")
        except CredentialError:
            # Not wrapped: CredentialError and ConnectionError are siblings, so
            # wrapping would hide it from `except CredentialError`.
            logger.error("Failed to connect to HelpScout: credentials missing")
            raise
        except AuthenticationError:
            logger.error("Failed to connect to HelpScout: authentication failed")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to HelpScout: {str(e)}")
            raise ConnectionError(f"Failed to connect to HelpScout: {str(e)}") from e

    def disconnect(self) -> None:
        """Clear the token from memory."""
        self._access_token = None
        self._token_expires_at = 0.0
        self._is_connected = False
        logger.debug("Disconnected from HelpScout")

    def health_check(self) -> bool:
        """Return True if connected and GET /v2/users/me succeeds."""
        if not self._is_connected or not self._access_token:
            return False
        try:
            self._request("GET", "/users/me")
            return True
        except Exception:
            return False

    def _fetch_token(self, app_id: str, app_secret: str) -> None:
        """
        Fetch an OAuth2 access token using client credentials.

        Raises:
            AuthenticationError: If HelpScout refuses the request
            ConnectionError: If the token endpoint can't be reached
        """
        try:
            resp = requests.post(
                HELPSCOUT_TOKEN_URL,
                data={
                    "grant_type": "client_credentials",
                    "client_id": app_id,
                    "client_secret": app_secret,
                },
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Failed to reach HelpScout token endpoint: {e}") from e

        if resp.status_code != 200:
            raise AuthenticationError(
                f"HelpScout OAuth2 token request failed ({resp.status_code}): {resp.text}"
            )

        data = resp.json()
        self._access_token = data["access_token"]
        # Expire a minute early so a token can't lapse mid-request.
        self._token_expires_at = time.time() + data.get("expires_in", 172800) - 60
        logger.debug("HelpScout OAuth2 token obtained")

    def _refresh_token_if_needed(self) -> None:
        """Re-fetch the OAuth2 token if it has expired."""
        if time.time() >= self._token_expires_at:
            logger.debug("HelpScout token expired, refreshing")
            creds = self._credential_manager.get_helpscout_credentials()
            self._fetch_token(creds["app_id"], creds["app_secret"])

    def _get_headers(self) -> Dict[str, str]:
        """Return request headers, refreshing the token if needed."""
        self._refresh_token_if_needed()
        return {
            "Authorization": f"Bearer {self._access_token}",
            "Content-Type": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Send one request, connecting first if needed. A 401 refreshes the token
        and retries once.

        Args:
            method: HTTP method (GET, POST, PUT, PATCH, DELETE)
            path: API path relative to /v2 (e.g., '/mailboxes')
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None for 201 Created and 204 No Content

        Raises:
            AuthenticationError: If HelpScout still returns 401 after the refresh
            RateLimitError: On 429 responses
            ConnectionError: On other HTTP errors or network failures
        """
        if not self._is_connected and not self._access_token:
            self.connect()

        url = f"{HELPSCOUT_API_BASE}{path}"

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
            raise ConnectionError(f"HelpScout API request failed: {e}") from e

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
                raise ConnectionError(f"HelpScout API request failed on retry: {e}") from e

            if resp.status_code == 401:
                raise AuthenticationError("HelpScout authentication failed after token refresh")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("X-RateLimit-Retry-After", 10))
            raise RateLimitError(
                f"HelpScout rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code in (201, 204):
            return None

        if resp.status_code >= 400:
            raise ConnectionError(
                f"HelpScout API error {resp.status_code}: {resp.text}"
            )

        return resp.json()

    def _paginate(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        resource_key: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Collect every page, following _links.next.

        Args:
            path: Initial API path
            params: Query parameters for the first request
            resource_key: Key in _embedded that contains the resource list
                (e.g., 'conversations', 'mailboxes', 'threads'). If it is absent,
                the first key in _embedded is used.
        """
        results: List[Dict[str, Any]] = []
        current_path = path
        current_params = params

        while True:
            data = self._request("GET", current_path, params=current_params)
            if data is None:
                break

            embedded = data.get("_embedded", {})
            if resource_key and resource_key in embedded:
                results.extend(embedded[resource_key])
            elif embedded:
                for key in embedded:
                    results.extend(embedded[key])
                    break

            next_link = data.get("_links", {}).get("next", {}).get("href")
            if not next_link:
                break

            if next_link.startswith(HELPSCOUT_API_BASE):
                current_path = next_link[len(HELPSCOUT_API_BASE):]
            else:
                current_path = next_link
            current_params = None  # params are encoded in the next URL

        return results

    @retry_helpscout_operation
    def list_mailboxes(self) -> List[Dict[str, Any]]:
        """List all HelpScout mailboxes, as dicts with id, name, email, etc."""
        return self._paginate("/mailboxes", resource_key="mailboxes")

    @retry_helpscout_operation
    def list_conversations(
        self,
        mailbox_id: int,
        status: Optional[str] = None,
        tag: Optional[str] = None,
        **kwargs: Any,
    ) -> List[Dict[str, Any]]:
        """
        List conversations from a mailbox with optional filters.

        Args:
            mailbox_id: The mailbox ID to query
            status: Filter by status ('active', 'pending', 'closed', 'all')
            tag: Filter by tag name
            **kwargs: Additional query parameters (e.g., page, sortField)

        Examples:
            >>> conversations = connector.list_conversations(
            ...     mailbox_id=12345, status='active'
            ... )
        """
        params: Dict[str, Any] = {"mailbox": mailbox_id}
        if status:
            params["status"] = status
        if tag:
            params["tag"] = tag
        params.update(kwargs)
        return self._paginate("/conversations", params=params, resource_key="conversations")

    @retry_helpscout_operation
    def get_conversation(self, conversation_id: int) -> Dict[str, Any]:
        """Get one conversation with full details."""
        result = self._request("GET", f"/conversations/{conversation_id}")
        return result or {}

    @retry_helpscout_operation
    def list_threads(self, conversation_id: int) -> List[Dict[str, Any]]:
        """List all threads in a conversation. The message is in each thread's 'body'."""
        return self._paginate(
            f"/conversations/{conversation_id}/threads",
            resource_key="threads",
        )

    @retry_helpscout_operation
    def reply_to_conversation(
        self,
        conversation_id: int,
        text: str,
        customer_id: int,
        draft: bool = False,
        **kwargs: Any,
    ) -> None:
        """
        Reply to a conversation. This emails the customer unless ``draft`` is True.

        Args:
            conversation_id: The conversation ID
            text: Reply body (HTML supported)
            customer_id: Customer ID (required by the HelpScout API;
                available from get_conversation() → primaryCustomer → id)
            draft: If True, save as draft instead of sending
            **kwargs: Additional fields (cc, bcc, attachments, etc.)
        """
        body: Dict[str, Any] = {
            "customer": {"id": customer_id},
            "text": text,
            "draft": draft,
        }
        body.update(kwargs)
        self._request("POST", f"/conversations/{conversation_id}/reply", json_body=body)

    @retry_helpscout_operation
    def add_note(self, conversation_id: int, text: str) -> None:
        """Add an internal note to a conversation. ``text`` may contain HTML."""
        self._request(
            "POST",
            f"/conversations/{conversation_id}/notes",
            json_body={"text": text},
        )

    @retry_helpscout_operation
    def update_conversation_status(
        self, conversation_id: int, status: str
    ) -> None:
        """
        Set a conversation's status to 'active', 'pending', or 'closed'.

        Raises:
            ValueError: If status is any other value
        """
        valid_statuses = ("active", "pending", "closed")
        if status not in valid_statuses:
            raise ValueError(
                f"Invalid status '{status}'. Must be one of: {', '.join(valid_statuses)}"
            )
        self._request(
            "PATCH",
            f"/conversations/{conversation_id}",
            json_body={"op": "replace", "path": "/status", "value": status},
        )

