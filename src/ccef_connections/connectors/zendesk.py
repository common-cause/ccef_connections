"""
Zendesk connector for CCEF connections library.

Reads a Zendesk Suite instance's tickets and configuration, creates and updates
tickets, and makes single-object configuration changes. Uses OAuth2
**client_credentials** over direct HTTP.

API tokens are deliberately not supported, even as a fallback: Zendesk is
removing them (all are deactivated by 2027-04-30), and an idle token is
deactivated early, which fails silently in an unattended job.
See https://developer.zendesk.com/documentation/authentication/oauth-migration/

Notes for CCEF's instance (commoncause.zendesk.com):

1. The instance is SHARED with IT, and so is its ~400 requests/minute budget.
   The connector throttles itself well below that (``max_requests_per_minute``)
   and honors ``Retry-After``.
2. The access token acts as the OAuth client's OWNING USER, so that user's role
   is the real permission ceiling. The requested scope can only narrow it.
3. To write, request the scope ``"read write"``, NOT ``"write"``. Zendesk issues
   a token for ``"write"`` alone, but every call with it then 403s with "missing
   the following required scopes: users:read, read". That looks like an endpoint
   permission problem; it is the scope string.

Credentials: ZENDESK_CREDENTIALS_PASSWORD (JSON with ``client_id`` and
``client_secret``), plus ZENDESK_SUBDOMAIN.

Examples:
    >>> connector = ZendeskConnector()
    >>> connector.connect()
    >>> groups = connector.list_groups()
    >>> agents = connector.list_agents()
"""

import logging
import os
import time
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_zendesk_operation
from ..exceptions import (
    AuthenticationError,
    ConfigurationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

ZENDESK_TOKEN_URL_TEMPLATE = "https://{subdomain}.zendesk.com/oauth/tokens"
ZENDESK_API_BASE_TEMPLATE = "https://{subdomain}.zendesk.com/api/v2"

# Read-only by default. Callers that write must pass ZENDESK_READ_WRITE_SCOPE.
ZENDESK_DEFAULT_SCOPE = "read"

# "write" on its own is NOT usable; see note 3 in the module docstring.
ZENDESK_READ_WRITE_SCOPE = "read write"

# Self-throttle default, well under the instance-wide ~400/min shared with IT.
ZENDESK_DEFAULT_MAX_RPM = 120

# Refresh this many seconds before the token expires.
_TOKEN_EXPIRY_BUFFER = 60


class ZendeskConnector(BaseConnection):
    """
    Zendesk connector using OAuth2 client_credentials.

    Attributes:
        subdomain: The Zendesk subdomain (e.g. 'commoncause')
        scope: OAuth scope requested for issued tokens

    Examples:
        >>> with ZendeskConnector() as zd:
        ...     forms = zd.list_ticket_forms()
    """

    def __init__(
        self,
        subdomain: Optional[str] = None,
        scope: str = ZENDESK_DEFAULT_SCOPE,
        max_requests_per_minute: int = ZENDESK_DEFAULT_MAX_RPM,
    ) -> None:
        """
        Initialize the Zendesk connector.

        Args:
            subdomain: Zendesk subdomain. Defaults to the ZENDESK_SUBDOMAIN
                environment variable.
            scope: OAuth scope to request. Defaults to 'read'. A scope beyond the
                OAuth client's configured "Allowed scopes" fails with
                invalid_scope, by design.
            max_requests_per_minute: Client-side throttle; 0 turns it off. Keep it
                well below the instance ceiling, which is shared with IT.
        """
        super().__init__()
        self.subdomain = subdomain
        self.scope = scope
        self._access_token: Optional[str] = None
        self._token_expires_at: float = 0.0
        self._min_interval = 60.0 / max_requests_per_minute if max_requests_per_minute else 0.0
        self._last_request_at: float = 0.0
        self._rate_limit_seen: Dict[str, str] = {}

    # ── Connection lifecycle ──────────────────────────────────────────

    def _resolve_subdomain(self) -> str:
        """
        Return the configured subdomain.

        Raises:
            ConfigurationError: If no subdomain was provided or configured
        """
        subdomain = self.subdomain or os.getenv("ZENDESK_SUBDOMAIN")
        if not subdomain:
            raise ConfigurationError(
                "No Zendesk subdomain configured. Pass subdomain= or set "
                "ZENDESK_SUBDOMAIN in the environment/.env."
            )
        self.subdomain = subdomain
        return subdomain

    @property
    def api_base(self) -> str:
        """The instance's /api/v2 base URL."""
        return ZENDESK_API_BASE_TEMPLATE.format(subdomain=self._resolve_subdomain())

    @property
    def token_url(self) -> str:
        """The instance's OAuth token endpoint (NOT under /api/v2)."""
        return ZENDESK_TOKEN_URL_TEMPLATE.format(subdomain=self._resolve_subdomain())

    def connect(self) -> None:
        """
        Establish connection by obtaining an OAuth2 access token.

        Raises:
            CredentialError: If Zendesk credentials are missing or invalid
            ConfigurationError: If no subdomain is configured
            AuthenticationError: If the token request fails
            ConnectionError: If connection setup fails
        """
        try:
            creds = self._credential_manager.get_zendesk_credentials()
            self._fetch_token(creds["client_id"], creds["client_secret"])
            self._is_connected = True
            logger.info(
                f"Successfully connected to Zendesk ({self.subdomain}, scope={self.scope!r})"
            )
        except CredentialError:
            # Re-raised as-is: CredentialError is not a subclass of
            # ConnectionError, so wrapping it would hide it from callers.
            logger.error("Failed to connect to Zendesk: credentials missing")
            raise
        except (AuthenticationError, ConfigurationError):
            logger.error("Failed to connect to Zendesk: authentication/configuration error")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Zendesk: {str(e)}")
            raise ConnectionError(f"Failed to connect to Zendesk: {str(e)}") from e

    def disconnect(self) -> None:
        """Clear the Zendesk connection and token."""
        self._access_token = None
        self._token_expires_at = 0.0
        self._is_connected = False
        logger.debug("Disconnected from Zendesk")

    def health_check(self) -> bool:
        """
        Check that the token works by calling GET /users/me.json.

        Returns:
            True if connected and the token is valid, False otherwise
        """
        if not self._is_connected or not self._access_token:
            return False
        try:
            self._request("GET", "/users/me.json")
            return True
        except Exception:
            return False

    # ── Token management ──────────────────────────────────────────────

    def _fetch_token(self, client_id: str, client_secret: str) -> None:
        """
        Fetch an OAuth2 access token using the client_credentials grant.

        Args:
            client_id: The OAuth client's *Identifier* field (an author-chosen
                slug), NOT its numeric id
            client_secret: The OAuth client secret

        Raises:
            AuthenticationError: If the token request is refused
            ConnectionError: If the token endpoint is unreachable
        """
        try:
            resp = requests.post(
                self.token_url,
                json={
                    "grant_type": "client_credentials",
                    "client_id": client_id,
                    "client_secret": client_secret,
                    "scope": self.scope,
                },
                headers={"Content-Type": "application/json"},
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Failed to reach Zendesk token endpoint: {e}") from e

        if resp.status_code != 200:
            hint = ""
            body = resp.text or ""
            if "invalid_client" in body:
                hint = (
                    " -- check that client_id is the OAuth client's Identifier "
                    "field (not its numeric id) and that the client kind is "
                    "Confidential; client_credentials refuses Public clients."
                )
            elif "invalid_scope" in body:
                hint = (
                    f" -- scope {self.scope!r} exceeds the OAuth client's "
                    "Allowed scopes ceiling."
                )
            raise AuthenticationError(
                f"Zendesk OAuth2 token request failed ({resp.status_code}): {body}{hint}"
            )

        data = resp.json()
        self._access_token = data["access_token"]
        # Tokens last 1800s by default. client_credentials gets no refresh token,
        # so an expired one is re-requested.
        self._token_expires_at = time.time() + data.get("expires_in", 1800) - _TOKEN_EXPIRY_BUFFER
        logger.debug(f"Zendesk OAuth2 token obtained (scope={data.get('scope')})")

    def _refresh_token_if_needed(self) -> None:
        """Re-fetch the access token if it has expired (no refresh token exists)."""
        if time.time() >= self._token_expires_at:
            logger.debug("Zendesk token expired, re-requesting")
            creds = self._credential_manager.get_zendesk_credentials()
            self._fetch_token(creds["client_id"], creds["client_secret"])

    def _get_headers(self) -> Dict[str, str]:
        """Return authorization headers, re-requesting the token if needed."""
        self._refresh_token_if_needed()
        return {
            "Authorization": f"Bearer {self._access_token}",
            "Content-Type": "application/json",
        }

    # ── HTTP helpers ──────────────────────────────────────────────────

    def _throttle(self) -> None:
        """Sleep as needed to stay under the self-imposed rate ceiling."""
        if not self._min_interval:
            return
        elapsed = time.time() - self._last_request_at
        if elapsed < self._min_interval:
            time.sleep(self._min_interval - elapsed)

    def _record_rate_limit(self, resp: requests.Response) -> None:
        """
        Keep the rate-limit headers for ``rate_limit_status``.

        The instance returns the standard ``ratelimit-*`` headers and the legacy
        ``x-rate-limit*`` pair; prefer the standard ones.
        """
        for header in (
            "ratelimit-limit",
            "ratelimit-remaining",
            "ratelimit-reset",
            "x-rate-limit",
            "x-rate-limit-remaining",
        ):
            if header in resp.headers:
                self._rate_limit_seen[header] = resp.headers[header]

    @property
    def rate_limit_status(self) -> Dict[str, str]:
        """The last value seen for each rate-limit header (empty before any request)."""
        return dict(self._rate_limit_seen)

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[Dict[str, Any]]:
        """
        Send one API request, with auth headers, throttling and one 401 retry.

        Args:
            method: HTTP method
            path: API path relative to /api/v2 (e.g. '/groups.json'), or an
                absolute URL (pagination links are absolute)
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None for 204 No Content

        Raises:
            AuthenticationError: If a freshly requested token is also refused
            RateLimitError: If rate limited by the API
            ConnectionError: On any other HTTP error or a network failure
        """
        if not self._is_connected and not self._access_token:
            self.connect()

        url = path if path.startswith("http") else f"{self.api_base}{path}"

        def _send() -> requests.Response:
            self._throttle()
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
                raise ConnectionError(f"Zendesk API request failed: {e}") from e
            finally:
                self._last_request_at = time.time()
            self._record_rate_limit(resp)
            return resp

        resp = _send()

        # Re-request the token on 401 and retry once.
        if resp.status_code == 401:
            logger.debug("Received 401, re-requesting token and retrying")
            self._token_expires_at = 0.0  # Force re-request
            resp = _send()
            if resp.status_code == 401:
                raise AuthenticationError("Zendesk authentication failed after token refresh")

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 10))
            raise RateLimitError(
                f"Zendesk rate limit exceeded, retry after {retry_after}s "
                f"(budget is instance-wide and shared with IT automation)",
                retry_after=retry_after,
            )

        if resp.status_code == 204:
            return None

        if resp.status_code >= 400:
            raise ConnectionError(f"Zendesk API error {resp.status_code}: {resp.text}")

        return resp.json()

    @staticmethod
    def _next_url(data: Dict[str, Any]) -> Optional[str]:
        """
        Return the absolute URL of the next page, or None on the last page.

        Endpoints use either cursor pagination (``meta.has_more`` plus
        ``links.next``) or the older offset pagination (``next_page``), so handle
        both.
        """
        meta = data.get("meta") or {}
        if meta.get("has_more"):
            return (data.get("links") or {}).get("next")
        return data.get("next_page")

    def _paginate(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        resource_key: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Follow pagination links and return every record.

        Page size is left to Zendesk's default: not every endpoint accepts
        ``page[size]``, and sending it where unsupported can 400.

        Args:
            path: Initial API path (e.g. '/groups.json')
            params: Query parameters for the first request only; the links to later
                pages already carry them
            resource_key: Response key holding the records (e.g. 'groups').
                Defaults to the first list-valued key.
        """
        results: List[Dict[str, Any]] = []
        next_target: Optional[str] = path
        first = True

        while next_target:
            data = self._request("GET", next_target, params=params if first else None)
            first = False
            if data is None:
                break

            key = resource_key
            if key is None:
                key = next(
                    (k for k, v in data.items() if isinstance(v, list)),
                    None,
                )
            if key and isinstance(data.get(key), list):
                results.extend(data[key])

            next_target = self._next_url(data)

        return results

    # ── Identity & account ────────────────────────────────────────────

    @retry_zendesk_operation
    def get_me(self) -> Dict[str, Any]:
        """
        Return the user record the access token acts as.

        That user's role is the token's effective permission ceiling.
        """
        return self._request("GET", "/users/me.json")["user"]

    @retry_zendesk_operation
    def get_account_settings(self) -> Dict[str, Any]:
        """Return instance-wide account settings (plan-gated feature flags)."""
        return self._request("GET", "/account/settings.json")["settings"]

    # ── Configuration objects (read) ──────────────────────────────────

    @retry_zendesk_operation
    def list_groups(self) -> List[Dict[str, Any]]:
        """Return all groups."""
        return self._paginate("/groups.json", resource_key="groups")

    @retry_zendesk_operation
    def list_ticket_forms(self) -> List[Dict[str, Any]]:
        """Return all ticket forms."""
        return self._paginate("/ticket_forms.json", resource_key="ticket_forms")

    @retry_zendesk_operation
    def list_ticket_fields(self) -> List[Dict[str, Any]]:
        """Return all ticket fields."""
        return self._paginate("/ticket_fields.json", resource_key="ticket_fields")

    @retry_zendesk_operation
    def list_views(self) -> List[Dict[str, Any]]:
        """Return all views."""
        return self._paginate("/views.json", resource_key="views")

    @retry_zendesk_operation
    def list_triggers(self) -> List[Dict[str, Any]]:
        """Return all ticket triggers."""
        return self._paginate("/triggers.json", resource_key="triggers")

    @retry_zendesk_operation
    def list_trigger_categories(self) -> List[Dict[str, Any]]:
        """
        Return all trigger categories.

        Category order, plus a trigger's position within its category, sets the
        order triggers fire in. On a shared instance this is how to tell whether
        your rules run before or after someone else's.
        """
        return self._paginate("/trigger_categories", resource_key="trigger_categories")

    @retry_zendesk_operation
    def list_automations(self) -> List[Dict[str, Any]]:
        """Return all automations."""
        return self._paginate("/automations.json", resource_key="automations")

    @retry_zendesk_operation
    def list_schedules(self) -> List[Dict[str, Any]]:
        """
        Return all business-hours schedules.

        SLA targets with ``business_hours: true`` are measured against the ticket's
        schedule, so they mean nothing unless a schedule exists.
        """
        return self._paginate("/business_hours/schedules.json", resource_key="schedules")

    @retry_zendesk_operation
    def list_macros(self) -> List[Dict[str, Any]]:
        """Return all macros."""
        return self._paginate("/macros.json", resource_key="macros")

    # ── Guide / help center (read) ────────────────────────────────────

    @retry_zendesk_operation
    def list_help_center_categories(self) -> List[Dict[str, Any]]:
        """Return all help center categories."""
        return self._paginate("/help_center/categories.json", resource_key="categories")

    @retry_zendesk_operation
    def list_help_center_sections(self) -> List[Dict[str, Any]]:
        """Return all help center sections."""
        return self._paginate("/help_center/sections.json", resource_key="sections")

    @retry_zendesk_operation
    def list_help_center_articles(self) -> List[Dict[str, Any]]:
        """
        Return all help center articles, bodies included.

        This is a heavy call on a real knowledge base. Prefer
        ``get_help_center_article`` when you know the id.
        """
        return self._paginate("/help_center/articles.json", resource_key="articles")

    @retry_zendesk_operation
    def get_help_center_article(self, article_id: int) -> Dict[str, Any]:
        """Return one help center article, including its body."""
        return self._request("GET", f"/help_center/articles/{article_id}.json")["article"]

    @retry_zendesk_operation
    def list_guide_permission_groups(self) -> List[Dict[str, Any]]:
        """
        Return Guide permission groups (who may EDIT content).

        Creating an article requires a ``permission_group_id`` from this list.
        """
        return self._paginate(
            "/guide/permission_groups.json", resource_key="permission_groups"
        )

    @retry_zendesk_operation
    def list_help_center_user_segments(self) -> List[Dict[str, Any]]:
        """
        Return user segments (who may VIEW content).

        An article whose ``user_segment_id`` is None is visible to everyone,
        including anonymous visitors.
        """
        return self._paginate(
            "/help_center/user_segments.json", resource_key="user_segments"
        )

    @retry_zendesk_operation
    def list_sla_policies(self) -> List[Dict[str, Any]]:
        """Return all SLA policies."""
        return self._paginate("/slas/policies.json", resource_key="sla_policies")

    @retry_zendesk_operation
    def list_brands(self) -> List[Dict[str, Any]]:
        """Return all brands."""
        return self._paginate("/brands.json", resource_key="brands")

    @retry_zendesk_operation
    def list_recipient_addresses(self) -> List[Dict[str, Any]]:
        """
        Return the account's support (email recipient) addresses.

        Use it to check that an intake alias works as a Zendesk channel. An address
        can be present with ``forwarding_status`` 'failed', in which case mail to it
        never becomes a ticket.
        """
        return self._paginate(
            "/recipient_addresses.json", resource_key="recipient_addresses"
        )

    @retry_zendesk_operation
    def list_custom_roles(self) -> List[Dict[str, Any]]:
        """
        Return all custom agent roles.

        Custom roles are an Enterprise feature, so an empty list is expected on
        Suite Growth.
        """
        return self._paginate("/custom_roles.json", resource_key="custom_roles")

    # ── People ────────────────────────────────────────────────────────

    @retry_zendesk_operation
    def list_users(self, role: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        Return users, optionally filtered by role.

        User records contain names and email addresses (row-level PII), so do not
        commit raw output.

        Args:
            role: Optional role filter ('end-user', 'agent', 'admin')
        """
        params = {"role": role} if role else None
        return self._paginate("/users.json", params=params, resource_key="users")

    def list_agents(self) -> List[Dict[str, Any]]:
        """
        Return agent and admin users, i.e. everyone who holds a seat.

        Admins hold agent seats but report role 'admin', so this queries both.
        """
        return self.list_users(role="agent") + self.list_users(role="admin")

    @retry_zendesk_operation
    def list_organizations(self) -> List[Dict[str, Any]]:
        """Return all organizations."""
        return self._paginate("/organizations.json", resource_key="organizations")

    # ── Tickets (read) ────────────────────────────────────────────────

    @retry_zendesk_operation
    def get_ticket(self, ticket_id: int) -> Dict[str, Any]:
        """Return one ticket."""
        return self._request("GET", f"/tickets/{ticket_id}.json")["ticket"]

    @retry_zendesk_operation
    def list_tickets(self, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        Return every ticket on the instance, all teams' included.

        On a shared instance that is thousands of tickets and a large slice of the
        shared rate budget. Prefer ``search`` or ``list_group_tickets``.

        Args:
            params: Optional query parameters (e.g. sort/side-load options)
        """
        return self._paginate("/tickets.json", params=params, resource_key="tickets")

    @retry_zendesk_operation
    def list_group_tickets(self, group_id: int) -> List[Dict[str, Any]]:
        """Return all tickets assigned to one group."""
        return self._paginate(f"/groups/{group_id}/tickets.json", resource_key="tickets")

    @retry_zendesk_operation
    def search_count(self, query: str) -> int:
        """
        Return how many results a search query matches, without fetching them.

        Much cheaper than paginating, and it returns no record bodies, so it can
        answer "is this config object in use?" without pulling PII.

        Args:
            query: A Zendesk search query (e.g. 'type:ticket ticket_form_id:123')
        """
        return self._request("GET", "/search/count.json", params={"query": query})["count"]

    @retry_zendesk_operation
    def search(
        self, query: str, max_results: int = 100, sort: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        """
        Run a Zendesk search and return up to ``max_results`` records.

        Results may be tickets, users or organizations depending on the query.
        Ticket and user records carry row-level PII, so don't persist raw output.

        Args:
            query: A Zendesk search query (e.g. 'type:ticket created>2026-08-20')
            max_results: Stop after this many records
            sort: Optional 'field asc' or 'field desc', e.g. 'created_at desc'.
                A field alone sorts descending.
        """
        params: Dict[str, Any] = {"query": query}
        if sort:
            field, _, order = sort.partition(" ")
            params["sort_by"] = field
            params["sort_order"] = order or "desc"

        results: List[Dict[str, Any]] = []
        next_target: Optional[str] = "/search.json"
        first = True
        while next_target and len(results) < max_results:
            data = self._request("GET", next_target, params=params if first else None)
            first = False
            if data is None:
                break
            results.extend(data.get("results") or [])
            next_target = self._next_url(data)

        return results[:max_results]

    @retry_zendesk_operation
    def list_ticket_comments(self, ticket_id: int) -> List[Dict[str, Any]]:
        """
        Return a ticket's comments, oldest first.

        Use the first comment to tell a requester-created ticket from an
        agent-created one: only a public FIRST comment authored by the requester
        makes a ticket behave like an end-user submission, and without one
        ``first_reply_time`` never activates.

        Comment bodies may contain PII, so treat the result as row-level data and
        don't persist it.
        """
        return self._paginate(
            f"/tickets/{ticket_id}/comments.json", resource_key="comments"
        )

    def download_attachment(
        self, content_url: str, max_bytes: int = 25 * 1024 * 1024
    ) -> bytes:
        """
        Download one attachment's bytes.

        Attachment records are on comments (``comment["attachments"]``). The bearer
        token goes only to this instance's own host: any other ``content_url`` is
        refused, and ``requests`` drops the Authorization header when Zendesk
        redirects to a signed URL on its content host.

        Attachments may contain PII, so don't save them inside a repo.

        Args:
            content_url: The attachment's ``content_url``
            max_bytes: Refuse anything larger (default 25 MB)

        Raises:
            ConfigurationError: If the URL is not on this instance's host
            ConnectionError: On HTTP failure or an oversize file
        """
        host = urlparse(content_url).hostname or ""
        if host != f"{self.subdomain}.zendesk.com":
            raise ConfigurationError(
                f"attachment URL host {host!r} is not {self.subdomain}.zendesk.com; "
                "refusing to send the bearer token there"
            )
        if not self._is_connected and not self._access_token:
            self.connect()
        self._throttle()
        try:
            resp = requests.get(
                content_url,
                headers={"Authorization": self._get_headers()["Authorization"]},
                timeout=60,
                stream=True,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Zendesk attachment download failed: {e}") from e
        finally:
            self._last_request_at = time.time()
        if resp.status_code >= 400:
            raise ConnectionError(
                f"Zendesk attachment download error {resp.status_code}: {resp.text[:300]}"
            )
        chunks: List[bytes] = []
        total = 0
        for chunk in resp.iter_content(chunk_size=64 * 1024):
            total += len(chunk)
            if total > max_bytes:
                resp.close()
                raise ConnectionError(
                    f"attachment exceeds {max_bytes} bytes; refusing to download it"
                )
            chunks.append(chunk)
        return b"".join(chunks)

    @retry_zendesk_operation
    def list_ticket_metric_events(
        self, start_time: int, params: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """
        Return SLA metric events from the incremental export, oldest first.

        This is the ONLY reliable way to confirm that an SLA policy applied: look
        for an ``apply_sla`` event against the ticket. Requesting ``?include=slas``
        on a ticket returns null even for a working policy.

        Args:
            start_time: Unix timestamp to export from (exclusive)
            params: Optional extra query parameters
        """
        query: Dict[str, Any] = {"start_time": start_time}
        if params:
            query.update(params)
        return self._paginate(
            "/incremental/ticket_metric_events.json",
            params=query,
            resource_key="ticket_metric_events",
        )

    # ── Tickets (write) ───────────────────────────────────────────────
    #
    # Every write method needs the 'read write' scope.

    @retry_zendesk_operation
    def create_ticket(self, ticket: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create one ticket and return its record.

        Args:
            ticket: The ticket payload (subject, comment, group_id, ...)
        """
        return self._request("POST", "/tickets.json", json_body={"ticket": ticket})["ticket"]

    @retry_zendesk_operation
    def update_ticket(self, ticket_id: int, ticket: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one ticket and return its record.

        Args:
            ticket_id: The ticket's numeric id
            ticket: The fields to change
        """
        return self._request(
            "PUT", f"/tickets/{ticket_id}.json", json_body={"ticket": ticket}
        )["ticket"]

    @retry_zendesk_operation
    def upload_attachment(
        self,
        data: bytes,
        filename: str,
        content_type: str = "application/octet-stream",
        max_bytes: int = 50 * 1024 * 1024,
    ) -> Dict[str, Any]:
        """
        Upload one file so a ticket comment can attach it.

        This alone changes no ticket. Attach the file by passing the returned
        ``token`` in a ticket update:
        ``{"comment": {"body": ..., "uploads": [token]}}``. An unattached upload
        expires after 60 minutes (the token after 3 days).

        Args:
            data: The file's bytes
            filename: The name the attachment shows on the ticket
            content_type: The file's MIME type
            max_bytes: Refuse anything larger (Zendesk's own ceiling is 50 MB)

        Returns:
            The upload record: ``token`` plus the ``attachment`` it created

        Raises:
            ValueError: If the file is empty or over ``max_bytes``
            AuthenticationError: If authentication fails
            RateLimitError: If rate limited by the API
            ConnectionError: On any other HTTP failure
        """
        if not data:
            raise ValueError(f"refusing to upload an empty file ({filename!r})")
        if len(data) > max_bytes:
            raise ValueError(
                f"{filename!r} is {len(data)} bytes, over the {max_bytes}-byte cap"
            )
        if not self._is_connected and not self._access_token:
            self.connect()
        self._throttle()
        try:
            resp = requests.post(
                f"{self.api_base}/uploads.json",
                params={"filename": filename},
                headers={
                    "Authorization": self._get_headers()["Authorization"],
                    "Content-Type": content_type,
                },
                data=data,
                timeout=120,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Zendesk attachment upload failed: {e}") from e
        finally:
            self._last_request_at = time.time()
        self._record_rate_limit(resp)
        if resp.status_code == 401:
            raise AuthenticationError("Zendesk authentication failed on attachment upload")
        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 10))
            raise RateLimitError(
                f"Zendesk rate limit exceeded, retry after {retry_after}s "
                f"(budget is instance-wide and shared with IT automation)",
                retry_after=retry_after,
            )
        if resp.status_code >= 400:
            raise ConnectionError(
                f"Zendesk attachment upload error {resp.status_code}: {resp.text[:300]}"
            )
        return resp.json()["upload"]

    @retry_zendesk_operation
    def create_many_tickets(self, tickets: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Create up to 100 tickets in one asynchronous job.

        Uses far less of the rate budget than single creates.

        Args:
            tickets: Ticket payloads (max 100 per call)

        Returns:
            The job status record; poll its id with get_job_status()

        Raises:
            ValueError: If more than 100 tickets are supplied
        """
        if len(tickets) > 100:
            raise ValueError(
                f"create_many_tickets accepts at most 100 tickets per call, got {len(tickets)}"
            )
        return self._request(
            "POST", "/tickets/create_many.json", json_body={"tickets": tickets}
        )["job_status"]

    @retry_zendesk_operation
    def get_job_status(self, job_id: str) -> Dict[str, Any]:
        """Return the status record of an asynchronous job, by its job status id."""
        return self._request("GET", f"/job_statuses/{job_id}.json")["job_status"]

    # ── Configuration objects (write) ─────────────────────────────────
    #
    # Each method changes ONE object, addressed by an id the caller looked up.
    # Do not add deletes, bulk or "reconcile everything" helpers, or anything that
    # enumerates config and writes it back: IT owns most of this shared instance's
    # config, and one bug in such a helper could overwrite it. Which objects a
    # project may touch is decided in that project's reviewed apply script.

    @retry_zendesk_operation
    def get_ticket_field(self, field_id: int) -> Dict[str, Any]:
        """Return one ticket field."""
        return self._request("GET", f"/ticket_fields/{field_id}.json")["ticket_field"]

    @retry_zendesk_operation
    def create_ticket_field(self, field: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a custom ticket field and return its record.

        Ticket fields are INSTANCE-WIDE, and so are the tag values of drop-down
        (``tagger``) options. On a shared instance, namespace the field title and
        every option value.

        Args:
            field: The field payload (type, title, custom_field_options, ...)
        """
        return self._request(
            "POST", "/ticket_fields.json", json_body={"ticket_field": field}
        )["ticket_field"]

    @retry_zendesk_operation
    def update_ticket_field(self, field_id: int, field: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one custom ticket field and return its record.

        WARNING: ``required``, ``required_in_portal`` and ``visible_in_portal`` are
        GLOBAL to the field; there are no per-form overrides. Changing them also
        changes every other team's form that uses the field, so first confirm the
        field is only on your own form(s).

        ``custom_field_options`` REPLACES the option list. Omitted options are
        removed, and tickets holding a removed value keep an orphaned tag, so send
        the full intended list.

        Args:
            field_id: The field's numeric id
            field: The properties to change
        """
        return self._request(
            "PUT", f"/ticket_fields/{field_id}.json", json_body={"ticket_field": field}
        )["ticket_field"]

    @retry_zendesk_operation
    def get_ticket_form(self, form_id: int) -> Dict[str, Any]:
        """Return one ticket form."""
        return self._request("GET", f"/ticket_forms/{form_id}.json")["ticket_form"]

    @retry_zendesk_operation
    def update_ticket_form(self, form_id: int, form: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one ticket form and return its record.

        ``ticket_field_ids``, ``agent_conditions`` and ``end_user_conditions`` are
        REPLACED wholesale by what you send, so read the form first and send the
        full intended state.

        A field referenced by ``end_user_conditions`` must be on the form AND have
        ``visible_in_portal`` set, or the update is rejected.

        Args:
            form_id: The form's numeric id
            form: The properties to change
        """
        return self._request(
            "PUT", f"/ticket_forms/{form_id}.json", json_body={"ticket_form": form}
        )["ticket_form"]

    @retry_zendesk_operation
    def create_trigger(self, trigger: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a ticket trigger and return its record.

        Set ``category_id``, or the trigger lands in whichever category Zendesk
        picks (see ``create_trigger_category``).

        Args:
            trigger: The trigger payload (title, conditions, actions, ...)
        """
        return self._request(
            "POST", "/triggers.json", json_body={"trigger": trigger}
        )["trigger"]

    @retry_zendesk_operation
    def update_trigger(self, trigger_id: int, trigger: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one ticket trigger and return its record.

        ``conditions`` and ``actions`` are replaced wholesale by what you send.

        Triggers CANNOT post ticket comments: ``comment_value`` and
        ``comment_mode_is_public`` are macro-only actions. To tell the requester
        something, use the ``notification_user`` action (an email).

        Args:
            trigger_id: The trigger's numeric id
            trigger: The properties to change
        """
        return self._request(
            "PUT", f"/triggers/{trigger_id}.json", json_body={"trigger": trigger}
        )["trigger"]

    @retry_zendesk_operation
    def create_trigger_category(self, category: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a trigger category and return its record.

        On a shared instance, do this before creating triggers: one created without
        a ``category_id`` often lands in another team's category.

        Args:
            category: The payload, e.g. ``{"name": "Campaigns", "position": 7}``
        """
        return self._request(
            "POST", "/trigger_categories", json_body={"trigger_category": category}
        )["trigger_category"]

    @retry_zendesk_operation
    def update_trigger_category(
        self, category_id: int, category: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update one trigger category and return its record.

        WARNING: ``position`` is instance-wide. Moving your category earlier changes
        the order in which other teams' triggers fire, so prefer appending at the
        end.

        Args:
            category_id: The category's numeric id
            category: The properties to change
        """
        return self._request(
            "PATCH",
            f"/trigger_categories/{category_id}",
            json_body={"trigger_category": category},
        )["trigger_category"]

    @retry_zendesk_operation
    def get_view(self, view_id: int) -> Dict[str, Any]:
        """Return one view."""
        return self._request("GET", f"/views/{view_id}.json")["view"]

    @retry_zendesk_operation
    def create_view(self, view: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a view and return its record.

        A view with no ``restriction`` is visible to every agent on the instance.
        Pass a Group restriction to keep it out of other teams' sidebars.

        Refer to custom ticket fields in ``execution.columns``, ``group_by`` and
        ``sort_by`` by numeric field id.

        Args:
            view: The payload (title, conditions, execution, restriction, ...)
        """
        return self._request("POST", "/views.json", json_body={"view": view})["view"]

    @retry_zendesk_operation
    def update_view(self, view_id: int, view: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one view and return its record.

        ``conditions`` and ``execution`` are replaced wholesale by what you send, so
        send the full intended state.

        Args:
            view_id: The view's numeric id
            view: The properties to change
        """
        return self._request("PUT", f"/views/{view_id}.json", json_body={"view": view})[
            "view"
        ]

    @retry_zendesk_operation
    def create_macro(self, macro: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create a macro and return its record.

        Macros are the ONLY saved config that can post a ticket comment; triggers
        cannot. A macro with no ``restriction`` appears in every agent's list, so
        pass a Group restriction on a shared instance.

        Args:
            macro: The payload (title, actions, restriction, ...)
        """
        return self._request("POST", "/macros.json", json_body={"macro": macro})["macro"]

    @retry_zendesk_operation
    def update_macro(self, macro_id: int, macro: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one macro and return its record.

        Args:
            macro_id: The macro's numeric id
            macro: The properties to change. ``actions`` are replaced wholesale.
        """
        return self._request(
            "PUT", f"/macros/{macro_id}.json", json_body={"macro": macro}
        )["macro"]

    @retry_zendesk_operation
    def create_help_center_article(
        self, section_id: int, article: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Create a help center article in a section and return its record.

        Args:
            section_id: The section to create the article in
            article: The payload. ``permission_group_id`` (from
                ``list_guide_permission_groups``) and ``locale`` are REQUIRED, next
                to title and body. ``user_segment_id`` sets who can see it; None
                means everyone, including anonymous visitors. Pass ``draft: True``
                to stage it without publishing.
        """
        return self._request(
            "POST",
            f"/help_center/sections/{section_id}/articles.json",
            json_body={"article": article},
        )["article"]

    @retry_zendesk_operation
    def update_help_center_article(
        self, article_id: int, article: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update one article's METADATA (draft, section, segment, labels, ...).

        Title and body are per-locale translations and are NOT reliably updated
        here. Use ``update_help_center_article_translation`` for those.

        Args:
            article_id: The article's numeric id
            article: The properties to change

        Returns:
            The updated article record
        """
        return self._request(
            "PUT", f"/help_center/articles/{article_id}.json", json_body={"article": article}
        )["article"]

    @retry_zendesk_operation
    def update_help_center_article_translation(
        self, article_id: int, locale: str, translation: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update an article's title/body for one locale.

        Args:
            article_id: The article's numeric id
            locale: Locale code, e.g. 'en-us'
            translation: The properties to change (title, body, draft)

        Returns:
            The updated translation record
        """
        return self._request(
            "PUT",
            f"/help_center/articles/{article_id}/translations/{locale}.json",
            json_body={"translation": translation},
        )["translation"]

    @retry_zendesk_operation
    def get_sla_policy(self, policy_id: int) -> Dict[str, Any]:
        """Return one SLA policy."""
        return self._request("GET", f"/slas/policies/{policy_id}.json")["sla_policy"]

    @retry_zendesk_operation
    def create_sla_policy(self, policy: Dict[str, Any]) -> Dict[str, Any]:
        """
        Create an SLA policy and return its record.

        Policies are evaluated in ``position`` order and only the FIRST match
        applies. On a shared instance, scope the ``filter`` narrowly (e.g. to your
        own ``ticket_form_id`` or group) and append at the end, or the policy will
        capture other teams' tickets and silently displace their targets.

        ``business_hours`` is set per metric inside ``policy_metrics`` and requires
        a schedule to exist.

        Args:
            policy: The payload (title, filter, policy_metrics, ...)
        """
        return self._request(
            "POST", "/slas/policies.json", json_body={"sla_policy": policy}
        )["sla_policy"]

    @retry_zendesk_operation
    def update_sla_policy(self, policy_id: int, policy: Dict[str, Any]) -> Dict[str, Any]:
        """
        Update one SLA policy and return its record.

        ``filter`` and ``policy_metrics`` are replaced wholesale by what you send: a
        metric you omit is removed from the policy.

        Args:
            policy_id: The policy's numeric id
            policy: The properties to change
        """
        return self._request(
            "PUT", f"/slas/policies/{policy_id}.json", json_body={"sla_policy": policy}
        )["sla_policy"]
