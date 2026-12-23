"""
Render connector for CCEF connections library.

Render hosts our internal Flask tools and webhook receivers. This is the
transport layer for its REST API: services and their lifecycle, deploys, logs,
the event timeline, metrics, custom domains and environment variables.

Two things to understand first:

**The event log is the only place a crash is recorded.** After an OOM kill,
Render restarts the instance, the health check passes, and the deploy list,
service record and logs all look normal. ``list_events`` is where
``server_failed`` / ``oomKilled`` appears, and ``peak_memory`` shows how close
the service is to the next one.

**A Render Blueprint (``render.yaml``) and this API both write the same state,
and the Blueprint wins.** An env var declared there with a literal ``value:`` is
re-applied on every sync, so a value written here is silently reverted at the
next push to the deploy branch. Vars declared ``sync: false``, and vars the
Blueprint does not mention, are preserved and safe to write here.

Pass ``blueprint_path`` in any project that has a ``render.yaml``, and writes to
Blueprint-owned env vars raise ``WriteError`` instead:

    >>> with RenderConnector(blueprint_path="render.yaml") as render:
    ...     svc = render.find_service("ep-roving-review")
    ...     render.set_env_var(svc["id"], "SECRET_KEY", new_key)   # sync:false — ok
    ...     render.set_env_var(svc["id"], "APP_BASE_URL", host)    # raises WriteError

Credentials: RENDER_API_KEY_PASSWORD. Render API keys are workspace-wide; there
is no read-only or per-service key.
"""

import logging
import time
from typing import Any, Dict, Iterator, List, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_render_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
    WriteError,
)

logger = logging.getLogger(__name__)

RENDER_API_BASE = "https://api.render.com/v1"

# List responses wrap each item under a singular key next to the pagination
# cursor: [{"service": {...}, "cursor": "..."}, ...]. The key differs per endpoint.
_ITEM_KEYS = {
    "services": "service",
    "deploys": "deploy",
    "custom-domains": "customDomain",
    "env-vars": "envVar",
    "events": "event",
    "postgres": "postgres",
    "blueprints": "blueprint",
}

# Render answers 400 to a /logs query for more than 1000 entries or with a
# startTime older than 30 days. Neither limit is documented as a number.
LOG_MAX_LIMIT = 1000
LOG_RETENTION_DAYS = 30

# The log endpoints scan a time window and can take longer than 30s, especially
# /logs/values, so they get a longer timeout than other calls.
DEFAULT_TIMEOUT = 30
LOG_QUERY_TIMEOUT = 90

# Metric series available from /metrics/{name}. Read a usage metric against its
# -limit series: memory near memory-limit means an OOM kill is close.
METRIC_NAMES = (
    "cpu",
    "cpu-limit",
    "memory",
    "memory-limit",
    "http-requests",
    "http-latency",
    "instance-count",
    "bandwidth",
    "active-connections",
    "disk-usage",
    "disk-capacity",
)

# Deploy statuses that mean a deploy is mid-flight, for callers deciding whether
# it is safe to start another.
IN_FLIGHT_DEPLOY_STATUSES = frozenset({
    "created",
    "queued",
    "build_in_progress",
    "update_in_progress",
    "pre_deploy_in_progress",
})


class RenderConnector(BaseConnection):
    """
    Render connector for managing services, deploys, domains and env vars.

    Render allows 400 GETs/minute, but only 30 writes/minute, and 10/minute per
    service for deploys.

    A 404 is not raised. Single-object reads return None, lists come back empty,
    and the methods that return True (restart, suspend, resume, scale, cancel,
    verify, delete) return True for an unknown ID as well.

        >>> with RenderConnector() as render:
        ...     svc = render.find_service("ep-roving-review")
        ...     for domain in render.list_custom_domains(svc["id"]):
        ...         print(domain["name"], domain["verificationStatus"])

    Args:
        credential_name: Credential to read the API key from. The env var is
            {credential_name}_PASSWORD. Default: RENDER_API_KEY.
        blueprint_path: Path to the project's ``render.yaml``. When set,
            ``set_env_var`` and ``delete_env_var`` refuse any key the Blueprint
            declares with a literal ``value:``. If the file does not exist,
            nothing is guarded and only a warning is logged.
        owner_id: Pin the workspace (``tea-...``). Only needed when the key
            reaches more than one; otherwise it is discovered once and cached.
        timeout: Read timeout in seconds for ordinary calls (default 30). Log
            queries use ``LOG_QUERY_TIMEOUT`` regardless.
    """

    def __init__(
        self,
        credential_name: str = "RENDER_API_KEY",
        blueprint_path: Optional[str] = None,
        owner_id: Optional[str] = None,
        timeout: int = DEFAULT_TIMEOUT,
    ) -> None:
        super().__init__()
        self._credential_name = credential_name
        self._blueprint_path = blueprint_path
        self._api_key: Optional[str] = None
        self._blueprint_keys: Optional[set] = None
        self._owner_id: Optional[str] = owner_id
        self._timeout = timeout

    # -- lifecycle -----------------------------------------------------

    def connect(self) -> None:
        """
        Load the API key into memory.

        Raises:
            CredentialError: If the API key is missing
            ConnectionError: If credential lookup fails for any other reason
        """
        try:
            self._api_key = self._credential_manager.get_render_api_key(
                self._credential_name
            )
            self._is_connected = True
            logger.info(
                f"Successfully connected to Render (credential: {self._credential_name})"
            )
        except CredentialError:
            logger.error(
                f"Failed to connect to Render: credential {self._credential_name} missing"
            )
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Render: {e}")
            raise ConnectionError(f"Failed to connect to Render: {e}") from e

    def disconnect(self) -> None:
        """Clear the API key from memory."""
        self._api_key = None
        self._is_connected = False
        logger.debug("Disconnected from Render")

    def health_check(self) -> bool:
        """
        Check the connection by listing one service.

        Returns:
            True if the key is valid and the API is reachable, False otherwise
        """
        if not self._is_connected or not self._api_key:
            return False
        try:
            self._request("GET", "/services", params={"limit": 1})
            return True
        except Exception:
            return False

    # -- HTTP helpers --------------------------------------------------

    def _get_headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self._api_key}",
            "Accept": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Any] = None,
        timeout: Optional[int] = None,
    ) -> Optional[Any]:
        """
        Send one API request, with auth headers and standard error mapping.

        Returns parsed JSON, or None for 204 and 404.

        Args:
            method: HTTP method.
            path: API path beginning with "/".
            params: Query parameters.
            json_body: JSON request body.
            timeout: Read timeout in seconds. Defaults to the connector's
                ``timeout``.

        Raises:
            AuthenticationError: For 401/403
            RateLimitError: For 429, with ``retry_after`` in seconds
            ConnectionError: For other 4xx/5xx or network failures
        """
        if not self._is_connected and not self._api_key:
            self.connect()

        try:
            resp = requests.request(
                method,
                f"{RENDER_API_BASE}{path}",
                headers=self._get_headers(),
                params=params,
                json=json_body,
                timeout=timeout or self._timeout,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Render API request failed: {e}") from e

        if resp.status_code == 429:
            raise RateLimitError(
                f"Render rate limit exceeded: {resp.text}",
                retry_after=_parse_retry_after(resp.headers),
            )

        if resp.status_code == 401:
            raise AuthenticationError(f"Render authentication failed: {resp.text}")

        if resp.status_code == 403:
            raise AuthenticationError(
                f"Render authorization failed (key lacks workspace access?): {resp.text}"
            )

        if resp.status_code in (204, 404):
            return None

        if resp.status_code >= 400:
            raise ConnectionError(f"Render API error {resp.status_code}: {resp.text}")

        return resp.json()

    def _paginate(
        self,
        path: str,
        item_key: str,
        params: Optional[Dict[str, Any]] = None,
        limit: Optional[int] = None,
        page_size: int = 100,
    ) -> Iterator[Dict[str, Any]]:
        """
        Walk a cursor-paginated list endpoint, yielding each unwrapped item.

        Render returns a cursor on every item rather than once per page, so the
        next page continues from the last item's.

        Args:
            path: API path, e.g. "/services".
            item_key: The singular wrapper key, e.g. "service".
            params: Extra query parameters.
            limit: Stop after this many items overall (None = all).
            page_size: Items per request (Render's maximum is 100). Exposed so
                tests can exercise continuation on a small collection.
        """
        base: Dict[str, Any] = dict(params or {})
        page_size = max(1, min(100, page_size))
        base["limit"] = min(page_size, limit) if limit else page_size
        cursor: Optional[str] = None
        yielded = 0

        while True:
            # A fresh dict per request, so a caller or test double holding the
            # earlier params does not see them change.
            query = dict(base)
            if cursor:
                query["cursor"] = cursor
            page = self._request("GET", path, params=query) or []
            if not page:
                return
            for entry in page:
                item = entry.get(item_key) if isinstance(entry, dict) else None
                if item is None:
                    continue
                yield item
                yielded += 1
                if limit and yielded >= limit:
                    return
            cursor = page[-1].get("cursor") if isinstance(page[-1], dict) else None
            if not cursor:
                return

    # -- services ------------------------------------------------------

    @retry_render_operation
    def list_services(
        self, name: Optional[str] = None, limit: Optional[int] = None
    ) -> List[Dict[str, Any]]:
        """
        List services in the workspace.

        Args:
            name: Filter by service name (Render matches on prefix).
            limit: Maximum services to return.
        """
        params = {"name": name} if name else None
        return list(self._paginate("/services", _ITEM_KEYS["services"], params, limit))

    @retry_render_operation
    def get_service(self, service_id: str) -> Optional[Dict[str, Any]]:
        """Return one service by ID (``srv-...``), or None if it does not exist."""
        return self._request("GET", f"/services/{service_id}")

    def find_service(self, name: str) -> Dict[str, Any]:
        """
        Return the service with this exact name.

        Render's own name filter matches on prefix, so "ep-roving" would also match
        "ep-roving-review"; this re-filters for an exact match.

        Raises:
            ConnectionError: If no service, or more than one, matches exactly.
        """
        matches = [s for s in self.list_services(name=name) if s.get("name") == name]
        if not matches:
            raise ConnectionError(f"No Render service named {name!r} in this workspace")
        if len(matches) > 1:
            raise ConnectionError(
                f"{len(matches)} Render services named {name!r}; resolve by ID instead"
            )
        return matches[0]

    # -- deploys -------------------------------------------------------

    @retry_render_operation
    def list_deploys(
        self, service_id: str, limit: Optional[int] = 20
    ) -> List[Dict[str, Any]]:
        """
        List a service's deploys, newest first.

        Args:
            service_id: The Render service ID.
            limit: Maximum deploys to return (default 20, None = all).

        Returns:
            A list of deploy objects. Each carries ``status``, one of
            ``created``, ``queued``, ``build_in_progress``, ``update_in_progress``,
            ``live``, ``deactivated``, ``build_failed``, ``update_failed``,
            ``canceled``, ``pre_deploy_in_progress``, ``pre_deploy_failed``.
        """
        return list(
            self._paginate(
                f"/services/{service_id}/deploys", _ITEM_KEYS["deploys"], limit=limit
            )
        )

    def latest_deploy(self, service_id: str) -> Optional[Dict[str, Any]]:
        """Return the most recent deploy, or None if the service has never deployed."""
        deploys = self.list_deploys(service_id, limit=1)
        return deploys[0] if deploys else None

    @retry_render_operation
    def get_deploy(self, service_id: str, deploy_id: str) -> Optional[Dict[str, Any]]:
        """Return one deploy by ID (``dep-...``), or None if it does not exist."""
        return self._request("GET", f"/services/{service_id}/deploys/{deploy_id}")

    @retry_render_operation
    def trigger_deploy(
        self, service_id: str, clear_cache: bool = False
    ) -> Dict[str, Any]:
        """
        Deploy the tip of the service's current branch.

        Args:
            service_id: The Render service ID.
            clear_cache: Rebuild without the build cache. Use when a
                dependency pin moved but the SHA in the lockfile did not.

        Returns:
            The created deploy object.

        Raises:
            WriteError: If Render returns nothing, e.g. for an unknown service.
            ConnectionError: If Render rejects the request.
        """
        body = {"clearCache": "clear" if clear_cache else "do_not_clear"}
        result = self._request(
            "POST", f"/services/{service_id}/deploys", json_body=body
        )
        if not result:
            raise WriteError(f"Render refused to start a deploy of {service_id}")
        logger.info(f"Triggered deploy {result.get('id')} for {service_id}")
        return result

    def wait_for_deploy(
        self,
        service_id: str,
        deploy_id: str,
        timeout: int = 900,
        poll_interval: int = 10,
    ) -> Dict[str, Any]:
        """
        Block until a deploy reaches a terminal state.

        Args:
            service_id: The Render service ID.
            deploy_id: The deploy to watch.
            timeout: Seconds to wait before giving up. Default 900 (15 min).
            poll_interval: Seconds between polls. Default 10.

        Returns:
            The final deploy object. Check its ``status``: a failed or canceled
            deploy is returned, not raised.

        Raises:
            ConnectionError: If the deploy is not found or the timeout expires.
        """
        terminal = {
            "live",
            "deactivated",
            "build_failed",
            "update_failed",
            "canceled",
            "pre_deploy_failed",
        }
        deadline = time.monotonic() + timeout
        while True:
            deploy = self.get_deploy(service_id, deploy_id)
            if deploy is None:
                raise ConnectionError(f"Deploy {deploy_id} not found on {service_id}")
            status = deploy.get("status")
            if status in terminal:
                logger.info(f"Deploy {deploy_id} finished: {status}")
                return deploy
            if time.monotonic() >= deadline:
                raise ConnectionError(
                    f"Deploy {deploy_id} still {status!r} after {timeout}s"
                )
            time.sleep(poll_interval)

    # -- custom domains ------------------------------------------------

    @retry_render_operation
    def list_custom_domains(self, service_id: str) -> List[Dict[str, Any]]:
        """
        List a service's custom domains.

        Each carries ``name``, ``domainType`` (``apex`` or ``subdomain``) and
        ``verificationStatus`` (``verified`` or ``unverified``).

        That status covers DNS only, and there is **no certificate field**. A domain
        can read ``verified`` before its TLS certificate is issued, so treat a
        successful HTTPS request to the host as the real readiness signal.
        """
        return list(
            self._paginate(
                f"/services/{service_id}/custom-domains",
                _ITEM_KEYS["custom-domains"],
            )
        )

    @retry_render_operation
    def add_custom_domain(self, service_id: str, name: str) -> Dict[str, Any]:
        """
        Attach a custom domain to a service.

        If the project has a Blueprint, prefer declaring domains there
        (``domains:``), so they are reviewable in git. This does not configure DNS;
        Render does not hold the zone.

        Args:
            service_id: The Render service ID.
            name: The hostname, e.g. "roving.electionprotectiontools.org".

        Returns:
            The created custom-domain object.

        Raises:
            WriteError: If Render rejects the domain (already attached to
                another service, invalid, or not a public suffix).
        """
        try:
            result = self._request(
                "POST", f"/services/{service_id}/custom-domains", json_body={"name": name}
            )
        except ConnectionError as e:
            raise WriteError(f"Render rejected custom domain {name!r}: {e}") from e
        if not result:
            raise WriteError(f"Unexpected empty response adding {name!r}")
        logger.info(f"Added custom domain {name} to {service_id}")
        return result

    @retry_render_operation
    def verify_custom_domain(self, service_id: str, domain_id_or_name: str) -> bool:
        """
        Ask Render to re-check a domain's DNS now, instead of on its own schedule.

        Args:
            service_id: The Render service ID.
            domain_id_or_name: The domain's ID or its hostname.

        Returns:
            True. That means the check was requested, not that it passed: read
            ``verificationStatus`` from ``list_custom_domains`` afterwards.
        """
        self._request(
            "POST",
            f"/services/{service_id}/custom-domains/{domain_id_or_name}/verify",
        )
        return True

    @retry_render_operation
    def delete_custom_domain(self, service_id: str, domain_id_or_name: str) -> bool:
        """
        Detach a custom domain from a service. Returns True.

        Args:
            service_id: The Render service ID.
            domain_id_or_name: The domain's ID or its hostname.
        """
        self._request(
            "DELETE", f"/services/{service_id}/custom-domains/{domain_id_or_name}"
        )
        logger.info(f"Removed custom domain {domain_id_or_name} from {service_id}")
        return True

    # -- environment variables -----------------------------------------

    @retry_render_operation
    def list_env_vars(self, service_id: str) -> List[Dict[str, Any]]:
        """
        List a service's environment variables as ``{"key": ..., "value": ...}``.

        **This returns secret values in plaintext**; Render does not mask them. Don't
        log the result. Use ``env_var_keys`` when you only need the names.
        """
        return list(
            self._paginate(f"/services/{service_id}/env-vars", _ITEM_KEYS["env-vars"])
        )

    def env_var_keys(self, service_id: str) -> set:
        """
        Return the set of env var names configured on a service, without values.

        The values are still fetched from Render, but none reach the caller.
        """
        return {v["key"] for v in self.list_env_vars(service_id) if "key" in v}

    @retry_render_operation
    def set_env_var(self, service_id: str, key: str, value: str) -> Dict[str, Any]:
        """
        Create or update a single environment variable.

        Setting a var triggers a redeploy of the service.

        When the connector has a ``blueprint_path``, this refuses keys that
        ``render.yaml`` declares with a literal ``value:``, because the next push
        would silently revert them. Change those in the Blueprint.

        Args:
            service_id: The Render service ID.
            key: The variable name.
            value: The value to set.

        Returns:
            The updated env var object.

        Raises:
            WriteError: If the key is Blueprint-owned, or Render returns nothing,
                e.g. for an unknown service.
            ConnectionError: If Render rejects the request.
        """
        managed = self._blueprint_managed_keys()
        if key in managed:
            raise WriteError(
                f"{key!r} is declared with a literal value in {self._blueprint_path}. "
                f"Render re-applies Blueprint values on every sync, so this write "
                f"would be reverted by the next push. Edit the Blueprint instead."
            )

        result = self._request(
            "PUT",
            f"/services/{service_id}/env-vars/{key}",
            json_body={"value": value},
        )
        if not result:
            raise WriteError(f"Render refused to set {key!r} on {service_id}")
        logger.info(f"Set env var {key} on {service_id}")
        return result

    @retry_render_operation
    def delete_env_var(self, service_id: str, key: str) -> bool:
        """
        Delete an environment variable. Returns True.

        Args:
            service_id: The Render service ID.
            key: The variable name.

        Raises:
            WriteError: If the key is Blueprint-owned (see ``set_env_var``).
        """
        if key in self._blueprint_managed_keys():
            raise WriteError(
                f"{key!r} is declared in {self._blueprint_path}; the next Blueprint "
                f"sync would recreate it. Remove it from the Blueprint instead."
            )
        self._request("DELETE", f"/services/{service_id}/env-vars/{key}")
        logger.info(f"Deleted env var {key} from {service_id}")
        return True

    # -- workspace -----------------------------------------------------

    @retry_render_operation
    def list_owners(self) -> List[Dict[str, Any]]:
        """
        List the workspaces (Render calls them "owners") this key can reach.

        Each has ``id`` (``tea-...`` for a team, ``usr-...`` for a personal
        account), ``name``, ``type`` and ``email``.
        """
        entries = self._request("GET", "/owners") or []
        return [e.get("owner", e) for e in entries if isinstance(e, dict)]

    def owner_id(self) -> str:
        """
        Return the workspace ID, cached for the life of the connector.

        Log queries are scoped to a workspace, so they need this as well as the
        service ID.

        Raises:
            ConnectionError: If the key reaches no workspace, or more than one
                and none was pinned via ``owner_id`` on the constructor.
        """
        if self._owner_id:
            return self._owner_id

        owners = self.list_owners()
        if not owners:
            raise ConnectionError(
                "This Render key reaches no workspace. It may have been revoked."
            )
        if len(owners) > 1:
            names = ", ".join(f"{o.get('name')} ({o.get('id')})" for o in owners)
            raise ConnectionError(
                f"This key reaches {len(owners)} workspaces ({names}); pass "
                f"owner_id= to the constructor to say which one."
            )
        self._owner_id = owners[0]["id"]
        return self._owner_id

    # -- logs ----------------------------------------------------------

    @retry_render_operation
    def list_logs(
        self,
        resource: str,
        log_type: Optional[str] = None,
        level: Optional[str] = None,
        text: Optional[str] = None,
        limit: int = 100,
        direction: str = "backward",
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        instance: Optional[str] = None,
        status_code: Optional[str] = None,
        method: Optional[str] = None,
        path: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Read a service's logs.

        ``log_type`` picks one of three kinds of log; omit it to get all three
        interleaved:

        * ``app``: what the process wrote to stdout/stderr.
        * ``request``: Render's HTTP access log, one line per request, with
          ``method``, ``path``, ``statusCode`` and response time. A request
          rejected at the edge never reaches the process and appears ONLY here.
        * ``build``: pip/npm output from a deploy's build phase.

        Args:
            resource: The service ID (``srv-...``) whose logs to read.
            log_type: "app", "request" or "build". None for all.
            level: Severity label, e.g. "error", "warning". This is Render's own
                label, not your logger's: anything written to stderr can arrive
                tagged higher than you meant it.
            text: Substring filter, applied server-side.
            limit: Max entries, 1-1000. For more, page with the returned
                ``nextStartTime``/``nextEndTime``.
            direction: "backward" for newest first (the default) or "forward" for
                oldest first.
            start_time: ISO-8601 lower bound. Must be within the 30-day
                retention; Render answers an older one with a 400.
            end_time: ISO-8601 upper bound.
            instance: Restrict to one instance ID, e.g. to read a single
                replica after a crash.
            status_code: HTTP status filter, e.g. "502". Implies request logs.
            method: HTTP method filter, e.g. "POST". Implies request logs.
            path: Request path filter. Implies request logs.

        Returns:
            ``{"logs": [...], "hasMore": bool, "nextStartTime": ...,
            "nextEndTime": ...}``. Each entry carries ``message``,
            ``timestamp``, a ``labels`` list, and ``labels_map``, the same labels
            as a flat dict (added here).

        Raises:
            ValueError: If ``limit`` or ``direction`` is invalid.
        """
        if limit < 1 or limit > LOG_MAX_LIMIT:
            raise ValueError(
                f"limit must be 1-{LOG_MAX_LIMIT}; Render 400s above that. For "
                f"more than {LOG_MAX_LIMIT} entries, page with the returned "
                f"nextStartTime/nextEndTime."
            )
        if direction not in ("backward", "forward"):
            raise ValueError("direction must be 'backward' or 'forward'")

        params: Dict[str, Any] = {
            "ownerId": self.owner_id(),
            "resource": resource,
            "limit": limit,
            "direction": direction,
        }
        for key, value in (
            ("type", log_type),
            ("level", level),
            ("text", text),
            ("startTime", start_time),
            ("endTime", end_time),
            ("instance", instance),
            ("statusCode", status_code),
            ("method", method),
            ("path", path),
        ):
            if value:
                params[key] = value

        result = (
            self._request("GET", "/logs", params=params, timeout=LOG_QUERY_TIMEOUT)
            or {}
        )
        for entry in result.get("logs") or []:
            entry["labels_map"] = {
                label.get("name"): label.get("value")
                for label in entry.get("labels") or []
                if isinstance(label, dict)
            }
        return result

    @retry_render_operation
    def log_label_values(
        self, resource: str, label: str, log_type: Optional[str] = None
    ) -> List[str]:
        """
        List the values a log label takes for a service.

        Use it to see what there is to filter on: which instances have run, which
        status codes have occurred, which hosts answered. An empty list means the
        label does not apply to these logs, not that the query failed. ``path`` is
        empty unless you also pass ``log_type="request"``.

        Args:
            resource: The service ID.
            label: One of "type", "level", "instance", "host", "statusCode",
                "method", "path".
            log_type: Restrict to one log type first.
        """
        params: Dict[str, Any] = {
            "ownerId": self.owner_id(),
            "resource": resource,
            "label": label,
        }
        if log_type:
            params["type"] = log_type
        return (
            self._request(
                "GET", "/logs/values", params=params, timeout=LOG_QUERY_TIMEOUT
            )
            or []
        )

    # -- events and instances ------------------------------------------

    @retry_render_operation
    def list_events(
        self, service_id: str, limit: Optional[int] = 20
    ) -> List[Dict[str, Any]]:
        """
        List a service's event timeline, newest first.

        This is the only place Render records why an instance died (see the module
        docstring). Common types: ``build_started`` / ``build_ended``,
        ``deploy_started`` / ``deploy_ended``, ``server_available``, and
        ``server_failed``, whose ``details.reason`` carries ``oomKilled`` (with the
        memory ceiling it hit) or ``evicted``.

        Args:
            service_id: The Render service ID.
            limit: Maximum events to return (default 20, None = all).

        Returns:
            A list of event objects, each with ``type``, ``timestamp`` and a
            type-specific ``details`` mapping.
        """
        return list(
            self._paginate(
                f"/services/{service_id}/events", _ITEM_KEYS["events"], limit=limit
            )
        )

    @retry_render_operation
    def list_instances(self, service_id: str) -> List[Dict[str, Any]]:
        """
        List the service's currently running instances.

        Each is ``{"id", "createdAt", "status", "ready"}``. ``createdAt`` is when
        the *instance* started, so one much younger than the last deploy means
        something killed and restarted it.
        """
        return self._request("GET", f"/services/{service_id}/instances") or []

    # -- metrics -------------------------------------------------------

    @retry_render_operation
    def metrics(
        self,
        name: str,
        resource: str,
        start_time: Optional[str] = None,
        end_time: Optional[str] = None,
        resolution_seconds: Optional[int] = None,
        **extra: Any,
    ) -> List[Dict[str, Any]]:
        """
        Read one metric series for a resource.

        Read ``memory`` against ``memory-limit`` and ``cpu`` against ``cpu-limit``.
        The limits are set by the service's plan.

        Args:
            name: A metric from ``METRIC_NAMES``. ``http-latency`` also requires
                ``quantile`` (e.g. ``quantile=0.95``) as an extra.
            resource: The service ID (``srv-...``) or database ID (``dpg-...``).
            start_time: ISO-8601 lower bound. Defaults to Render's own window.
            end_time: ISO-8601 upper bound.
            resolution_seconds: Seconds per data point.
            **extra: Any further query parameters the metric needs.

        Returns:
            A list of series, each ``{"labels": [...], "unit": ..., "values":
            [{"timestamp", "value"}, ...]}``. An empty list means the metric
            does not apply to this resource, e.g. ``disk-usage`` with no disk.

        Raises:
            ValueError: If ``name`` is not a known metric.
        """
        if name not in METRIC_NAMES:
            raise ValueError(
                f"{name!r} is not a Render metric; known: {', '.join(METRIC_NAMES)}"
            )
        params: Dict[str, Any] = {"resource": resource}
        if start_time:
            params["startTime"] = start_time
        if end_time:
            params["endTime"] = end_time
        if resolution_seconds:
            params["resolutionSeconds"] = resolution_seconds
        params.update(extra)
        return self._request("GET", f"/metrics/{name}", params=params) or []

    def peak_memory(self, service_id: str, **kwargs: Any) -> Dict[str, Any]:
        """
        Compare peak memory use with the limit that would OOM-kill the service.

        Args:
            service_id: The Render service ID.
            **kwargs: Passed through to ``metrics`` (``start_time`` etc.).

        Returns:
            ``{"peak_bytes", "limit_bytes", "pct_of_limit", "samples"}``.
            ``pct_of_limit`` is None when either series came back empty.
        """
        used = self.metrics("memory", service_id, **kwargs)
        ceiling = self.metrics("memory-limit", service_id, **kwargs)

        values = [
            point.get("value")
            for series in used
            for point in series.get("values") or []
            if point.get("value") is not None
        ]
        limits = [
            point.get("value")
            for series in ceiling
            for point in series.get("values") or []
            if point.get("value")
        ]
        peak = max(values) if values else None
        limit = max(limits) if limits else None
        return {
            "peak_bytes": peak,
            "limit_bytes": limit,
            "pct_of_limit": (100.0 * peak / limit) if peak and limit else None,
            "samples": len(values),
        }

    # -- service lifecycle ---------------------------------------------

    @retry_render_operation
    def restart_service(self, service_id: str) -> bool:
        """
        Restart a service's instances without rebuilding.

        It does not pick up a new commit; use ``trigger_deploy`` for that.

        Returns:
            True. The new instance is not ready yet at that point; watch
            ``list_instances`` or the ``server_available`` event.
        """
        self._request("POST", f"/services/{service_id}/restart")
        logger.info(f"Restarted {service_id}")
        return True

    @retry_render_operation
    def suspend_service(self, service_id: str) -> bool:
        """
        Stop a service running, without deleting it. Returns True.

        Reverse it with ``resume_service``. The service keeps its ID, env vars,
        domains and history, which is why this connector offers no delete. While
        suspended it does not answer, so a webhook receiver loses inbound data.
        """
        self._request("POST", f"/services/{service_id}/suspend")
        logger.info(f"Suspended {service_id}")
        return True

    @retry_render_operation
    def resume_service(self, service_id: str) -> bool:
        """Resume a suspended service. Returns True."""
        self._request("POST", f"/services/{service_id}/resume")
        logger.info(f"Resumed {service_id}")
        return True

    @retry_render_operation
    def scale_service(self, service_id: str, num_instances: int) -> bool:
        """
        Set the number of running instances. Returns True.

        ⚠ Billing is per instance: three instances of a $25/month plan cost
        $75/month.

        The service must tolerate running more than once. A webhook receiver that
        dedupes in process memory, or a job holding a singleton lock, does not.

        Args:
            service_id: The Render service ID.
            num_instances: How many instances to run.

        Raises:
            ValueError: If num_instances is below 1.
        """
        if num_instances < 1:
            raise ValueError(
                "num_instances must be at least 1; use suspend_service to stop "
                "a service, which is reversible and keeps its configuration."
            )
        self._request(
            "POST",
            f"/services/{service_id}/scale",
            json_body={"numInstances": num_instances},
        )
        logger.info(f"Scaled {service_id} to {num_instances} instance(s)")
        return True

    @retry_render_operation
    def update_service(self, service_id: str, **fields: Any) -> Dict[str, Any]:
        """
        Patch a service's configuration.

        This covers the plan, build and start commands, health check path and IP
        allow list. ⚠ Changing ``plan`` changes the monthly cost and the memory
        ceiling.

        ⚠ On a Blueprint-managed service, anything ``render.yaml`` declares is
        re-applied on the next sync, and ``blueprint_path`` does not guard these
        fields. Edit the file instead.

        Args:
            service_id: The Render service ID.
            **fields: Fields to patch, in Render's own camelCase, e.g.
                ``serviceDetails={"plan": "pro"}`` or ``branch="main"``.

        Returns:
            The updated service object.

        Raises:
            WriteError: If no fields are given or Render rejects the patch.
        """
        if not fields:
            raise WriteError("update_service called with nothing to change")
        try:
            result = self._request(
                "PATCH", f"/services/{service_id}", json_body=fields
            )
        except ConnectionError as e:
            raise WriteError(f"Render rejected the update to {service_id}: {e}") from e
        if not result:
            raise WriteError(f"Render refused to update {service_id}")
        logger.info(f"Updated {service_id}: {sorted(fields)}")
        return result

    @retry_render_operation
    def cancel_deploy(self, service_id: str, deploy_id: str) -> bool:
        """Cancel a deploy that is still building or updating. Returns True."""
        self._request(
            "POST", f"/services/{service_id}/deploys/{deploy_id}/cancel"
        )
        logger.info(f"Cancelled deploy {deploy_id} on {service_id}")
        return True

    @retry_render_operation
    def rollback_deploy(self, service_id: str, deploy_id: str) -> Dict[str, Any]:
        """
        Roll a service back to an earlier deploy.

        Render creates a NEW deploy that restores the old image, so a rollback can
        itself be rolled back.

        ⚠ Only the code moves. Env vars, plan and domains stay as they are now, so
        this does not undo a bad env-var write. On a Blueprint-managed service, the
        next push re-syncs ``render.yaml`` and can bring the change back.

        The route takes the deploy ID in the body; ``/deploys/{id}/rollback`` does
        not exist.

        Args:
            service_id: The Render service ID.
            deploy_id: The deploy to roll back TO, from ``list_deploys``.

        Returns:
            The new deploy object created by the rollback.

        Raises:
            WriteError: If Render rejects the rollback.
        """
        try:
            result = self._request(
                "POST",
                f"/services/{service_id}/rollback",
                json_body={"deployId": deploy_id},
            )
        except ConnectionError as e:
            raise WriteError(
                f"Render rejected rolling {service_id} back to {deploy_id}: {e}"
            ) from e
        if not result:
            raise WriteError(
                f"Render refused to roll {service_id} back to {deploy_id}. A "
                f"deploy that never went live, or whose image has been pruned, "
                f"cannot be rolled back to."
            )
        logger.info(f"Rolled {service_id} back to {deploy_id}")
        return result

    # -- service creation ----------------------------------------------

    @retry_render_operation
    def create_service(
        self,
        name: str,
        service_type: str,
        repo: str,
        owner_id: Optional[str] = None,
        branch: str = "master",
        runtime: str = "python",
        plan: str = "starter",
        region: str = "oregon",
        build_command: str = "",
        start_command: str = "",
        root_dir: str = "",
        env_vars: Optional[Dict[str, str]] = None,
        auto_deploy: bool = True,
        health_check_path: str = "",
        **extra: Any,
    ) -> Dict[str, Any]:
        """
        Create a new Render service.

        ⚠ **This starts a recurring monthly charge**, and nothing on the platform
        reminds anyone that a service exists. Render has no billing endpoint.

        If the project has a Blueprint, declare the service in ``render.yaml``
        instead, where it is reviewable in git. Creating it here would add a second,
        undeclared service next to the declared one, and a second bill.

        Args:
            name: Service name. Also the default ``onrender.com`` hostname.
            service_type: "web_service", "background_worker", "private_service",
                "static_site" or "cron_job".
            repo: GitHub clone URL.
            owner_id: Workspace to create in. Defaults to this key's workspace.
            branch: Branch to deploy. Default "master".
            runtime: "python", "node", "docker", "ruby", "go", "rust", "elixir",
                "image".
            plan: Instance plan, which sets the monthly cost. Default "starter".
            region: Render region. Default "oregon", where our other services
                run; another region adds latency to a shared database.
            build_command: e.g. "pip install -r requirements.txt".
            start_command: e.g. "gunicorn app:app --bind 0.0.0.0:$PORT".
            root_dir: Subdirectory to build from, for a monorepo.
            env_vars: ``{key: value}`` set at creation.
            auto_deploy: Deploy on every push to the branch. Default True.
            health_check_path: Path Render probes, e.g. "/health". Set it on any
                web service: without one, Render calls a process "up" if it
                merely accepted the port.
            **extra: Further ``serviceDetails`` fields.

        Returns:
            The created service object, with its first deploy already started.

        Raises:
            WriteError: If Render rejects the creation.
        """
        specific: Dict[str, Any] = {}
        if build_command:
            specific["buildCommand"] = build_command
        if start_command:
            specific["startCommand"] = start_command

        details: Dict[str, Any] = {
            "runtime": runtime,
            "plan": plan,
            "region": region,
            "envSpecificDetails": specific,
        }
        if health_check_path:
            details["healthCheckPath"] = health_check_path
        details.update(extra)

        body: Dict[str, Any] = {
            "type": service_type,
            "name": name,
            "ownerId": owner_id or self.owner_id(),
            "repo": repo,
            "branch": branch,
            "autoDeploy": "yes" if auto_deploy else "no",
            "serviceDetails": details,
        }
        if root_dir:
            body["rootDir"] = root_dir
        if env_vars:
            body["envVars"] = [
                {"key": k, "value": v} for k, v in env_vars.items()
            ]

        try:
            result = self._request("POST", "/services", json_body=body)
        except ConnectionError as e:
            raise WriteError(f"Render rejected creating {name!r}: {e}") from e
        if not result:
            raise WriteError(f"Render refused to create {name!r}")

        service = result.get("service", result)
        logger.info(
            f"Created Render service {name!r} ({service.get('id')}), plan {plan}"
        )
        return service

    # -- other resources -----------------------------------------------

    @retry_render_operation
    def list_postgres(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        List managed Postgres databases in the workspace.

        A database bills like a service. Watch ``expiresAt``: a free-tier database
        is deleted on that date, not downgraded.

        Args:
            limit: Maximum databases to return.
        """
        return list(self._paginate("/postgres", _ITEM_KEYS["postgres"], limit=limit))

    @retry_render_operation
    def list_blueprints(self, limit: Optional[int] = None) -> List[Dict[str, Any]]:
        """
        List Blueprints (``render.yaml``-managed groups) in the workspace.

        Check this before any env-var or plan write: a Blueprint whose ``autoSync``
        is true re-applies the file on every push to its branch.

        Args:
            limit: Maximum Blueprints to return.

        Returns:
            A list of Blueprint objects with ``name``, ``repo``, ``branch``,
            ``path``, ``autoSync``, ``status`` (whether the platform currently
            matches the file) and ``lastSync``.
        """
        return list(
            self._paginate("/blueprints", _ITEM_KEYS["blueprints"], limit=limit)
        )

    # -- blueprint awareness -------------------------------------------

    def _blueprint_managed_keys(self) -> set:
        """Keys the Blueprint declares with a literal value (cached)."""
        if self._blueprint_path is None:
            return set()
        if self._blueprint_keys is None:
            self._blueprint_keys = blueprint_literal_keys(self._blueprint_path)
        return self._blueprint_keys


def blueprint_literal_keys(blueprint_path: str) -> set:
    """
    Read a ``render.yaml`` and return the env var keys it owns.

    "Owns" means declared with a literal ``value:``. Render re-applies those on
    every Blueprint sync, so they must not be written through the API. Keys declared
    ``sync: false`` are excluded: Render preserves their values, and writing them
    through the API is the supported way to rotate a secret.

    Args:
        blueprint_path: Path to the render.yaml file.

    Returns:
        The set of owned key names across every service in the file. Empty, with
        a logged warning, if the file does not exist.

    Raises:
        ConfigurationError: If PyYAML is not installed.
    """
    try:
        import yaml
    except ImportError as e:  # pragma: no cover - depends on install extras
        from ..exceptions import ConfigurationError

        raise ConfigurationError(
            "Reading a render.yaml needs PyYAML: pip install pyyaml"
        ) from e

    try:
        with open(blueprint_path, "r", encoding="utf-8") as fh:
            spec = yaml.safe_load(fh) or {}
    except FileNotFoundError:
        logger.warning(f"Blueprint {blueprint_path} not found; no keys are guarded")
        return set()

    keys = set()
    for service in spec.get("services") or []:
        for var in service.get("envVars") or []:
            if not isinstance(var, dict) or "key" not in var:
                continue
            # sync:false means the dashboard holds the value, and Render never
            # overwrites it, so the key is writable.
            if var.get("sync") is False:
                continue
            if "value" in var:
                keys.add(var["key"])
    return keys


def _parse_retry_after(headers: Dict[str, str]) -> int:
    """
    Return how many seconds a Render 429 response asks us to wait.

    ``Ratelimit-Reset`` is a UTC epoch timestamp, not a delta. Falls back to the
    standard Retry-After header, then to 60s.
    """
    reset = headers.get("Ratelimit-Reset") or headers.get("ratelimit-reset")
    if reset:
        try:
            return max(int(reset) - int(time.time()), 1)
        except ValueError:
            pass

    retry_after = headers.get("Retry-After")
    if retry_after:
        try:
            return int(retry_after)
        except ValueError:
            pass

    return 60
