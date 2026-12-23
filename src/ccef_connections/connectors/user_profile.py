"""
User profile connector for CCEF connections library.

Wraps the Power Automate "User Profile Info to API" flow, which answers two
questions from Entra ID: who is this person (manager, job title, department), and
who belongs to a given security group.

The flow is one endpoint that switches on a ``requestType`` field:

* ``{"requestType": "user", "upn": "someone@commoncause.org"}`` returns
  ``requestedUser``, ``managerDisplayName``, ``managerMail``, ``jobTitle``
  and ``state``.
* ``{"requestType": "groupRoster", "groupEmail": "st-nc@commoncause.org"}``
  returns ``groupEmail`` plus ``members``, a list of
  ``{"displayName": ..., "mail": ...}``.

**A 502 is an answer, not an error.** The flow has no error path. A 502
``NoResponse`` means that the address does not resolve in Entra, that the person
has no manager (the top of the org chart), or that the request was malformed. It
repeats identically, so lookups are not retried and return no result instead of
raising.

**``state`` is not always a state.** For non-state staff it carries a department,
such as "Direct Marketing" or "Major Donor". Check it against a real state list,
never for "is non-blank".

Credentials: ``USER_PROFILE_API_URI`` (the flow's direct-invoke URL, which embeds
a SAS signature, so treat it as a secret) and
``USER_PROFILE_API_CREDENTIALS_PASSWORD`` (the automation key, sent as the
``x-automation-key`` header). The key must not go in ``Authorization``: that
collides with the URL's SAS scheme and the gateway rejects the call.
"""

import logging
from typing import Any, Dict, List, Optional

import requests

from ..core.base import BaseConnection
from ..exceptions import ConnectionError

logger = logging.getLogger(__name__)

KEY_HEADER = "x-automation-key"
DEFAULT_TIMEOUT = 120


class UserProfileConnector(BaseConnection):
    """
    Look up staff profiles and security-group rosters via Power Automate.

    Results, including "no answer", are cached per instance until
    ``disconnect()``. Pass ``cache=False`` for a long-lived instance that must
    see live changes.

    Examples:
        >>> connector = UserProfileConnector()
        >>> profile = connector.get_profile("someone@commoncause.org")
        >>> profile["jobTitle"]
        'State Director, NC'
        >>> roster = connector.get_group_roster("st-nc@commoncause.org")

        >>> # Walk upward through the management chain.
        >>> for step in connector.manager_chain("someone@commoncause.org"):
        ...     print(step["jobTitle"])
    """

    def __init__(self, cache: bool = True) -> None:
        """
        Initialize the connector.

        Args:
            cache: Cache profile and roster lookups on this instance.
        """
        super().__init__()
        self._uri: Optional[str] = None
        self._key: Optional[str] = None
        self._cache_enabled = cache
        self._profiles: Dict[str, Optional[Dict[str, Any]]] = {}
        self._rosters: Dict[str, List[str]] = {}

    # ── Connection lifecycle ──────────────────────────────────────────

    def connect(self) -> None:
        """
        Load the flow URL and automation key.

        Makes no live call; the credentials are first tested on first use.

        Raises:
            ConnectionError: If either credential is missing or cannot be loaded.
                A missing one is NOT raised as CredentialError.
        """
        try:
            creds = self._credential_manager.get_user_profile_credentials()
            self._uri = creds["uri"]
            self._key = creds["key"]
            self._is_connected = True
            logger.info("Successfully connected to the user profile flow")
        except Exception as e:
            logger.error(f"Failed to connect to the user profile flow: {str(e)}")
            raise ConnectionError(
                f"Failed to connect to the user profile flow: {str(e)}"
            ) from e

    def disconnect(self) -> None:
        """Clear credentials, cached lookups and connection state."""
        self._uri = None
        self._key = None
        self._profiles.clear()
        self._rosters.clear()
        self._is_connected = False
        logger.debug("Disconnected from the user profile flow")

    def health_check(self) -> bool:
        """
        Return True if connected with a URL and key. Makes no live call, so it does
        not show that the credentials work.
        """
        return bool(self._is_connected and self._uri and self._key)

    # ── Internal helpers ──────────────────────────────────────────────

    def _ensure_connected(self) -> None:
        """Auto-connect if not already connected."""
        if not self._is_connected:
            self.connect()

    def _request(self, body: Dict[str, Any]) -> Optional[Dict[str, Any]]:
        """
        POST one request to the flow.

        Args:
            body: Request body, including its ``requestType``

        Returns:
            Parsed JSON, or None when the flow gives no answer (a 502; see the
            module docstring) or the JSON is not an object.

        Raises:
            ConnectionError: On a network failure, a non-JSON reply, or any other
                HTTP status. A 401 means the key or the URL's SAS signature is
                wrong, most often from a stray quote in a .env file.
        """
        self._ensure_connected()
        try:
            resp = requests.post(
                self._uri,  # type: ignore[arg-type]
                headers={"Content-Type": "application/json", KEY_HEADER: self._key},  # type: ignore[dict-item]
                json=body,
                timeout=DEFAULT_TIMEOUT,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"User profile flow request failed: {e}") from e

        if resp.status_code == 200:
            try:
                payload = resp.json()
            except ValueError as e:
                raise ConnectionError(
                    f"User profile flow returned non-JSON: {resp.text[:200]}"
                ) from e
            return payload if isinstance(payload, dict) else None

        if resp.status_code == 502:
            # Not an error: this is how the flow says "no answer".
            logger.debug(f"User profile flow gave no answer for {body}")
            return None

        raise ConnectionError(
            f"User profile flow returned {resp.status_code}: {resp.text[:300]}"
        )

    # ── Lookups ───────────────────────────────────────────────────────

    def get_profile(self, upn: str) -> Optional[Dict[str, Any]]:
        """
        Look up one person by user principal name (their email address).

        Matching is case-insensitive. Lookups are not retried: a real miss repeats
        identically, and a transient failure cannot be told apart from it.

        Args:
            upn: The person's email address / UPN

        Returns:
            Dict with ``requestedUser``, ``managerDisplayName``,
            ``managerMail``, ``jobTitle`` and ``state``; or None if the address
            does not resolve or the person has no manager.

        Raises:
            ConnectionError: On a network or authorization failure
        """
        key = (upn or "").strip().lower()
        if not key:
            return None
        if self._cache_enabled and key in self._profiles:
            return self._profiles[key]

        result = self._request({"requestType": "user", "upn": upn.strip()})
        if self._cache_enabled:
            self._profiles[key] = result
        return result

    def get_group_roster(self, group_email: str) -> List[str]:
        """
        List the email addresses belonging to a security group.

        Args:
            group_email: The group's address, e.g. ``"st-nc@commoncause.org"``

        Returns:
            Member email addresses, in the order the flow returned them, without
            the group's own. Empty if the group does not resolve or has no
            members.

        Raises:
            ConnectionError: On a network or authorization failure
        """
        key = (group_email or "").strip().lower()
        if not key:
            return []
        if self._cache_enabled and key in self._rosters:
            return self._rosters[key]

        payload = self._request(
            {"requestType": "groupRoster", "groupEmail": group_email.strip()}
        )
        members: List[str] = []
        if payload:
            # Read members[].mail only. The payload also echoes the group's own
            # address, so scanning it for "@" would pick up the group itself.
            for member in payload.get("members") or []:
                if isinstance(member, dict) and member.get("mail"):
                    members.append(str(member["mail"]).strip())
        if self._cache_enabled:
            self._rosters[key] = members
        return members

    def manager_chain(
        self, upn: str, max_hops: int = 8, include_self: bool = True
    ) -> List[Dict[str, Any]]:
        """
        Walk the management chain upward from one person.

        The flow returns only a direct manager, so this costs one lookup per level.

        Args:
            upn: Where to start
            max_hops: Maximum number of lookups (default 8)
            include_self: Include the starting person as the first entry

        Returns:
            List of profile dicts, ordered upward, each with an extra ``upn`` key
            naming the address looked up. The walk stops on a cycle or when a
            lookup gives no answer. The top person's own lookup gives none, so
            they appear only as the last entry's manager.

        Raises:
            ConnectionError: On a network or authorization failure

        Examples:
            >>> chain = connector.manager_chain("someone@commoncause.org")
            >>> [c["jobTitle"] for c in chain]
            ['Program Manager, CO', 'State Director, CO', 'Vice President, States', ...]
        """
        chain: List[Dict[str, Any]] = []
        current = (upn or "").strip()
        seen = set()

        for hop in range(max_hops):
            if not current or current.lower() in seen:
                break
            seen.add(current.lower())
            profile = self.get_profile(current)
            if profile is None:
                break
            if hop > 0 or include_self:
                chain.append({**profile, "upn": current})
            current = str(profile.get("managerMail") or "").strip()

        return chain
