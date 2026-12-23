"""
Action Network connector: read/write access to the Action Network API v2.

Covers People, Tags, Taggings, Events, Attendances, Petitions, Signatures, Forms,
Submissions, Fundraising Pages, Donations, Lists, Messages (including send and
schedule), Wrappers, Custom Fields and Event Campaigns.

Resources are OSDI/HAL+JSON dicts, paginated through ``_links.next.href``.
"""

import logging
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Union

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_action_network_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

ACTION_NETWORK_API_BASE = "https://actionnetwork.org/api/v2"

# Transient gateway errors, retried by _request() for GET, PUT and DELETE only.
#
# The retry is per HTTP request, not per decorated method, so a multi-step method
# never replays a step that already succeeded. Every PUT here sets fields on an
# existing resource and converges on replay, and repeating a DELETE removes nothing
# more. POST is excluded: replaying one can duplicate a signup or an email send.
#
# 500 and 501 are left out: a 500 means AN's own code failed on this request and
# may fail the same way again, and a 501 is a permanent answer.
_TRANSIENT_GATEWAY_STATUSES = frozenset({502, 503, 504})
_REPLAY_SAFE_METHODS = frozenset({"GET", "PUT", "DELETE"})
_GATEWAY_RETRY_DELAYS = (2.0, 5.0)  # seconds before attempts 2 and 3

_TIMESTAMP_FORMATS = (
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M%z",
)


def _utc_timestamp(value: Union[str, datetime]) -> str:
    """
    Render a moment as the ``YYYY-MM-DDTHH:MM:SSZ`` Action Network expects.

    Raises:
        ValueError: If ``value`` has no time zone, or is not a timestamp. AN reads
            a bare time as UTC, so a local one would be hours off.
    """
    if isinstance(value, datetime):
        moment = value
    else:
        for fmt in _TIMESTAMP_FORMATS:
            try:
                # str(datetime) puts a space where isoformat() puts the T.
                moment = datetime.strptime(str(value).strip().replace(" ", "T", 1), fmt)
                break
            except ValueError:
                continue
        else:
            raise ValueError(
                f"{value!r} is not an ISO-8601 timestamp with a time zone. Use a "
                "UTC string such as '2026-10-01T12:00:00Z', one with an offset, "
                "or a timezone-aware datetime."
            )
    if moment.utcoffset() is None:
        raise ValueError(
            f"{value!r} has no time zone, and Action Network would read it as "
            "UTC. Pass a timezone-aware datetime."
        )
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_retry_after(value: Any) -> int:
    """Seconds from a Retry-After header; 1 if it is absent or not a number."""
    try:
        return max(int(value), 1)
    except (TypeError, ValueError):
        return 1


class ActionNetworkConnector(BaseConnection):
    """
    Action Network connector.

    List methods return every page combined. ``**kwargs`` and ``fields`` are sent as
    given, as fields of the resource.

    All methods raise AuthenticationError on a 401, ConnectionError on any other API
    error status, including 404, and RateLimitError if still throttled after 5
    attempts.

    Examples:
        >>> connector = ActionNetworkConnector()
        >>> people = connector.list_people()
        >>> connector.create_person(
        ...     email="activist@example.com",
        ...     given_name="Jane",
        ...     family_name="Doe",
        ...     tags=["volunteer"],
        ... )
    """

    def __init__(self, credential_name: str = "ACTION_NETWORK_API_KEY") -> None:
        """
        Choose the API key to use.

        Args:
            credential_name: Credential name without the ``_PASSWORD`` suffix. An AN
                key reaches only the group it was generated for, so each further
                group needs its own, e.g. ``ACTION_NETWORK_C3_API_KEY``.
        """
        super().__init__()
        self.credential_name = credential_name
        self._api_key: Optional[str] = None

    def connect(self) -> None:
        """
        Load the API key. It is not checked against Action Network; use
        :meth:`health_check` for that. API methods call this themselves if needed.

        Raises:
            CredentialError: If the API key is missing
            ConnectionError: If connection setup fails
        """
        try:
            self._api_key = self._credential_manager.get_action_network_key(self.credential_name)
            self._is_connected = True
            logger.info("Successfully connected to Action Network")
        except CredentialError:
            # Not wrapped in ConnectionError, so callers can catch CredentialError.
            logger.error("Failed to connect to Action Network: credentials missing")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Action Network: {str(e)}")
            raise ConnectionError(
                f"Failed to connect to Action Network: {str(e)}"
            ) from e

    def disconnect(self) -> None:
        """Forget the API key."""
        self._api_key = None
        self._is_connected = False
        logger.debug("Disconnected from Action Network")

    def health_check(self) -> bool:
        """Return True if connected and the API entry point answers, False otherwise."""
        if not self._is_connected or not self._api_key:
            return False
        try:
            self._request("GET", "")
            return True
        except Exception:
            return False

    # -- HTTP helpers ---------------------------------------------------------

    def _get_headers(self) -> Dict[str, str]:
        """Return request headers with the API key."""
        return {
            "OSDI-API-Token": self._api_key or "",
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
        Send a request and map errors to our exceptions.

        Args:
            method: HTTP method (GET, POST, PUT, DELETE)
            path: API path relative to /api/v2 (e.g. '/people')
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None when the body is empty

        Raises:
            AuthenticationError: On 401 responses
            RateLimitError: On 429 responses
            ConnectionError: On other HTTP errors, network failures or a non-JSON
                answer. A 502/503/504 on GET, PUT or DELETE is retried twice first
                (see _TRANSIENT_GATEWAY_STATUSES); on POST it is not.
        """
        if not self._is_connected and not self._api_key:
            self.connect()

        url = f"{ACTION_NETWORK_API_BASE}{path}"
        replay_safe = method.upper() in _REPLAY_SAFE_METHODS
        delays = _GATEWAY_RETRY_DELAYS if replay_safe else ()

        for attempt in range(len(delays) + 1):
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
                    f"Action Network API request failed: {e}"
                ) from e

            if resp.status_code not in _TRANSIENT_GATEWAY_STATUSES:
                break
            if attempt < len(delays):
                logger.warning(
                    "Action Network %s %s returned %s; retrying in %.0fs "
                    "(attempt %d of %d)",
                    method, path, resp.status_code, delays[attempt],
                    attempt + 2, len(delays) + 1,
                )
                time.sleep(delays[attempt])

        if resp.status_code == 401:
            raise AuthenticationError(
                f"Action Network authentication failed ({resp.status_code}): {resp.text}"
            )

        if resp.status_code == 429:
            retry_after = _parse_retry_after(resp.headers.get("Retry-After"))
            raise RateLimitError(
                f"Action Network rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code >= 400:
            raise ConnectionError(
                f"Action Network API error {resp.status_code}: {resp.text}"
            )

        # AN's /send and /schedule answer a success with an empty 200, not a 204.
        # Raising on that would make a caller retry and send the email twice.
        if resp.status_code == 204 or not resp.content:
            return None

        try:
            return resp.json()
        except ValueError as e:
            raise ConnectionError(
                f"Action Network returned a non-JSON {resp.status_code} "
                f"response: {resp.text[:200]}"
            ) from e

    def _paginate(
        self,
        path: str,
        resource_key: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Follow ``_links.next.href`` across pages and return all resources.

        Args:
            path: Initial API path
            resource_key: Key inside ``_embedded`` (e.g. 'osdi:people')
            params: Query parameters for the first request
        """
        results: List[Dict[str, Any]] = []
        current_path = path
        current_params = params

        while True:
            data = self._request("GET", current_path, params=current_params)
            if data is None:
                break

            embedded = data.get("_embedded", {})
            if resource_key in embedded:
                results.extend(embedded[resource_key])

            next_link = data.get("_links", {}).get("next", {}).get("href")
            if not next_link:
                break

            if next_link.startswith(ACTION_NETWORK_API_BASE):
                current_path = next_link[len(ACTION_NETWORK_API_BASE):]
            else:
                current_path = next_link
            current_params = None

        return results

    # -- People ---------------------------------------------------------------

    @retry_action_network_operation
    def list_people(self, **filters: Any) -> List[Dict[str, Any]]:
        """
        List people.

        Args:
            **filters: Query parameters. ``filter`` takes an OData expression, e.g.
                ``filter="phone_number eq '13125550123'"``; ``page`` sets the first
                page to fetch.
        """
        return self._paginate("/people", "osdi:people", params=filters or None)

    @retry_action_network_operation
    def get_person(self, person_id: str) -> Dict[str, Any]:
        """Get a single person by UUID."""
        result = self._request("GET", f"/people/{person_id}")
        return result or {}

    @retry_action_network_operation
    def create_person(
        self,
        email: str,
        given_name: Optional[str] = None,
        family_name: Optional[str] = None,
        tags: Optional[List[str]] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Create a person, or update the one who already has this email address.

        Uses AN's Person Signup Helper (``POST /people``).

        Args:
            email: Email address, which AN matches on
            given_name: First name
            family_name: Last name
            tags: Names of tags to apply
            **kwargs: Additional person fields

        Returns:
            Created or updated person resource
        """
        person: Dict[str, Any] = {
            "email_addresses": [{"address": email}],
        }
        if given_name:
            person["given_name"] = given_name
        if family_name:
            person["family_name"] = family_name
        person.update(kwargs)

        body: Dict[str, Any] = {"person": person}
        if tags:
            body["add_tags"] = tags

        result = self._request("POST", "/people", json_body=body)
        return result or {}

    @retry_action_network_operation
    def update_person(
        self, person_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update a person and return the updated resource.

        ⚠ Including a ``number`` in ``phone_numbers`` replaces the person's phone. To
        change only the SMS status, use :meth:`set_person_phone_status`.
        """
        result = self._request("PUT", f"/people/{person_id}", json_body=fields)
        return result or {}

    @retry_action_network_operation
    def unsubscribe_person(self, person_id: str) -> Dict[str, Any]:
        """
        Unsubscribe a person from email.

        This applies only to the group whose API key is in use. It does not reach other
        groups or networks above it.

        Args:
            person_id: Action Network person UUID

        Returns:
            Updated person resource
        """
        result = self._request(
            "PUT",
            f"/people/{person_id}",
            json_body={
                "email_addresses": [{"status": "unsubscribed"}],
            },
        )
        return result or {}

    @retry_action_network_operation
    def unsubscribe_person_by_email(self, email: str) -> Dict[str, Any]:
        """
        Unsubscribe a person from email by address, without needing their UUID.

        ⚠ If nobody has this address, a new person is created, already unsubscribed.
        As with :meth:`unsubscribe_person`, this applies only to the group whose API key
        is in use.

        Returns:
            Person resource (existing or newly created)
        """
        result = self._request(
            "POST",
            "/people",
            json_body={
                "person": {
                    "email_addresses": [
                        {"address": email, "status": "unsubscribed"},
                    ],
                },
            },
        )
        return result or {}

    # -- Phone / SMS ops --------------------------------------------------------
    #
    # AN behaviour these methods rely on, checked against the live API:
    # - Phones are stored as 11 digits with a leading `1` and no `+`.
    # - `phone_number eq` matches exactly, and a new number is findable quickly.
    # - AN holds one phone per person: a PUT that carries `number` REPLACES it. A
    #   status-only PUT is the safe write.
    # - Changing the phone status leaves the email status alone.

    @retry_action_network_operation
    def find_people_by_phone(self, phone_number: str) -> List[Dict[str, Any]]:
        """
        Find people by exact phone-number match.

        Args:
            phone_number: Phone as AN stores it: 11 digits with a leading ``1`` and
                no ``+`` (e.g. ``13125550123``)

        Returns:
            List of matching person resources (typically 0 or 1)
        """
        return self._paginate(
            "/people",
            "osdi:people",
            params={"filter": f"phone_number eq '{phone_number}'"},
        )

    @retry_action_network_operation
    def get_person_phone(self, person_id: str) -> Optional[Dict[str, Any]]:
        """
        Get a person's phone entry (number, status, number_type).

        AN holds one phone per person, so this is the first ``phone_numbers`` entry.

        Returns:
            The phone entry dict, or None if the person has no phone
        """
        result = self._request("GET", f"/people/{person_id}") or {}
        phones = result.get("phone_numbers") or []
        return phones[0] if phones else None

    @retry_action_network_operation
    def set_person_phone_status(
        self, person_id: str, status: str
    ) -> Dict[str, Any]:
        """
        Set a person's SMS subscription status.

        Sends the status without a number, because a phone PUT that includes a number
        replaces the person's phone. To change the number, use :meth:`update_person`.

        This applies only to the group whose API key is in use, and leaves the email
        status alone.

        Args:
            person_id: Action Network person UUID
            status: ``"subscribed"`` or ``"unsubscribed"``

        Returns:
            Updated person resource
        """
        result = self._request(
            "PUT",
            f"/people/{person_id}",
            json_body={"phone_numbers": [{"status": status}]},
        )
        return result or {}

    # -- Tags -----------------------------------------------------------------

    @retry_action_network_operation
    def list_tags(self) -> List[Dict[str, Any]]:
        """List all tags."""
        return self._paginate("/tags", "osdi:tags")

    @retry_action_network_operation
    def get_tag(self, tag_id: str) -> Dict[str, Any]:
        """Get a single tag by ID."""
        result = self._request("GET", f"/tags/{tag_id}")
        return result or {}

    @retry_action_network_operation
    def create_tag(self, name: str) -> Dict[str, Any]:
        """Create a tag and return it."""
        result = self._request("POST", "/tags", json_body={"name": name})
        return result or {}

    # -- Taggings -------------------------------------------------------------

    @retry_action_network_operation
    def list_taggings(self, tag_id: str) -> List[Dict[str, Any]]:
        """List all taggings for a tag."""
        return self._paginate(
            f"/tags/{tag_id}/taggings", "osdi:taggings"
        )

    @retry_action_network_operation
    def add_tagging(
        self, tag_id: str, person_identifiers: List[str]
    ) -> Dict[str, Any]:
        """
        Tag a person (create a tagging) and return the tagging.

        Args:
            tag_id: Tag UUID
            person_identifiers: Person resource URIs; at least one
        """
        body: Dict[str, Any] = {
            "_links": {
                "osdi:person": {
                    "href": person_identifiers[0],
                },
            },
        }
        if len(person_identifiers) > 1:
            body["_links"]["osdi:person"] = [
                {"href": pid} for pid in person_identifiers
            ]

        result = self._request(
            "POST", f"/tags/{tag_id}/taggings", json_body=body
        )
        return result or {}

    @retry_action_network_operation
    def delete_tagging(self, tag_id: str, tagging_id: str) -> None:
        """Remove a tagging."""
        self._request("DELETE", f"/tags/{tag_id}/taggings/{tagging_id}")

    # -- Events ---------------------------------------------------------------

    @retry_action_network_operation
    def list_events(self) -> List[Dict[str, Any]]:
        """List all events."""
        return self._paginate("/events", "osdi:events")

    @retry_action_network_operation
    def get_event(self, event_id: str) -> Dict[str, Any]:
        """Get a single event by ID."""
        result = self._request("GET", f"/events/{event_id}")
        return result or {}

    @retry_action_network_operation
    def create_event(
        self, title: str, start_date: Optional[str] = None, **kwargs: Any
    ) -> Dict[str, Any]:
        """
        Create an event and return it.

        Args:
            title: Event title
            start_date: ISO-8601 start date/time
            **kwargs: Additional event fields
        """
        body: Dict[str, Any] = {"title": title}
        if start_date:
            body["start_date"] = start_date
        body.update(kwargs)
        result = self._request("POST", "/events", json_body=body)
        return result or {}

    @retry_action_network_operation
    def update_event(
        self, event_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update an event and return it."""
        result = self._request("PUT", f"/events/{event_id}", json_body=fields)
        return result or {}

    # -- Attendances ----------------------------------------------------------

    @retry_action_network_operation
    def list_attendances(self, event_id: str) -> List[Dict[str, Any]]:
        """List attendances for an event."""
        return self._paginate(
            f"/events/{event_id}/attendances", "osdi:attendances"
        )

    @retry_action_network_operation
    def get_attendance(
        self, event_id: str, attendance_id: str
    ) -> Dict[str, Any]:
        """Get a single attendance record."""
        result = self._request(
            "GET", f"/events/{event_id}/attendances/{attendance_id}"
        )
        return result or {}

    @retry_action_network_operation
    def create_attendance(
        self, event_id: str, person_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Record an attendance for an event and return it.

        Args:
            event_id: Event UUID
            person_data: Request body, sent as given: ``{"person": {...}}`` for the
                embedded person signup helper
        """
        result = self._request(
            "POST", f"/events/{event_id}/attendances", json_body=person_data
        )
        return result or {}

    # -- Petitions ------------------------------------------------------------

    @retry_action_network_operation
    def list_petitions(self) -> List[Dict[str, Any]]:
        """List all petitions."""
        return self._paginate("/petitions", "osdi:petitions")

    @retry_action_network_operation
    def get_petition(self, petition_id: str) -> Dict[str, Any]:
        """Get a single petition by ID."""
        result = self._request("GET", f"/petitions/{petition_id}")
        return result or {}

    @retry_action_network_operation
    def create_petition(self, title: str, **kwargs: Any) -> Dict[str, Any]:
        """Create a petition and return it. ``**kwargs`` are additional petition fields."""
        body: Dict[str, Any] = {"title": title}
        body.update(kwargs)
        result = self._request("POST", "/petitions", json_body=body)
        return result or {}

    @retry_action_network_operation
    def update_petition(
        self, petition_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update a petition and return it."""
        result = self._request(
            "PUT", f"/petitions/{petition_id}", json_body=fields
        )
        return result or {}

    # -- Signatures -----------------------------------------------------------

    @retry_action_network_operation
    def list_signatures(self, petition_id: str) -> List[Dict[str, Any]]:
        """List signatures for a petition."""
        return self._paginate(
            f"/petitions/{petition_id}/signatures", "osdi:signatures"
        )

    @retry_action_network_operation
    def get_signature(
        self, petition_id: str, signature_id: str
    ) -> Dict[str, Any]:
        """Get a single signature."""
        result = self._request(
            "GET", f"/petitions/{petition_id}/signatures/{signature_id}"
        )
        return result or {}

    @retry_action_network_operation
    def create_signature(
        self, petition_id: str, person_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Create a signature on a petition and return it.

        ``person_data`` is the request body, as in :meth:`create_attendance`.
        """
        result = self._request(
            "POST",
            f"/petitions/{petition_id}/signatures",
            json_body=person_data,
        )
        return result or {}

    @retry_action_network_operation
    def update_signature(
        self, petition_id: str, signature_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update a signature and return it."""
        result = self._request(
            "PUT",
            f"/petitions/{petition_id}/signatures/{signature_id}",
            json_body=fields,
        )
        return result or {}

    # -- Forms ----------------------------------------------------------------

    @retry_action_network_operation
    def list_forms(self) -> List[Dict[str, Any]]:
        """List all forms."""
        return self._paginate("/forms", "osdi:forms")

    @retry_action_network_operation
    def get_form(self, form_id: str) -> Dict[str, Any]:
        """Get a single form by ID."""
        result = self._request("GET", f"/forms/{form_id}")
        return result or {}

    @retry_action_network_operation
    def create_form(self, title: str, **kwargs: Any) -> Dict[str, Any]:
        """Create a form and return it. ``**kwargs`` are additional form fields."""
        body: Dict[str, Any] = {"title": title}
        body.update(kwargs)
        result = self._request("POST", "/forms", json_body=body)
        return result or {}

    @retry_action_network_operation
    def update_form(
        self, form_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update a form and return it."""
        result = self._request("PUT", f"/forms/{form_id}", json_body=fields)
        return result or {}

    # -- Submissions ----------------------------------------------------------

    @retry_action_network_operation
    def list_submissions(self, form_id: str) -> List[Dict[str, Any]]:
        """List submissions for a form."""
        return self._paginate(
            f"/forms/{form_id}/submissions", "osdi:submissions"
        )

    @retry_action_network_operation
    def get_submission(
        self, form_id: str, submission_id: str
    ) -> Dict[str, Any]:
        """Get a single submission."""
        result = self._request(
            "GET", f"/forms/{form_id}/submissions/{submission_id}"
        )
        return result or {}

    @retry_action_network_operation
    def create_submission(
        self, form_id: str, person_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Create a submission on a form and return it.

        ``person_data`` is the request body, as in :meth:`create_attendance`.
        """
        result = self._request(
            "POST", f"/forms/{form_id}/submissions", json_body=person_data
        )
        return result or {}

    # -- Fundraising Pages ----------------------------------------------------

    @retry_action_network_operation
    def list_fundraising_pages(self) -> List[Dict[str, Any]]:
        """List all fundraising pages."""
        return self._paginate(
            "/fundraising_pages", "osdi:fundraising_pages"
        )

    @retry_action_network_operation
    def get_fundraising_page(self, page_id: str) -> Dict[str, Any]:
        """Get a single fundraising page by ID."""
        result = self._request("GET", f"/fundraising_pages/{page_id}")
        return result or {}

    @retry_action_network_operation
    def create_fundraising_page(
        self, title: str, **kwargs: Any
    ) -> Dict[str, Any]:
        """Create a fundraising page and return it. ``**kwargs`` are additional fields."""
        body: Dict[str, Any] = {"title": title}
        body.update(kwargs)
        result = self._request(
            "POST", "/fundraising_pages", json_body=body
        )
        return result or {}

    @retry_action_network_operation
    def update_fundraising_page(
        self, page_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update a fundraising page and return it."""
        result = self._request(
            "PUT", f"/fundraising_pages/{page_id}", json_body=fields
        )
        return result or {}

    # -- Donations ------------------------------------------------------------

    @retry_action_network_operation
    def list_donations(
        self, fundraising_page_id: str
    ) -> List[Dict[str, Any]]:
        """List donations for a fundraising page."""
        return self._paginate(
            f"/fundraising_pages/{fundraising_page_id}/donations",
            "osdi:donations",
        )

    @retry_action_network_operation
    def get_donation(
        self, fundraising_page_id: str, donation_id: str
    ) -> Dict[str, Any]:
        """Get a single donation."""
        result = self._request(
            "GET",
            f"/fundraising_pages/{fundraising_page_id}/donations/{donation_id}",
        )
        return result or {}

    @retry_action_network_operation
    def create_donation(
        self, fundraising_page_id: str, person_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Create a donation on a fundraising page and return it.

        ``person_data`` is the request body: the person plus the donation fields.
        """
        result = self._request(
            "POST",
            f"/fundraising_pages/{fundraising_page_id}/donations",
            json_body=person_data,
        )
        return result or {}

    # -- Lists ----------------------------------------------------------------

    @retry_action_network_operation
    def list_lists(self) -> List[Dict[str, Any]]:
        """List all lists (queries/segments)."""
        return self._paginate("/lists", "osdi:lists")

    @retry_action_network_operation
    def get_list(self, list_id: str) -> Dict[str, Any]:
        """Get a single list by ID."""
        result = self._request("GET", f"/lists/{list_id}")
        return result or {}

    # -- Messages -------------------------------------------------------------

    @retry_action_network_operation
    def list_messages(self) -> List[Dict[str, Any]]:
        """List all messages."""
        return self._paginate("/messages", "osdi:messages")

    @retry_action_network_operation
    def get_message(self, message_id: str) -> Dict[str, Any]:
        """Get a single message by ID."""
        result = self._request("GET", f"/messages/{message_id}")
        return result or {}

    @retry_action_network_operation
    def create_message(
        self,
        subject: str,
        body: Optional[str] = None,
        targets: Optional[List[Dict[str, Any]]] = None,
        from_email: Optional[str] = None,
        reply_to: Optional[str] = None,
        wrapper_id: Optional[str] = None,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Create a **draft** message. It appears in the Action Network UI but is not sent
        until :meth:`send_message` or :meth:`schedule_message` is called with its id.

        Only ``subject`` is needed to create a draft; AN also requires ``body``,
        ``from`` and ``reply_to`` to send or schedule it. AN allows one POST/PUT that
        sets targets or wrapper every 30 seconds.

        Args:
            subject: Message subject line
            body: Message HTML body
            targets: List of target dicts, each ``{"href": "<query-url>"}``.
                ⚠ If omitted, AN targets the full list. An empty list raises, so that
                a segment matching nobody cannot become a send to everyone.
            from_email: Sender address, sent as ``from`` (a reserved word in Python)
            reply_to: Reply-to address
            wrapper_id: Email wrapper UUID. If omitted, AN uses the organizer's
                default wrapper.
            **kwargs: Additional message fields (e.g. ``name``, ``tag_list``)

        Returns:
            Created message resource

        Raises:
            ValueError: If ``targets`` is an empty list
        """
        if targets is not None and len(targets) == 0:
            raise ValueError(
                "create_message(targets=[]) is ambiguous: Action Network "
                "targets the full list when targets is omitted, so an empty "
                "list would send to everyone. Pass a non-empty target list, "
                "or omit the argument if a full-list send is intended."
            )

        payload: Dict[str, Any] = {"subject": subject}
        if body is not None:
            payload["body"] = body
        if targets is not None:
            payload["targets"] = targets
        if from_email is not None:
            payload["from"] = from_email
        if reply_to is not None:
            payload["reply_to"] = reply_to
        payload.update(kwargs)
        if wrapper_id:
            # Copy, because `_links` may be a dict the caller passed in **kwargs.
            links = dict(payload.get("_links") or {})
            links["osdi:wrapper"] = {
                "href": f"{ACTION_NETWORK_API_BASE}/wrappers/{wrapper_id}"
            }
            payload["_links"] = links
        result = self._request("POST", "/messages", json_body=payload)
        return result or {}

    @retry_action_network_operation
    def update_message(
        self, message_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update a message and return it. AN only accepts this while its status is
        ``draft``, and allows one change to ``targets`` every 30 seconds.
        """
        result = self._request(
            "PUT", f"/messages/{message_id}", json_body=fields
        )
        return result or {}

    def wait_for_targeting(
        self,
        message_id: str,
        timeout: float = 300.0,
        poll_interval: float = 5.0,
    ) -> Dict[str, Any]:
        """
        Wait until a message is ready to send or schedule. Never sends anything.

        AN puts a message in ``calculating`` status after every create, and after an
        update that changes targets, and refuses to send it until it is ``draft`` again
        with ``total_targeted`` above 0.

        Check ``total_targeted`` on the returned message before a real send: it is the
        number of people about to be emailed.

        Args:
            message_id: Message UUID
            timeout: Seconds to wait before giving up. A rate-limited poll backs
                off inside :meth:`get_message` and can run past it.
            poll_interval: Seconds between polls

        Returns:
            The message resource, in ``draft`` status with a non-empty audience

        Raises:
            TimeoutError: If targeting is still calculating after ``timeout``
            ValueError: If the targets resolved to nobody, or the message is no
                longer a draft (already scheduled, sending or sent)
        """
        deadline = time.monotonic() + timeout
        while True:
            message = self.get_message(message_id)
            status = message.get("status")
            if status == "draft":
                if not message.get("total_targeted"):
                    raise ValueError(
                        f"Message {message_id} targets nobody (total_targeted is "
                        f"{message.get('total_targeted')!r}), so Action Network "
                        "will not send it."
                    )
                return message
            if status != "calculating":
                raise ValueError(
                    f"Message {message_id} is {status!r}, not a draft; it cannot "
                    "be sent or scheduled."
                )
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"Action Network was still calculating targets for message "
                    f"{message_id} after {timeout:.0f}s"
                )
            time.sleep(min(poll_interval, remaining))

    @retry_action_network_operation
    def send_message(self, message_id: str) -> Dict[str, Any]:
        """
        ⚠ Send a message to its whole audience now.

        The message must be in ``draft`` status with ``total_targeted`` above 0. AN is
        still calculating targets for a while after a create or update, and sending then
        fails, so call :meth:`wait_for_targeting` first.

        A ConnectionError does not prove that nothing was sent: check the message's
        status before calling this again.

        Args:
            message_id: Message UUID

        Returns:
            AN's response, or {} when it is empty, as it is on success
        """
        result = self._request("POST", f"/messages/{message_id}/send")
        return result or {}

    @retry_action_network_operation
    def schedule_message(
        self, message_id: str, scheduled_start_date: Union[str, datetime]
    ) -> Dict[str, Any]:
        """
        ⚠ Schedule a message for delivery to its whole audience.

        The preconditions are those of :meth:`send_message`.

        Args:
            message_id: Message UUID
            scheduled_start_date: A future time, as a timezone-aware ``datetime`` or
                an ISO-8601 string with ``Z`` or an offset, e.g.
                ``"2026-10-01T12:00:00Z"``. Converted to UTC before sending.

        Returns:
            AN's response, or {} when it is empty, as it is on success

        Raises:
            ValueError: If ``scheduled_start_date`` is not a timestamp, or has no time
                zone (AN would read a local time as UTC and send hours off)
        """
        start = _utc_timestamp(scheduled_start_date)
        result = self._request(
            "POST",
            f"/messages/{message_id}/schedule",
            json_body={"scheduled_start_date": start},
        )
        return result or {}

    # -- Wrappers -------------------------------------------------------------

    @retry_action_network_operation
    def list_wrappers(self) -> List[Dict[str, Any]]:
        """List all email wrappers."""
        return self._paginate("/wrappers", "osdi:wrappers")

    @retry_action_network_operation
    def get_wrapper(self, wrapper_id: str) -> Dict[str, Any]:
        """Get a single wrapper by ID."""
        result = self._request("GET", f"/wrappers/{wrapper_id}")
        return result or {}

    @retry_action_network_operation
    def create_wrapper(self, **kwargs: Any) -> Dict[str, Any]:
        """
        Create an email wrapper and return it.

        Args:
            **kwargs: Wrapper fields (header, footer, etc.)
        """
        result = self._request("POST", "/wrappers", json_body=kwargs)
        return result or {}

    @retry_action_network_operation
    def update_wrapper(
        self, wrapper_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update an email wrapper and return it."""
        result = self._request(
            "PUT", f"/wrappers/{wrapper_id}", json_body=fields
        )
        return result or {}

    # -- Custom Fields (metadata) ---------------------------------------------

    @retry_action_network_operation
    def list_custom_fields(self) -> List[Dict[str, Any]]:
        """List all custom field definitions."""
        return self._paginate("/metadata", "osdi:metadata")

    @retry_action_network_operation
    def get_custom_field(self, field_id: str) -> Dict[str, Any]:
        """Get a single custom field definition by ID."""
        result = self._request("GET", f"/metadata/{field_id}")
        return result or {}

    @retry_action_network_operation
    def create_custom_field(
        self, name: str, format: str, **kwargs: Any
    ) -> Dict[str, Any]:
        """
        Create a custom field definition and return it.

        Args:
            name: Field name
            format: Field format (e.g. 'text', 'number', 'boolean')
            **kwargs: Additional metadata fields
        """
        body: Dict[str, Any] = {"name": name, "format": format}
        body.update(kwargs)
        result = self._request("POST", "/metadata", json_body=body)
        return result or {}

    @retry_action_network_operation
    def update_custom_field(
        self, field_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update a custom field definition and return it."""
        result = self._request(
            "PUT", f"/metadata/{field_id}", json_body=fields
        )
        return result or {}

    # -- Event Campaigns ------------------------------------------------------

    @retry_action_network_operation
    def list_event_campaigns(self) -> List[Dict[str, Any]]:
        """List all event campaigns."""
        return self._paginate(
            "/event_campaigns", "action_network:event_campaigns"
        )

    @retry_action_network_operation
    def get_event_campaign(self, campaign_id: str) -> Dict[str, Any]:
        """Get a single event campaign by ID."""
        result = self._request("GET", f"/event_campaigns/{campaign_id}")
        return result or {}

    @retry_action_network_operation
    def create_event_campaign(
        self, title: str, **kwargs: Any
    ) -> Dict[str, Any]:
        """Create an event campaign and return it. ``**kwargs`` are additional fields."""
        body: Dict[str, Any] = {"title": title}
        body.update(kwargs)
        result = self._request(
            "POST", "/event_campaigns", json_body=body
        )
        return result or {}

    @retry_action_network_operation
    def update_event_campaign(
        self, campaign_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Update an event campaign and return it."""
        result = self._request(
            "PUT", f"/event_campaigns/{campaign_id}", json_body=fields
        )
        return result or {}

    @retry_action_network_operation
    def list_campaign_events(
        self, campaign_id: str
    ) -> List[Dict[str, Any]]:
        """List events in an event campaign."""
        return self._paginate(
            f"/event_campaigns/{campaign_id}/events", "osdi:events"
        )

    @retry_action_network_operation
    def create_campaign_event(
        self, campaign_id: str, event_data: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Create an event within an event campaign and return it."""
        result = self._request(
            "POST",
            f"/event_campaigns/{campaign_id}/events",
            json_body=event_data,
        )
        return result or {}
