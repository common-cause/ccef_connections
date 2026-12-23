"""
Action Builder connector (OSDI API v1.2.0).

Covers campaigns, entity types, connection types, people/entities, tags,
taggings, notes and connections.

There is no endpoint for creating or updating a tagging directly. Tags are
written as ``add_tags`` on the Person Signup Helper (POST .../people) or the
Connection Helper (POST .../connections). To replace a tag value:

    1. ``delete_tagging()`` for each existing tagging.
    2. ``update_entity_with_tags()`` with the new value.

There is no ``remove_tags`` parameter; sending one makes the API return a 500.

Only a 429 is retried. Every other error is raised immediately.
"""

import logging
from typing import Any, Dict, List, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_action_builder_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

ACTION_BUILDER_API_BASE = "https://{subdomain}.actionbuilder.org/api/rest/v1"


class ActionBuilderConnector(BaseConnection):
    """
    Action Builder connector for field organizing and relationship mapping.

    Reads ``ACTION_BUILDER_CREDENTIALS_PASSWORD``, a JSON object with
    ``api_token`` and ``subdomain``. Every ID argument is the resource's UUID,
    which Action Builder also calls its interact_id.

    API methods raise AuthenticationError on 401, RateLimitError on a 429 that
    outlasts the retries, and ConnectionError on anything else, with the HTTP
    status in ``status_code``.

    Examples:
        >>> connector = ActionBuilderConnector()
        >>> connector.connect()
        >>> campaigns = connector.list_campaigns()
        >>> people = connector.list_people(campaign_id="abc123")
    """

    def __init__(self) -> None:
        super().__init__()
        self._api_token: Optional[str] = None
        self._subdomain: Optional[str] = None
        self._base_url: Optional[str] = None

    def connect(self) -> None:
        """
        Load the credentials. Makes no API call, so a bad token is not detected here.

        Raises:
            CredentialError: If credentials are missing or malformed
            ConnectionError: If connection setup fails
        """
        try:
            creds = self._credential_manager.get_action_builder_credentials()
            self._api_token = creds["api_token"]
            self._subdomain = creds["subdomain"]
            self._base_url = ACTION_BUILDER_API_BASE.format(
                subdomain=self._subdomain
            )
            self._is_connected = True
            logger.info("Successfully connected to Action Builder")
        except CredentialError:
            # Not wrapped: CredentialError and ConnectionError are siblings, so
            # wrapping would hide it from `except CredentialError`.
            logger.error("Failed to connect to Action Builder: credentials missing")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Action Builder: {str(e)}")
            raise ConnectionError(
                f"Failed to connect to Action Builder: {str(e)}"
            ) from e

    def disconnect(self) -> None:
        """Clear the credentials from memory."""
        self._api_token = None
        self._subdomain = None
        self._base_url = None
        self._is_connected = False
        logger.debug("Disconnected from Action Builder")

    def health_check(self) -> bool:
        """Return True if connected and a one-row read of campaigns succeeds."""
        if not self._is_connected or not self._api_token:
            return False
        try:
            self._request("GET", "/campaigns", params={"page": 1, "per_page": 1})
            return True
        except Exception:
            return False

    def _get_headers(self) -> Dict[str, str]:
        return {
            "OSDI-Api-Token": self._api_token or "",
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
        Send one request, connecting first if needed.

        Args:
            method: HTTP method (GET, POST, PUT, DELETE)
            path: API path relative to the base URL (e.g. '/campaigns')
            params: Query parameters
            json_body: JSON request body

        Returns:
            Parsed JSON response, or None for 204 No Content

        Raises:
            AuthenticationError: On 401 responses
            RateLimitError: On 429 responses
            ConnectionError: On other HTTP errors or network failures
        """
        if not self._is_connected and not self._api_token:
            self.connect()

        url = f"{self._base_url}{path}"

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
                f"Action Builder API request failed: {e}"
            ) from e

        if resp.status_code == 401:
            raise AuthenticationError(
                f"Action Builder authentication failed ({resp.status_code}): {resp.text}"
            )

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 1))
            raise RateLimitError(
                f"Action Builder rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code == 204:
            return None

        if resp.status_code >= 400:
            raise ConnectionError(
                f"Action Builder API error {resp.status_code}: {resp.text}",
                status_code=resp.status_code,
            )

        return resp.json()

    def _paginate(
        self,
        path: str,
        resource_key: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Collect every page. Action Builder pages by number, not by cursor.

        Args:
            path: API path
            resource_key: Key inside ``_embedded`` (e.g. 'action_builder:entities')
            params: Additional query parameters

        Returns:
            Combined list of the resources on all pages
        """
        results: List[Dict[str, Any]] = []
        page = 1

        while True:
            page_params: Dict[str, Any] = {"page": page, "per_page": 25}
            if params:
                page_params.update(params)

            data = self._request("GET", path, params=page_params)
            if data is None:
                break

            embedded = data.get("_embedded", {})
            if resource_key in embedded:
                results.extend(embedded[resource_key])

            total_pages = data.get("total_pages", 1)
            if page >= total_pages:
                break

            page += 1

        return results

    @retry_action_builder_operation
    def list_campaigns(self, modified_since: Optional[str] = None) -> List[Dict[str, Any]]:
        """
        List all campaigns.

        Args:
            modified_since: ISO-8601 datetime; only campaigns modified after it
        """
        params: Dict[str, Any] = {}
        if modified_since:
            params["filter"] = f"modified_date gt '{modified_since}'"
        return self._paginate("/campaigns", "action_builder:campaigns", params or None)

    @retry_action_builder_operation
    def get_campaign(self, campaign_id: str) -> Dict[str, Any]:
        """Get one campaign."""
        result = self._request("GET", f"/campaigns/{campaign_id}")
        return result or {}

    @retry_action_builder_operation
    def list_entity_types(self, campaign_id: str) -> List[Dict[str, Any]]:
        """List a campaign's entity types (read-only in the API)."""
        return self._paginate(
            f"/campaigns/{campaign_id}/entity_types",
            "action_builder:entity_types",
        )

    @retry_action_builder_operation
    def get_entity_type(self, campaign_id: str, type_id: str) -> Dict[str, Any]:
        """Get one entity type."""
        result = self._request(
            "GET", f"/campaigns/{campaign_id}/entity_types/{type_id}"
        )
        return result or {}

    @retry_action_builder_operation
    def list_connection_types(self, campaign_id: str) -> List[Dict[str, Any]]:
        """List a campaign's connection types (read-only in the API)."""
        return self._paginate(
            f"/campaigns/{campaign_id}/connection_types",
            "action_builder:connection_types",
        )

    @retry_action_builder_operation
    def get_connection_type(self, campaign_id: str, type_id: str) -> Dict[str, Any]:
        """Get one connection type."""
        result = self._request(
            "GET", f"/campaigns/{campaign_id}/connection_types/{type_id}"
        )
        return result or {}

    @retry_action_builder_operation
    def list_people(
        self, campaign_id: str, modified_since: Optional[str] = None, **filters: Any
    ) -> List[Dict[str, Any]]:
        """
        List all people/entities in a campaign.

        Args:
            campaign_id: Campaign UUID
            modified_since: ISO-8601 datetime; only entities modified after it.
                Replaces any ``filter`` passed in ``filters``.
            **filters: Additional query parameters
        """
        params: Dict[str, Any] = dict(filters)
        if modified_since:
            params["filter"] = f"modified_date gt '{modified_since}'"
        return self._paginate(
            f"/campaigns/{campaign_id}/people",
            "osdi:people",
            params or None,
        )

    @retry_action_builder_operation
    def get_person(self, campaign_id: str, person_id: str) -> Dict[str, Any]:
        """Get one person/entity."""
        result = self._request(
            "GET", f"/campaigns/{campaign_id}/people/{person_id}"
        )
        return result or {}

    @retry_action_builder_operation
    def create_person(self, campaign_id: str, **fields: Any) -> Dict[str, Any]:
        """
        Create a person/entity. Use ``insert_entity`` to set tags as well.

        Args:
            campaign_id: Campaign UUID
            **fields: OSDI person fields, sent under ``person``

        Returns:
            Created person/entity resource
        """
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people",
            json_body={"person": fields},
        )
        return result or {}

    @retry_action_builder_operation
    def update_person(
        self, campaign_id: str, person_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update an existing person/entity.

        Args:
            campaign_id: Campaign UUID
            person_id: Person/entity UUID
            fields: Fields to update, sent as the whole request body (not
                nested under ``person``)

        Returns:
            Updated person/entity resource
        """
        result = self._request(
            "PUT",
            f"/campaigns/{campaign_id}/people/{person_id}",
            json_body=fields,
        )
        return result or {}

    @retry_action_builder_operation
    def delete_person(self, campaign_id: str, person_id: str) -> None:
        """Delete a person/entity from a campaign."""
        self._request("DELETE", f"/campaigns/{campaign_id}/people/{person_id}")

    @retry_action_builder_operation
    def list_tags(self, campaign_id: str) -> List[Dict[str, Any]]:
        """List all tags in a campaign."""
        return self._paginate(
            f"/campaigns/{campaign_id}/tags",
            "osdi:tags",
        )

    @retry_action_builder_operation
    def get_tag(self, campaign_id: str, tag_id: str) -> Dict[str, Any]:
        """Get one tag."""
        result = self._request("GET", f"/campaigns/{campaign_id}/tags/{tag_id}")
        return result or {}

    @retry_action_builder_operation
    def create_tag(
        self,
        campaign_id: str,
        name: str,
        section: str,
        field_type: str,
        **kwargs: Any,
    ) -> Dict[str, Any]:
        """
        Create a new tag (field) in a campaign.

        Args:
            campaign_id: Campaign UUID
            name: Tag/field name
            section: Section the tag belongs to
            field_type: Field type (e.g. 'checkbox', 'text')
            **kwargs: Additional tag fields

        Returns:
            Created tag resource
        """
        body: Dict[str, Any] = {
            "name": name,
            "section": section,
            "field_type": field_type,
        }
        body.update(kwargs)
        result = self._request(
            "POST", f"/campaigns/{campaign_id}/tags", json_body=body
        )
        return result or {}

    @retry_action_builder_operation
    def delete_tag(self, campaign_id: str, tag_id: str) -> None:
        """Delete a tag from a campaign."""
        self._request("DELETE", f"/campaigns/{campaign_id}/tags/{tag_id}")

    @retry_action_builder_operation
    def list_taggings(self, campaign_id: str, tag_id: str) -> List[Dict[str, Any]]:
        """
        List all taggings of a tag.

        To create one, send ``add_tags`` (see ``update_entity_with_tags``).
        """
        return self._paginate(
            f"/campaigns/{campaign_id}/tags/{tag_id}/taggings",
            "osdi:taggings",
        )

    @retry_action_builder_operation
    def list_person_taggings(
        self, campaign_id: str, person_id: str
    ) -> List[Dict[str, Any]]:
        """List all taggings on a person/entity."""
        return self._paginate(
            f"/campaigns/{campaign_id}/people/{person_id}/taggings",
            "osdi:taggings",
        )

    @retry_action_builder_operation
    def delete_tagging(
        self, campaign_id: str, tag_id: str, tagging_id: str
    ) -> str:
        """
        Delete a tagging. A 404 counts as success, since the tagging is already gone.

        Returns:
            'ok' if the tagging was deleted, '404' if it was already absent.

        Raises:
            ConnectionError: On any other error, including a timeout. The tagging may
                still be there.
        """
        try:
            self._request(
                "DELETE",
                f"/campaigns/{campaign_id}/tags/{tag_id}/taggings/{tagging_id}",
            )
            return 'ok'
        except ConnectionError as e:
            if e.status_code == 404:
                logger.debug(
                    f"delete_tagging: tagging {tagging_id} already absent (404)"
                )
                return '404'
            raise

    @retry_action_builder_operation
    def list_connections(
        self, campaign_id: str, person_id: str
    ) -> List[Dict[str, Any]]:
        """List all connections of a person/entity."""
        return self._paginate(
            f"/campaigns/{campaign_id}/people/{person_id}/connections",
            "action_builder:connections",
        )

    @retry_action_builder_operation
    def get_connection(
        self, campaign_id: str, person_id: str, connection_id: str
    ) -> Dict[str, Any]:
        """Get one connection of a person/entity."""
        result = self._request(
            "GET",
            f"/campaigns/{campaign_id}/people/{person_id}/connections/{connection_id}",
        )
        return result or {}

    @retry_action_builder_operation
    def update_entity_with_tags(
        self,
        campaign_id: str,
        entity_interact_id: str,
        add_tags: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """
        Add tags to an existing entity via the Person Signup Helper.

        Sending the entity's interact_id as the identifier is what makes the
        helper update it instead of creating a new entity. To replace a tag
        value, call delete_tagging() on each old tagging first.

        Args:
            campaign_id: Campaign UUID
            entity_interact_id: Entity interact_id, without the
                ``action_builder:`` prefix
            add_tags: List of tag dicts, each with keys:
                ``action_builder:section``, ``action_builder:field``, ``name``

        Returns:
            Response dict from the API
        """
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people",
            json_body={
                "person": {
                    "identifiers": [f"action_builder:{entity_interact_id}"]
                },
                "add_tags": add_tags,
            },
        )
        return result or {}

    @retry_action_builder_operation
    def insert_entity(
        self,
        campaign_id: str,
        person_data: Dict[str, Any],
        add_tags: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """
        Create a new entity via the Person Signup Helper, optionally with tags.

        Args:
            campaign_id: Campaign UUID
            person_data: OSDI person fields (given_name, family_name,
                email_addresses, phone_numbers, postal_addresses, etc.). Without
                ``identifiers``, the helper creates a new entity.
            add_tags: Tag dicts, as in ``update_entity_with_tags``

        Returns:
            Response dict from the API
        """
        body: Dict[str, Any] = {"person": person_data}
        if add_tags:
            body["add_tags"] = add_tags
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people",
            json_body=body,
        )
        return result or {}

    @retry_action_builder_operation
    def append_note(
        self,
        campaign_id: str,
        entity_interact_id: str,
        section: str,
        field: str,
        name: str,
        note_body: str,
    ) -> Dict[str, Any]:
        """
        Append a note to an existing entity via the Person Signup Helper.

        Notes are a tag field_type in Action Builder. Each call adds a new note;
        it does not overwrite existing notes on the same field.

        Args:
            campaign_id: Campaign UUID
            entity_interact_id: Entity interact_id, without the
                ``action_builder:`` prefix
            section: Section the note field belongs to (e.g. ``'Outreach'``)
            field: Note field name (e.g. ``'Contact Notes'``)
            name: Short label / subject for the note
            note_body: Full text of the note

        Returns:
            Response dict from the API
        """
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people",
            json_body={
                "person": {
                    "identifiers": [f"action_builder:{entity_interact_id}"]
                },
                "add_tags": [
                    {
                        "action_builder:section": section,
                        "action_builder:field": field,
                        "name": name,
                        "action_builder:note_response": note_body,
                    }
                ],
            },
        )
        return result or {}

    @retry_action_builder_operation
    def create_connection(
        self,
        campaign_id: str,
        person_id: str,
        connected_person_id: str,
        add_tags: Optional[List[Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """
        Connect two entities via the Connection Helper.

        If they are already connected, the existing connection is updated and the
        tags are added to it.

        Args:
            campaign_id: Campaign UUID
            person_id: One side of the connection (entity UUID)
            connected_person_id: Other side of the connection (entity UUID)
            add_tags: Tag dicts, as in ``update_entity_with_tags``

        Returns:
            Connection resource
        """
        body: Dict[str, Any] = {
            "connection": {
                "person_id": connected_person_id,
            },
        }
        if add_tags:
            body["add_tags"] = add_tags
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people/{person_id}/connections",
            json_body=body,
        )
        return result or {}

    @retry_action_builder_operation
    def update_connection_with_tags(
        self,
        campaign_id: str,
        person_id: str,
        connected_person_id: str,
        add_tags: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """
        Add tags to the connection between two entities.

        This is the same request as ``create_connection``, so it creates the
        connection if there isn't one.

        Args:
            campaign_id: Campaign UUID
            person_id: One side of the connection (entity UUID)
            connected_person_id: Other side of the connection (entity UUID)
            add_tags: Tag dicts, as in ``update_entity_with_tags``

        Returns:
            Connection resource
        """
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people/{person_id}/connections",
            json_body={
                "connection": {
                    "person_id": connected_person_id,
                },
                "add_tags": add_tags,
            },
        )
        return result or {}

    @retry_action_builder_operation
    def append_connection_note(
        self,
        campaign_id: str,
        person_id: str,
        connected_person_id: str,
        section: str,
        field: str,
        name: str,
        note_body: str,
    ) -> Dict[str, Any]:
        """
        Append a note to the connection between two entities.

        Creates the connection if there isn't one.

        Args:
            campaign_id: Campaign UUID
            person_id: One side of the connection (entity UUID)
            connected_person_id: Other side of the connection (entity UUID)
            section: Section the note field belongs to
            field: Note field name
            name: Short label / subject for the note
            note_body: Full text of the note

        Returns:
            Response dict from the API
        """
        result = self._request(
            "POST",
            f"/campaigns/{campaign_id}/people/{person_id}/connections",
            json_body={
                "connection": {
                    "person_id": connected_person_id,
                },
                "add_tags": [
                    {
                        "action_builder:section": section,
                        "action_builder:field": field,
                        "name": name,
                        "action_builder:note_response": note_body,
                    }
                ],
            },
        )
        return result or {}

    @retry_action_builder_operation
    def update_connection(
        self,
        campaign_id: str,
        person_id: str,
        connection_id: str,
        inactive: bool,
    ) -> Dict[str, Any]:
        """
        Mark a connection inactive (``inactive=True``) or reactivate it (``False``).

        Returns:
            Updated connection resource
        """
        result = self._request(
            "PUT",
            f"/campaigns/{campaign_id}/people/{person_id}/connections/{connection_id}",
            json_body={"inactive": inactive},
        )
        return result or {}
