"""
Asana connector (REST API v1.0): tasks, projects, sections and workspaces.

Reads list every task in a project, for syncs that flatten them downstream.
Writes work at the task level, plus creating sections.

Only a 429 is retried. Asana sends it instead of processing the request, so a
retried POST cannot create a duplicate.

By default Asana returns compact stubs, so ask for fields with ``opt_fields``
(see ``DEFAULT_TASK_FIELDS``). In custom fields, ``display_value`` is a string
rendering that works for every field type; syncs should read that one.

Asana answers 402 Payment Required when a premium endpoint or parameter is used on
a free workspace. The connector raises that as a ConnectionError that says so.
"""

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional, Union

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_asana_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

ASANA_API_BASE = "https://app.asana.com/api/1.0"

# Fields requested on task pulls unless the caller overrides them.
# Dot notation reaches nested fields; Asana always returns gid.
DEFAULT_TASK_FIELDS = (
    "name,notes,completed,completed_at,created_at,modified_at,due_on,"
    "due_at,start_on,assignee.name,assignee.email,memberships.section.name,"
    "memberships.project.name,tags.name,custom_fields,num_subtasks,"
    "parent.gid,parent.name,permalink_url"
)


def _iso(value: Union[str, datetime]) -> str:
    if isinstance(value, datetime):
        return value.isoformat()
    return value


class AsanaConnector(BaseConnection):
    """
    Asana connector for task, project, and workspace access.

    Reads a Personal Access Token from ASANA_API_KEY_PASSWORD. A PAT works on
    every Asana plan and sees the projects its user can see. All GIDs are
    opaque strings.

    Methods return the contents of Asana's ``data`` envelope, and list methods
    follow every page.

    Examples:
        >>> with AsanaConnector() as asana:
        ...     projects = asana.get_projects(workspace_gid="12345")
        ...     tasks = asana.get_project_tasks(projects[0]["gid"])
        ...     task = asana.create_task("Ship it", project_gid=projects[0]["gid"])
        ...     asana.complete_task(task["gid"])
    """

    def __init__(self) -> None:
        super().__init__()
        self._api_key: Optional[str] = None
        self._session: Optional[requests.Session] = None
        self._user_gid: Optional[str] = None
        self._user_name: Optional[str] = None

    def connect(self) -> None:
        """
        Load the PAT and validate it with GET /users/me.

        Raises:
            CredentialError: If the PAT is missing
            AuthenticationError: If Asana rejects the PAT
            ConnectionError: If validation fails for any other reason
        """
        try:
            self._api_key = self._credential_manager.get_asana_api_key()
        except CredentialError:
            logger.error("Failed to connect to Asana: ASANA_API_KEY credential missing")
            raise

        self._session = requests.Session()
        self._session.headers.update(self._get_headers())

        try:
            body = self._request("GET", "/users/me")
            user = body.get("data") or {}
            self._user_gid = user.get("gid")
            self._user_name = user.get("name")
            self._is_connected = True
            logger.info(
                f"Successfully connected to Asana as {self._user_name} "
                f"(gid {self._user_gid})"
            )
        except AuthenticationError:
            self._teardown()
            logger.error("Failed to connect to Asana: PAT rejected")
            raise
        except Exception as e:
            self._teardown()
            logger.error(f"Failed to connect to Asana: {e}")
            raise ConnectionError(f"Failed to connect to Asana: {e}") from e

    def disconnect(self) -> None:
        """Close the HTTP session and clear the PAT from memory."""
        self._teardown()
        logger.debug("Disconnected from Asana")

    def _teardown(self) -> None:
        if self._session is not None:
            self._session.close()
        self._session = None
        self._api_key = None
        self._user_gid = None
        self._user_name = None
        self._is_connected = False

    def health_check(self) -> bool:
        """Return True if connected and GET /users/me succeeds."""
        if not self._is_connected or not self._api_key:
            return False
        try:
            self._request("GET", "/users/me")
            return True
        except Exception:
            return False

    def _get_headers(self) -> Dict[str, str]:
        return {
            "Authorization": f"Bearer {self._api_key or ''}",
            "Accept": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Dict[str, Any]:
        """
        Send one request, connecting first if needed.

        Args:
            method: HTTP method (GET / POST / PUT / DELETE)
            path: API path relative to /api/1.0 (e.g. '/workspaces')
            params: Query parameters
            json_body: JSON request body, including the ``{"data": {...}}``
                envelope

        Returns:
            The whole parsed body: the ``data`` envelope, plus ``next_page`` on
            paginated endpoints. Callers unwrap ``data``.

        Raises:
            AuthenticationError: On 401 responses
            RateLimitError: On 429 responses (retry_after from Retry-After)
            ConnectionError: On 402 (paid-tier feature on a free workspace),
                other HTTP errors, or network failures
        """
        if not self._is_connected and self._session is None:
            self.connect()

        session = self._session
        if session is None:
            raise ConnectionError("Asana connector is not connected")

        url = f"{ASANA_API_BASE}{path}"

        try:
            resp = session.request(
                method, url, params=params, json=json_body, timeout=30
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Asana API request failed: {e}") from e

        if resp.status_code == 401:
            raise AuthenticationError(
                f"Asana authentication failed ({resp.status_code}): "
                f"{self._extract_error(resp)}"
            )

        if resp.status_code == 402:
            raise ConnectionError(
                "Asana returned 402 Payment Required: this request uses a "
                "paid-tier Asana feature on a free workspace "
                f"({self._extract_error(resp)})"
            )

        if resp.status_code == 429:
            retry_after = _parse_retry_after(resp.headers)
            raise RateLimitError(
                f"Asana rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code >= 400:
            raise ConnectionError(
                f"Asana API error {resp.status_code}: {self._extract_error(resp)}"
            )

        return resp.json()

    @staticmethod
    def _extract_error(resp: requests.Response) -> str:
        """Pull the first message from Asana's errors envelope, else raw text."""
        try:
            return str(resp.json()["errors"][0]["message"])
        except Exception:
            return resp.text

    def _paginate(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Collect the ``data`` items of every page, following offset tokens.

        Always sends an explicit ``limit``: without one, some Asana endpoints cut
        off at about 1,000 rows instead of returning ``next_page``. Offset tokens
        expire, and one that expires mid-listing fails the whole call.

        Args:
            path: API path to list
            params: Query parameters for the first request
        """
        results: List[Dict[str, Any]] = []
        current_params: Dict[str, Any] = dict(params) if params else {}
        current_params.setdefault("limit", 100)

        while True:
            body = self._request("GET", path, params=current_params)
            results.extend(body.get("data") or [])

            next_page = body.get("next_page")
            offset = next_page.get("offset") if next_page else None
            if not offset:
                break
            current_params = dict(current_params)
            current_params["offset"] = offset

        return results

    @retry_asana_operation
    def get_workspaces(self) -> List[Dict[str, Any]]:
        """List all workspaces visible to the PAT."""
        return self._paginate("/workspaces")

    @retry_asana_operation
    def get_projects(
        self,
        workspace_gid: str,
        archived: Optional[bool] = None,
    ) -> List[Dict[str, Any]]:
        """
        List projects in a workspace.

        Args:
            workspace_gid: Workspace GID
            archived: True for only archived projects, False for only active
                ones, None for both
        """
        params: Dict[str, Any] = {"workspace": workspace_gid}
        if archived is not None:
            params["archived"] = "true" if archived else "false"
        return self._paginate("/projects", params=params)

    @retry_asana_operation
    def get_project(
        self,
        project_gid: str,
        opt_fields: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Get a single project's metadata.

        Args:
            project_gid: Project GID
            opt_fields: Comma-separated fields to include (dot notation for
                nested fields, e.g. 'custom_field_settings.custom_field.name')
        """
        params = {"opt_fields": opt_fields} if opt_fields else None
        body = self._request("GET", f"/projects/{project_gid}", params=params)
        return body.get("data") or {}

    @retry_asana_operation
    def get_sections(self, project_gid: str) -> List[Dict[str, Any]]:
        """List the sections in a project."""
        return self._paginate(f"/projects/{project_gid}/sections")

    @retry_asana_operation
    def get_project_tasks(
        self,
        project_gid: str,
        opt_fields: str = DEFAULT_TASK_FIELDS,
        modified_since: Optional[Union[str, datetime]] = None,
        completed_since: Optional[Union[str, datetime]] = None,
    ) -> List[Dict[str, Any]]:
        """
        List all tasks in a project.

        Args:
            project_gid: Project GID
            opt_fields: Comma-separated fields to request per task
            modified_since: Only tasks modified at/after this time
                (ISO-8601 string or datetime)
            completed_since: Only incomplete tasks or ones completed
                at/after this time (ISO-8601 string or datetime)
        """
        params: Dict[str, Any] = {
            "project": project_gid,
            "opt_fields": opt_fields,
        }
        if modified_since is not None:
            params["modified_since"] = _iso(modified_since)
        if completed_since is not None:
            params["completed_since"] = _iso(completed_since)
        return self._paginate("/tasks", params=params)

    @retry_asana_operation
    def get_task(
        self,
        task_gid: str,
        opt_fields: str = DEFAULT_TASK_FIELDS,
    ) -> Dict[str, Any]:
        """Get a single task. ``opt_fields`` is comma-separated."""
        body = self._request(
            "GET", f"/tasks/{task_gid}", params={"opt_fields": opt_fields}
        )
        return body.get("data") or {}

    @retry_asana_operation
    def get_subtasks(
        self,
        task_gid: str,
        opt_fields: str = DEFAULT_TASK_FIELDS,
    ) -> List[Dict[str, Any]]:
        """List a task's subtasks. ``opt_fields`` is comma-separated."""
        return self._paginate(
            f"/tasks/{task_gid}/subtasks", params={"opt_fields": opt_fields}
        )

    @retry_asana_operation
    def create_task(
        self,
        name: str,
        project_gid: Optional[str] = None,
        section_gid: Optional[str] = None,
        workspace_gid: Optional[str] = None,
        parent_gid: Optional[str] = None,
        notes: Optional[str] = None,
        due_on: Optional[str] = None,
        assignee: Optional[str] = None,
        extra_fields: Optional[Dict[str, Any]] = None,
        opt_fields: str = DEFAULT_TASK_FIELDS,
    ) -> Dict[str, Any]:
        """
        Create a task. It needs a home: a project, parent task, or workspace.

        Args:
            name: Task title
            project_gid: Project to add the task to
            section_gid: Section within project_gid (requires project_gid)
            workspace_gid: Workspace, for tasks homed outside any project
            parent_gid: Parent task, to create a subtask
            notes: Plain-text task description
            due_on: Due date as YYYY-MM-DD
            assignee: Assignee user GID, or 'me'
            extra_fields: Raw fields merged into the request data last, so they
                override the named arguments (e.g. {'custom_fields': {...},
                'due_at': ...})
            opt_fields: Comma-separated fields to include in the returned task

        Returns:
            The created task resource

        Raises:
            ValueError: If no project/parent/workspace is given, or if
                section_gid is given without project_gid
        """
        if not (project_gid or parent_gid or workspace_gid):
            raise ValueError(
                "create_task requires project_gid, parent_gid, or workspace_gid"
            )
        if section_gid and not project_gid:
            raise ValueError("section_gid requires project_gid")

        data: Dict[str, Any] = {"name": name}
        if project_gid:
            data["projects"] = [project_gid]
        if section_gid:
            data["memberships"] = [
                {"project": project_gid, "section": section_gid}
            ]
        if workspace_gid:
            data["workspace"] = workspace_gid
        if parent_gid:
            data["parent"] = parent_gid
        if notes is not None:
            data["notes"] = notes
        if due_on is not None:
            data["due_on"] = due_on
        if assignee is not None:
            data["assignee"] = assignee
        if extra_fields:
            data.update(extra_fields)

        body = self._request(
            "POST",
            "/tasks",
            params={"opt_fields": opt_fields},
            json_body={"data": data},
        )
        return body.get("data") or {}

    @retry_asana_operation
    def update_task(
        self,
        task_gid: str,
        name: Optional[str] = None,
        notes: Optional[str] = None,
        due_on: Optional[str] = None,
        assignee: Optional[str] = None,
        completed: Optional[bool] = None,
        extra_fields: Optional[Dict[str, Any]] = None,
        opt_fields: str = DEFAULT_TASK_FIELDS,
    ) -> Dict[str, Any]:
        """
        Update a task. Only the arguments you provide are sent to Asana.

        None means "leave unchanged". To clear a field, pass a null through
        extra_fields, e.g. ``extra_fields={'due_on': None}``.

        Args:
            task_gid: Task GID
            name: New task title
            notes: New plain-text description
            due_on: New due date as YYYY-MM-DD
            assignee: New assignee user GID, or 'me'
            completed: Mark the task complete (True) or incomplete (False)
            extra_fields: Raw fields merged into the request data last, so they
                override the named arguments
            opt_fields: Comma-separated fields to include in the returned task

        Returns:
            The updated task resource

        Raises:
            ValueError: If no field to update was provided
        """
        data: Dict[str, Any] = {}
        if name is not None:
            data["name"] = name
        if notes is not None:
            data["notes"] = notes
        if due_on is not None:
            data["due_on"] = due_on
        if assignee is not None:
            data["assignee"] = assignee
        if completed is not None:
            data["completed"] = completed
        if extra_fields:
            data.update(extra_fields)
        if not data:
            raise ValueError("update_task called with no fields to update")

        body = self._request(
            "PUT",
            f"/tasks/{task_gid}",
            params={"opt_fields": opt_fields},
            json_body={"data": data},
        )
        return body.get("data") or {}

    def complete_task(self, task_gid: str) -> Dict[str, Any]:
        """Mark a task complete and return the updated task."""
        return self.update_task(task_gid, completed=True)

    @retry_asana_operation
    def add_comment(self, task_gid: str, text: str) -> Dict[str, Any]:
        """Add a plain-text comment to a task and return the created story."""
        body = self._request(
            "POST",
            f"/tasks/{task_gid}/stories",
            json_body={"data": {"text": text}},
        )
        return body.get("data") or {}

    @retry_asana_operation
    def move_task_to_section(
        self, task_gid: str, section_gid: str
    ) -> Dict[str, Any]:
        """
        Move a task to a section (Kanban column).

        The task must already belong to the section's project. Moving it to the
        section it is already in does nothing.

        Returns:
            Empty dict (Asana returns an empty data object)
        """
        body = self._request(
            "POST",
            f"/sections/{section_gid}/addTask",
            json_body={"data": {"task": task_gid}},
        )
        return body.get("data") or {}

    @retry_asana_operation
    def delete_task(self, task_gid: str) -> Dict[str, Any]:
        """
        Delete a task. It goes to Asana's trash, where it can be restored in the
        UI for 30 days.

        Returns:
            Empty dict (Asana returns an empty data object)
        """
        body = self._request("DELETE", f"/tasks/{task_gid}")
        return body.get("data") or {}

    @retry_asana_operation
    def create_section(self, project_gid: str, name: str) -> Dict[str, Any]:
        """Create a section (Kanban column) in a project and return it."""
        body = self._request(
            "POST",
            f"/projects/{project_gid}/sections",
            json_body={"data": {"name": name}},
        )
        return body.get("data") or {}


def _parse_retry_after(headers: Any) -> int:
    """Return the Retry-After header in seconds, or 60 if it is missing or unparseable."""
    retry_after = headers.get("Retry-After")
    if retry_after:
        try:
            return int(retry_after)
        except ValueError:
            pass
    return 60
