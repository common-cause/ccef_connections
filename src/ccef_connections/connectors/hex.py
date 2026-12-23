"""
Hex connector: projects, cells (full CRUD), data connections and project runs over
the Hex public API (https://app.hex.tech/api/v1).

This connector is transport only. Workflow logic (round-trip editing, YAML export
via the Hex CLI, guardrails like "never write to a project we don't own") lives in
the `hex-toolkit` library, which uses this connector. Keep policy out of here.

API quirks (worth re-testing as Hex ships):
- `dataConnectionId` sent when creating a cell is dropped. Attach it afterwards
  with update_cell(). hex-toolkit's create_cell verb does both steps.
- `label` in a PATCH body is silently ignored, so update_cell() can't rename.
- Writing a cell changes its `id` but not its `staticId`. Treat `staticId` as the
  cell's durable identity; it equals `cellId` in the YAML export.
- Rate limits: 60 requests/min per user; 25 concurrent kernels.
"""

import logging
from typing import Any, Dict, Iterator, List, Optional

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_with_backoff
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    RateLimitError,
)

logger = logging.getLogger(__name__)

HEX_API_BASE = "https://app.hex.tech/api/v1"


class HexConnector(BaseConnection):
    """
    Hex REST API connector: projects, cells, and runs.

    Read calls retry with backoff on rate limits and on any connection or HTTP
    error other than 401/403. Write calls (create/update/delete/run/cancel) are
    tried once, because a retried POST can duplicate a cell.

    A 404 is returned as None, not raised, so a list method given an unknown
    project ID returns an empty list.

        >>> with HexConnector() as hex_api:
        ...     projects = hex_api.list_projects()
        ...     cells = hex_api.list_cells(projects[0]["id"])

    Reads a personal access token from HEX_API_KEY_PASSWORD. Tokens are created
    under user settings -> API keys, and the workspace admin must have enabled API
    access.
    """

    def __init__(
        self,
        credential_name: str = "HEX_API_KEY",
        base_url: str = HEX_API_BASE,
    ) -> None:
        """
        Args:
            credential_name: Credential to read the token from. The env var read
                is {credential_name}_PASSWORD.
            base_url: Hex API base URL. The default is the multi-tenant cloud
                instance; override it for single-tenant hosts.
        """
        super().__init__()
        self._credential_name = credential_name
        self._base_url = base_url.rstrip("/")
        self._token: Optional[str] = None

    def connect(self) -> None:
        """
        Load the token. Makes no API call, so a bad token is not detected here.

        Raises:
            CredentialError: If the token is missing
            ConnectionError: If credential lookup fails for any other reason
        """
        try:
            self._token = self._credential_manager.get_hex_api_key(self._credential_name)
            self._is_connected = True
            logger.info(f"Successfully connected to Hex (credential: {self._credential_name})")
        except CredentialError:
            logger.error(f"Failed to connect to Hex: credential {self._credential_name} missing")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Hex: {e}")
            raise ConnectionError(f"Failed to connect to Hex: {e}") from e

    def disconnect(self) -> None:
        """Clear the token from memory."""
        self._token = None
        self._is_connected = False
        logger.debug("Disconnected from Hex")

    def health_check(self) -> bool:
        """Return True if connected and a one-row read of projects succeeds."""
        if not self._is_connected or not self._token:
            return False
        try:
            self._request("GET", "/projects", params={"limit": 1})
            return True
        except Exception:
            return False

    def _get_headers(self) -> Dict[str, str]:
        return {"Authorization": f"Bearer {self._token}"}

    def _request(
        self,
        method: str,
        path: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Dict[str, Any]] = None,
    ) -> Optional[Any]:
        """
        Send one request, connecting first if needed.

        Returns parsed JSON, or None for 204/404.

        Raises:
            AuthenticationError: For 401/403
            RateLimitError: For 429
            ConnectionError: For other 4xx/5xx or network failures
        """
        if not self._is_connected and not self._token:
            self.connect()

        url = f"{self._base_url}{path}"

        try:
            resp = requests.request(
                method,
                url,
                headers=self._get_headers(),
                params=params,
                json=json_body,
                timeout=60,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Hex API request failed: {e}") from e

        if resp.status_code == 429:
            retry_after = _parse_retry_after(resp.headers)
            raise RateLimitError(
                f"Hex rate limit exceeded (60 req/min), retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code == 401:
            raise AuthenticationError(f"Hex authentication failed: {resp.text}")

        if resp.status_code == 403:
            raise AuthenticationError(
                f"Hex authorization failed (token scope / workspace API access?): {resp.text}"
            )

        if resp.status_code in (204, 404):
            return None

        if resp.status_code >= 400:
            raise ConnectionError(f"Hex API error {resp.status_code}: {resp.text}")

        return resp.json()

    def _paginate(
        self,
        path: str,
        params: Optional[Dict[str, Any]] = None,
    ) -> Iterator[Dict[str, Any]]:
        """
        Yield items from every page of a list endpoint.

        Hex list responses look like {"values": [...], "pagination":
        {"before": ..., "after": ...}}. Sending `after` back fetches the next page.
        """
        params = dict(params or {})
        while True:
            page = self._request("GET", path, params=params)
            if not page:
                return
            for item in page.get("values", []):
                yield item
            after = (page.get("pagination") or {}).get("after")
            if not after:
                return
            params["after"] = after

    @retry_with_backoff()
    def list_projects(self, params: Optional[Dict[str, Any]] = None) -> List[Dict[str, Any]]:
        """
        List all projects the token can view.

        On a shared workspace (CC's is TMC's `mvmtcoop`) this includes other
        organizations' projects. Filter by owner/creator before writing anything.

        Args:
            params: Query params passed through to GET /projects
                (e.g. {"limit": 100})
        """
        return list(self._paginate("/projects", params=params))

    @retry_with_backoff()
    def get_project(self, project_id: str) -> Optional[Dict[str, Any]]:
        """Get a project's metadata by UUID, or None if not found."""
        return self._request("GET", f"/projects/{project_id}")

    def create_project(self, title: str, description: Optional[str] = None) -> Dict[str, Any]:
        """
        Create a new (draft, unpublished) project owned by the token's user.

        Returns:
            The created project's metadata dict (includes 'id').
        """
        body: Dict[str, Any] = {"title": title}
        if description is not None:
            body["description"] = description
        result = self._request("POST", "/projects", json_body=body)
        if not result or "id" not in result:
            raise ConnectionError(f"Unexpected response creating project '{title}': {result}")
        logger.info(f"Created Hex project '{title}' ({result['id']})")
        return result

    @retry_with_backoff()
    def list_cells(
        self, project_id: str, params: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """
        List all cells in a project.

        Each cell dict carries id, staticId, cellType, label, and a `contents`
        object with one of sqlCell / codeCell / markdownCell populated. INPUT,
        CHART and MAP cells have all three null: the API does not expose their
        config.

        Args:
            project_id: The project UUID.
            params: Extra query params.
        """
        merged = {"projectId": project_id, **(params or {})}
        return list(self._paginate("/cells", params=merged))

    @retry_with_backoff()
    def get_cell(self, cell_id: str) -> Optional[Dict[str, Any]]:
        """Get a cell by its current `id` (NOT `staticId`), or None if not found."""
        return self._request("GET", f"/cells/{cell_id}")

    @retry_with_backoff()
    def get_cell_output(self, cell_id: str) -> Optional[Any]:
        """Get a cell's output from its latest run by `id`, or None if there is none."""
        return self._request("GET", f"/cells/{cell_id}/output")

    def create_cell(
        self,
        project_id: str,
        cell_type: str,
        contents: Dict[str, Any],
        label: Optional[str] = None,
        data_connection_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Create a cell in a project's draft.

        Args:
            project_id: The project UUID.
            cell_type: "SQL", "CODE", or "MARKDOWN".
            contents: The contents object, keyed by cell kind, e.g.
                {"sqlCell": {"source": "SELECT 1", "outputDataframe": "df"}}
                or {"markdownCell": {"source": "# hi"}}.
            label: Display label. hex-toolkit uses it as the exported file's name.
            data_connection_id: Data connection UUID for SQL cells. ⚠ The API drops
                this on create. If it comes back null, attach it with
                update_cell(cell_id, data_connection_id=...).

        Returns:
            The created cell dict.
        """
        body: Dict[str, Any] = {
            "projectId": project_id,
            "cellType": cell_type,
            "contents": contents,
        }
        if label is not None:
            body["label"] = label
        if data_connection_id is not None:
            body["dataConnectionId"] = data_connection_id
        result = self._request("POST", "/cells", json_body=body)
        if not result or "id" not in result:
            raise ConnectionError(f"Unexpected response creating cell in {project_id}: {result}")
        logger.info(f"Created {cell_type} cell {result['id']} in project {project_id}")
        return result

    def update_cell(
        self,
        cell_id: str,
        contents: Optional[Dict[str, Any]] = None,
        data_connection_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Update a cell's contents and/or data connection in the project draft.

        The returned cell has a new `id` and the same `staticId`. Labels can't be
        changed through the API.

        Args:
            cell_id: The cell's `id` (NOT `staticId`).
            contents: New contents object, same shape as create_cell's.
            data_connection_id: Data connection UUID to attach (SQL cells).

        Returns:
            The updated cell dict.

        Raises:
            ConnectionError: If neither contents nor data_connection_id is given,
                the cell is not found, or the request fails
        """
        body: Dict[str, Any] = {}
        if contents is not None:
            body["contents"] = contents
        if data_connection_id is not None:
            body["dataConnectionId"] = data_connection_id
        if not body:
            raise ConnectionError("update_cell needs contents and/or data_connection_id")
        result = self._request("PATCH", f"/cells/{cell_id}", json_body=body)
        if not result or "id" not in result:
            raise ConnectionError(f"Unexpected response updating cell {cell_id}: {result}")
        logger.info(f"Updated cell {cell_id}")
        return result

    def delete_cell(self, cell_id: str) -> bool:
        """
        Delete a cell from the project draft by its `id` (NOT `staticId`).

        Returns:
            True if the API confirmed the deletion, False if the cell was not found.
        """
        result = self._request("DELETE", f"/cells/{cell_id}")
        deleted = bool(result and result.get("cellId"))
        if deleted:
            logger.info(f"Deleted cell {cell_id}")
        return deleted

    @retry_with_backoff()
    def list_data_connections(
        self, params: Optional[Dict[str, Any]] = None
    ) -> List[Dict[str, Any]]:
        """
        List workspace data connections (id, name, type).

        This is where to find the UUID to attach to SQL cells. CC's BigQuery
        connection is named "COM Service Account".
        """
        return list(self._paginate("/data-connections", params=params))

    def run_project(
        self, project_id: str, options: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        """
        Trigger a run of the latest PUBLISHED version of a project.

        The REST API can't run drafts; the Hex CLI's `hex project run` can.

        Args:
            project_id: The project UUID.
            options: Run options, sent as the request body
                (e.g. {"updatePublishedResults": true}, input params).

        Returns:
            Run metadata dict (includes 'runId').
        """
        result = self._request("POST", f"/projects/{project_id}/runs", json_body=options or {})
        if not result:
            raise ConnectionError(f"Unexpected empty response running project {project_id}")
        logger.info(f"Triggered run of project {project_id}")
        return result

    @retry_with_backoff()
    def list_runs(
        self, project_id: str, params: Optional[Dict[str, Any]] = None
    ) -> Optional[Dict[str, Any]]:
        """
        Get a project's run history and status.

        Args:
            project_id: The project UUID.
            params: Query params (limit, statusFilter, ...).

        Returns:
            The runs response dict (one page), or None if not found.
        """
        return self._request("GET", f"/projects/{project_id}/runs", params=params)

    @retry_with_backoff()
    def get_run(self, project_id: str, run_id: str) -> Optional[Dict[str, Any]]:
        """Get the status of one run, or None if not found."""
        return self._request("GET", f"/projects/{project_id}/runs/{run_id}")

    def cancel_run(self, project_id: str, run_id: str) -> None:
        """Cancel a run. An unknown run is not reported as an error."""
        self._request("DELETE", f"/projects/{project_id}/runs/{run_id}")
        logger.info(f"Cancelled run {run_id} of project {project_id}")


def _parse_retry_after(headers: Any) -> int:
    """
    Return the Retry-After header in seconds.

    Defaults to 60, one full rate-limit window, if it is missing or unparseable.
    """
    retry_after = headers.get("Retry-After")
    if retry_after:
        try:
            return int(retry_after)
        except ValueError:
            pass
    return 60
