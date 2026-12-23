"""
Google Drive connector: folders, file uploads, renames and permissions.

To create spreadsheets or write cells, use SheetsWriterConnector.

Uses the GOOGLE_SHEETS_CREDENTIALS_PASSWORD service account, as the Sheets
connectors do, so a folder that account can already write is usable here.

Shared drives: a service account can hold a grant on a FOLDER in a shared drive
without being a member of the drive. Drive then lists no shared drives for it
although the folder is writable, so an empty drives.list() does not mean "no
access".

Examples:
    >>> drive = DriveConnector()
    >>> folder_id = drive.get_or_create_folder("OH", parent_id="1F9L_...")
    >>> info = drive.upload_file("/tmp/photo.jpg", "Incident 535.jpg", folder_id)
    >>> info["webViewLink"]
"""

import logging
import os
from typing import Any, Dict, List, Optional

from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build as build_service
from googleapiclient.http import MediaFileUpload

from ..core.base import BaseConnection
from ..core.retry import retry_google_operation
from ..exceptions import ConnectionError, CredentialError

logger = logging.getLogger(__name__)

FOLDER_MIME = "application/vnd.google-apps.folder"


def _escape(value: str) -> str:
    """Escape a literal for a Drive query string."""
    return value.replace("\\", "\\\\").replace("'", "\\'")


class DriveConnector(BaseConnection):
    """Google Drive file connector. Methods connect on first use."""

    SCOPES = ["https://www.googleapis.com/auth/drive"]

    def __init__(self) -> None:
        super().__init__()
        self._credentials: Optional[Credentials] = None

    def connect(self) -> None:
        """
        Build a Drive v3 client from the service account credentials.

        Raises:
            CredentialError: If the credentials are missing or invalid
            ConnectionError: If the client cannot be built
        """
        try:
            creds_dict = self._credential_manager.get_google_sheets_credentials()
            self._credentials = Credentials.from_service_account_info(
                creds_dict, scopes=self.SCOPES
            )
            self._client = build_service(
                "drive", "v3", credentials=self._credentials, cache_discovery=False
            )
            self._is_connected = True
            logger.info("Connected to Google Drive")
        except CredentialError:
            raise
        except Exception as exc:
            raise ConnectionError(f"Failed to connect to Google Drive: {exc}") from exc

    def disconnect(self) -> None:
        self._client = None
        self._credentials = None
        self._is_connected = False

    def health_check(self) -> bool:
        """Whether a small Drive call succeeds, connecting first if needed."""
        try:
            self._svc().files().list(
                pageSize=1,
                fields="files(id)",
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
            ).execute()
            return True
        except Exception as exc:
            logger.warning(f"Drive health check failed: {exc}")
            return False

    def _svc(self) -> Any:
        if not self._is_connected or self._client is None:
            self.connect()
        if self._client is None:
            raise ConnectionError("Not connected to Google Drive")
        return self._client

    @retry_google_operation
    def find_folder(self, name: str, parent_id: str) -> Optional[str]:
        """
        Find a folder by exact name directly inside a parent folder.

        Returns:
            The folder id, or None if there is none. If several share the name,
            one of them.
        """
        query = (
            f"'{_escape(parent_id)}' in parents and name = '{_escape(name)}' "
            f"and mimeType = '{FOLDER_MIME}' and trashed = false"
        )
        hits = (
            self._svc()
            .files()
            .list(
                q=query,
                fields="files(id,name)",
                supportsAllDrives=True,
                includeItemsFromAllDrives=True,
            )
            .execute()
            .get("files", [])
        )
        return hits[0]["id"] if hits else None

    def get_or_create_folder(self, name: str, parent_id: str) -> str:
        """Return the id of a folder by exact name in parent_id, creating it if absent."""
        existing = self.find_folder(name, parent_id)
        if existing:
            return existing
        created = (
            self._svc()
            .files()
            .create(
                body={"name": name, "mimeType": FOLDER_MIME, "parents": [parent_id]},
                fields="id",
                supportsAllDrives=True,
            )
            .execute()
        )
        logger.info(f"Created Drive folder {name!r} under {parent_id}")
        return created["id"]

    @retry_google_operation
    def list_folder(self, folder_id: str, fields: str = "id,name") -> List[Dict[str, Any]]:
        """
        List every non-trashed item directly inside a folder, following pages.

        Args:
            folder_id: The folder to list
            fields: Comma-separated Drive file fields to return for each item.
                This replaces the default, so include id and name if you need them.
        """
        out: List[Dict[str, Any]] = []
        token = None
        while True:
            resp = (
                self._svc()
                .files()
                .list(
                    q=f"'{_escape(folder_id)}' in parents and trashed = false",
                    fields=f"nextPageToken, files({fields})",
                    pageSize=1000,
                    pageToken=token,
                    supportsAllDrives=True,
                    includeItemsFromAllDrives=True,
                )
                .execute()
            )
            out.extend(resp.get("files", []))
            token = resp.get("nextPageToken")
            if not token:
                return out

    @retry_google_operation
    def upload_file(
        self,
        local_path: str,
        name: str,
        folder_id: str,
        mime_type: Optional[str] = None,
        resumable: bool = True,
    ) -> Dict[str, Any]:
        """
        Upload a local file into a Drive folder.

        This always creates a new file. Drive allows two files of the same name
        in one folder, so check first (see list_folder) if you must not
        duplicate, and use update_file_content to replace a file.

        Args:
            local_path: Path to the file on disk
            name: Name to give the file in Drive
            folder_id: Destination folder
            mime_type: Content type; sent as application/octet-stream when None
            resumable: Use a resumable upload (right for anything large)

        Returns:
            {"id": ..., "name": ..., "webViewLink": ...}

        Raises:
            FileNotFoundError: If local_path does not exist
        """
        if not os.path.exists(local_path):
            raise FileNotFoundError(f"Local file not found: {local_path}")
        media = MediaFileUpload(
            local_path,
            mimetype=mime_type or "application/octet-stream",
            resumable=resumable,
        )
        return (
            self._svc()
            .files()
            .create(
                body={"name": name, "parents": [folder_id]},
                media_body=media,
                fields="id,name,webViewLink",
                supportsAllDrives=True,
            )
            .execute()
        )

    @retry_google_operation
    def update_file_content(
        self,
        file_id: str,
        local_path: str,
        name: Optional[str] = None,
        mime_type: Optional[str] = None,
        resumable: bool = True,
    ) -> Dict[str, Any]:
        """
        Replace a Drive file's content in place.

        The id, links, permissions and revision history all stay, so anyone
        holding the link sees the new content.

        Args:
            file_id: The file to overwrite
            local_path: Path to the replacement content on disk
            name: Also rename the file, when given
            mime_type: Content type; sent as application/octet-stream when None,
                so pass the file's own type to keep it
            resumable: Use a resumable upload

        Returns:
            {"id": ..., "name": ..., "webViewLink": ...}

        Raises:
            FileNotFoundError: If local_path does not exist
        """
        if not os.path.exists(local_path):
            raise FileNotFoundError(f"Local file not found: {local_path}")
        media = MediaFileUpload(
            local_path,
            mimetype=mime_type or "application/octet-stream",
            resumable=resumable,
        )
        body: Dict[str, Any] = {}
        if name:
            body["name"] = name
        return (
            self._svc()
            .files()
            .update(
                fileId=file_id,
                body=body,
                media_body=media,
                fields="id,name,webViewLink",
                supportsAllDrives=True,
            )
            .execute()
        )

    @retry_google_operation
    def rename_file(self, file_id: str, new_name: str) -> Dict[str, Any]:
        """Rename a Drive file in place, keeping its id and link."""
        return (
            self._svc()
            .files()
            .update(
                fileId=file_id,
                body={"name": new_name},
                fields="id,name,webViewLink",
                supportsAllDrives=True,
            )
            .execute()
        )

    @retry_google_operation
    def get_file(self, file_id: str, fields: str = "id,name,webViewLink") -> Dict[str, Any]:
        """Fetch one file's metadata. ``fields`` is a comma-separated field list."""
        return (
            self._svc()
            .files()
            .get(fileId=file_id, fields=fields, supportsAllDrives=True)
            .execute()
        )

    @retry_google_operation
    def share_file(
        self, file_id: str, email: str, role: str = "reader", notify: bool = False
    ) -> None:
        """
        Grant a person access to a file or folder.

        Granting a role the person already holds is accepted. To take access
        away, use remove_permission.

        Args:
            file_id: File or folder to share
            email: Address to grant
            role: 'reader' | 'commenter' | 'writer'
            notify: Send Google's notification email
        """
        self._svc().permissions().create(
            fileId=file_id,
            body={"type": "user", "role": role, "emailAddress": email},
            sendNotificationEmail=notify,
            supportsAllDrives=True,
        ).execute()
        logger.info(f"Granted {role} on {file_id} to {email}")

    @retry_google_operation
    def list_permissions(self, file_id: str) -> List[Dict[str, Any]]:
        """
        Every permission on a file or folder, inherited ones included.

        Inside a shared drive, most permissions on a subfolder are inherited
        from the drive's own membership. A caller reconciling grants against a
        list of its own must skip the rows where `inherited` is True.

        Returns:
            [{"id", "type", "role", "email", "domain", "deleted", "inherited",
              "inherited_from"}]. `email` is lower-cased, or None.
        """
        out: List[Dict[str, Any]] = []
        page_token: Optional[str] = None
        while True:
            resp = (
                self._svc()
                .permissions()
                .list(
                    fileId=file_id,
                    fields=(
                        "nextPageToken,permissions(id,type,role,emailAddress,"
                        "domain,deleted,permissionDetails(inherited,inheritedFrom))"
                    ),
                    supportsAllDrives=True,
                    pageSize=100,
                    pageToken=page_token,
                )
                .execute()
            )
            for p in resp.get("permissions", []):
                details = (p.get("permissionDetails") or [{}])[0]
                out.append(
                    {
                        "id": p.get("id"),
                        "type": p.get("type"),
                        "role": p.get("role"),
                        "email": (p.get("emailAddress") or "").lower() or None,
                        "domain": p.get("domain"),
                        "deleted": bool(p.get("deleted")),
                        "inherited": bool(details.get("inherited")),
                        "inherited_from": details.get("inheritedFrom"),
                    }
                )
            page_token = resp.get("nextPageToken")
            if not page_token:
                return out

    @retry_google_operation
    def remove_permission(self, file_id: str, permission_id: str) -> None:
        """
        Revoke one permission, by the id from list_permissions().

        An inherited permission cannot be removed here. Remove it from the
        folder or drive it is inherited from.
        """
        self._svc().permissions().delete(
            fileId=file_id, permissionId=permission_id, supportsAllDrives=True
        ).execute()
        logger.info(f"Removed permission {permission_id} from {file_id}")