"""Read/write Google Sheets connector, using a service account."""

import logging
from typing import Any, List, Optional

import gspread
from google.oauth2.service_account import Credentials
from googleapiclient.discovery import build as build_service

from ..core.base import BaseConnection
from ..core.retry import retry_google_operation
from ..exceptions import ConnectionError, CredentialError

logger = logging.getLogger(__name__)


class SheetsWriterConnector(BaseConnection):
    """
    Google Sheets connector with read/write access.

    Uses the same GOOGLE_SHEETS_CREDENTIALS_PASSWORD credential as
    SheetsConnector, with write scopes. Methods that open a spreadsheet connect
    on first use.

    Examples:
        >>> writer = SheetsWriterConnector()
        >>> ss = writer.get_or_create_spreadsheet("MA Precinct Demographics 2024")
        >>> writer.write_worksheet(ss, "Raw Data", [["col1", "col2"], [1, 2]])
        >>> print(ss.url)
    """

    SCOPES = [
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive",
    ]

    def __init__(self) -> None:
        super().__init__()
        self._credentials: Optional[Credentials] = None

    def connect(self) -> None:
        """
        Build the gspread client from the service account credentials.

        Raises:
            CredentialError: If the credentials are missing or invalid
            ConnectionError: If anything else fails
        """
        try:
            creds_dict = self._credential_manager.get_google_sheets_credentials()
            self._credentials = Credentials.from_service_account_info(
                creds_dict, scopes=self.SCOPES
            )
            self._client = gspread.authorize(self._credentials)
            self._is_connected = True
            logger.info("Successfully connected to Google Sheets (write)")
        except CredentialError:
            logger.error("Failed to connect to Google Sheets: missing credentials")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Google Sheets: {str(e)}")
            raise ConnectionError(f"Failed to connect to Google Sheets: {str(e)}") from e

    def disconnect(self) -> None:
        """Close the connection."""
        self._client = None
        self._credentials = None
        self._is_connected = False
        logger.debug("Disconnected from Google Sheets (write)")

    def health_check(self) -> bool:
        return self._is_connected and self._client is not None

    def _ensure_connected(self) -> None:
        if not self._is_connected or self._client is None:
            self.connect()

    @retry_google_operation
    def get_or_create_spreadsheet(
        self, title: str, folder_id: Optional[str] = None
    ) -> gspread.Spreadsheet:
        """
        Open a spreadsheet by title, or create it if not found.

        Args:
            title: Spreadsheet title to look up or create
            folder_id: Google Drive folder to look in and create in. Pass a
                folder on a shared drive to avoid using the service account's
                own Drive quota. When None, the lookup covers every spreadsheet
                the account can open and creation goes to the account's root.

        Returns:
            gspread.Spreadsheet instance
        """
        self._ensure_connected()

        if folder_id:
            drive = build_service("drive", "v3", credentials=self._credentials)
            safe_title = title.replace("'", "\\'")
            results = drive.files().list(
                q=(
                    f"name = '{safe_title}'"
                    f" and '{folder_id}' in parents"
                    f" and mimeType = 'application/vnd.google-apps.spreadsheet'"
                    f" and trashed = false"
                ),
                fields="files(id, name)",
                includeItemsFromAllDrives=True,
                supportsAllDrives=True,
            ).execute()
            files = results.get("files", [])
            if files:
                ss = self._client.open_by_key(files[0]["id"])
                logger.info(f"Opened existing spreadsheet in folder: {title}")
                return ss
            file_meta = {
                "name": title,
                "mimeType": "application/vnd.google-apps.spreadsheet",
                "parents": [folder_id],
            }
            new_file = drive.files().create(
                body=file_meta, fields="id", supportsAllDrives=True
            ).execute()
            ss = self._client.open_by_key(new_file["id"])
            logger.info(f"Created new spreadsheet in folder: {title}")
            return ss

        try:
            ss = self._client.open(title)
            logger.info(f"Opened existing spreadsheet: {title}")
            return ss
        except gspread.SpreadsheetNotFound:
            ss = self._client.create(title)
            logger.info(f"Created new spreadsheet: {title}")
            return ss

    @retry_google_operation
    def open_spreadsheet(self, spreadsheet_id: str) -> gspread.Spreadsheet:
        """
        Open an existing spreadsheet by ID.

        Use this for sheets someone else owns, such as trackers and partner
        sheets. get_or_create_spreadsheet is for sheets this pipeline owns.
        """
        self._ensure_connected()
        logger.debug(f"Opening spreadsheet by id: {spreadsheet_id}")
        return self._client.open_by_key(spreadsheet_id)

    @retry_google_operation
    def get_range(
        self,
        spreadsheet: gspread.Spreadsheet,
        worksheet_name: str,
        range_name: str,
    ) -> List[List[Any]]:
        """
        Read an A1-notation range from a worksheet.

        Args:
            spreadsheet: Target spreadsheet
            worksheet_name: Tab name to read from
            range_name: A1 notation relative to the tab, e.g. "A4:B54"

        Returns:
            List of rows. Sheets drops trailing empty cells, so rows can be
            shorter than the range.
        """
        ws = spreadsheet.worksheet(worksheet_name)
        return ws.get(range_name)

    @retry_google_operation
    def update_cell(
        self,
        spreadsheet: gspread.Spreadsheet,
        worksheet_name: str,
        row: int,
        col: int,
        value: Any,
    ) -> None:
        """
        Write a single cell, leaving the rest of the worksheet untouched.

        Use this on a sheet someone else maintains, because write_worksheet
        clears the whole tab. ``row`` and ``col`` are 1-based.
        """
        ws = spreadsheet.worksheet(worksheet_name)
        ws.update_cell(row, col, value)
        logger.info(
            f"Updated {worksheet_name}!R{row}C{col} in '{spreadsheet.title}'"
        )

    @retry_google_operation
    def get_or_add_worksheet(
        self, spreadsheet: gspread.Spreadsheet, title: str
    ) -> gspread.Worksheet:
        """Return a worksheet by title, adding a 1x1 one if it is missing."""
        try:
            ws = spreadsheet.worksheet(title)
            logger.debug(f"Found existing worksheet: {title}")
            return ws
        except gspread.WorksheetNotFound:
            ws = spreadsheet.add_worksheet(title=title, rows=1, cols=1)
            logger.info(f"Added new worksheet: {title}")
            return ws

    @retry_google_operation
    def write_worksheet(
        self,
        spreadsheet: gspread.Spreadsheet,
        worksheet_name: str,
        data: List[List[Any]],
        value_input_option: str = "RAW",
    ) -> None:
        """
        Clear a worksheet (creating it if missing) and write a 2D list to it.

        Existing content is erased first, even when ``data`` is empty. The tab
        is resized to fit, taking its width from the first row.

        Args:
            spreadsheet: Target spreadsheet
            worksheet_name: Tab name to write to
            data: List of rows; row 0 is the header row
            value_input_option: "RAW" (literal values) or "USER_ENTERED"
                (Sheets parses formulas, dates and numbers). Formula strings
                starting with "=" need USER_ENTERED.
        """
        ws = self.get_or_add_worksheet(spreadsheet, worksheet_name)
        ws.clear()
        if data:
            # Sheets rejects a resize that would delete every non-frozen row, so
            # a tab with a frozen header (see format_header_row) keeps one blank
            # row when the data is only a header.
            frozen_rows = ws.frozen_row_count or 0
            ws.resize(
                rows=max(len(data), frozen_rows + 1, 1),
                cols=max(len(data[0]), 1),
            )
            ws.update(
                range_name="A1",
                values=data,
                value_input_option=value_input_option,
            )
        logger.info(
            f"Wrote {len(data)} rows to '{worksheet_name}' in '{spreadsheet.title}'"
        )

    @retry_google_operation
    def delete_worksheet_if_exists(
        self, spreadsheet: gspread.Spreadsheet, title: str
    ) -> None:
        """Delete a worksheet by title. Does nothing if it does not exist."""
        try:
            ws = spreadsheet.worksheet(title)
            spreadsheet.del_worksheet(ws)
            logger.info(f"Deleted worksheet: {title}")
        except gspread.WorksheetNotFound:
            pass

    @retry_google_operation
    def format_header_row(
        self, spreadsheet: gspread.Spreadsheet, worksheet_name: str
    ) -> None:
        """Bold and freeze row 1 of the named worksheet."""
        ws = spreadsheet.worksheet(worksheet_name)
        # Sheets refuses to freeze every row, so a header-only tab needs a
        # second, blank row. The next write_worksheet resizes to fit its data.
        if ws.row_count <= 1:
            ws.resize(rows=2)
        ws.freeze(rows=1)
        ws.format("1:1", {"textFormat": {"bold": True}})
        logger.debug(f"Formatted header row in '{worksheet_name}'")

    @retry_google_operation
    def move_to_folder(
        self, spreadsheet: gspread.Spreadsheet, folder_id: str
    ) -> None:
        """
        Move a spreadsheet into a Drive folder, removing it from any other.

        Does nothing if the file is already in that folder.

        Args:
            spreadsheet: Spreadsheet to move
            folder_id: Google Drive folder ID (from the folder's URL)
        """
        self._ensure_connected()
        drive = build_service("drive", "v3", credentials=self._credentials)
        file_id = spreadsheet.id

        meta = drive.files().get(fileId=file_id, fields="parents").execute()
        current_parents = meta.get("parents", [])

        if folder_id in current_parents:
            logger.debug(f"'{spreadsheet.title}' already in folder {folder_id}")
            return

        drive.files().update(
            fileId=file_id,
            addParents=folder_id,
            removeParents=",".join(current_parents),
            fields="id, parents",
        ).execute()
        logger.info(f"Moved '{spreadsheet.title}' to folder {folder_id}")
