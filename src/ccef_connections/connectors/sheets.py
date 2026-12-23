"""Read-only Google Sheets connector, using a service account."""

import logging
from typing import Any, Dict, List, NamedTuple, Optional, Sequence

import gspread
from google.oauth2.service_account import Credentials
from gspread.utils import absolute_range_name, fill_gaps

from ..core.base import BaseConnection
from ..core.retry import retry_google_operation
from ..exceptions import ConnectionError, CredentialError

logger = logging.getLogger(__name__)


class SheetsWorkbook(NamedTuple):
    """What get_workbook() returns.

    `tab_names` is every tab in the file, not just the ones read, so a caller
    can detect a tab that was added or renamed. `values` maps tab name to rows.
    """

    spreadsheet_id: str
    title: str
    timezone: Optional[str]
    tab_names: List[str]
    values: Dict[str, List[List[Any]]]


class SheetsConnector(BaseConnection):
    """
    Read-only Google Sheets access. Use SheetsWriterConnector to write.

    Reads the service account JSON from GOOGLE_SHEETS_CREDENTIALS_PASSWORD.
    Methods connect on first use.

    Examples:
        >>> with SheetsConnector() as conn:
        ...     data = conn.get_range('SPREADSHEET_ID', 'Sheet1!A1:B10')
        ...     worksheet = conn.get_worksheet('SPREADSHEET_ID', 'Config')
    """

    SCOPES = [
        "https://www.googleapis.com/auth/spreadsheets.readonly",
        "https://www.googleapis.com/auth/drive.readonly",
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
            logger.info("Successfully connected to Google Sheets")
        except CredentialError:
            logger.error("Failed to connect to Google Sheets: missing credentials")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Google Sheets: {str(e)}")
            raise ConnectionError(f"Failed to connect to Google Sheets: {str(e)}") from e

    def disconnect(self) -> None:
        """Close the Google Sheets connection."""
        self._client = None
        self._credentials = None
        self._is_connected = False
        logger.debug("Disconnected from Google Sheets")

    def health_check(self) -> bool:
        """Whether a client exists. Makes no API call."""
        return self._is_connected and self._client is not None

    @retry_google_operation
    def get_spreadsheet(self, spreadsheet_id: str) -> Any:
        """
        Open a spreadsheet by ID.

        Returns:
            gspread.Spreadsheet instance

        Raises:
            ConnectionError: If a connection cannot be made
        """
        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to Google Sheets")

        logger.debug(f"Getting spreadsheet: {spreadsheet_id}")
        return self._client.open_by_key(spreadsheet_id)

    @retry_google_operation
    def get_worksheet(self, spreadsheet_id: str, worksheet_name: str) -> Any:
        """
        Open one worksheet (tab) by its title.

        Returns:
            gspread.Worksheet instance
        """
        spreadsheet = self.get_spreadsheet(spreadsheet_id)
        logger.debug(f"Getting worksheet: {worksheet_name}")
        return spreadsheet.worksheet(worksheet_name)

    @retry_google_operation
    def get_range(
        self, spreadsheet_id: str, range_name: str
    ) -> List[List[Any]]:
        """
        Get the values of a range.

        Args:
            spreadsheet_id: The Google Sheets spreadsheet ID
            range_name: Range in A1 notation (e.g., 'Sheet1!A1:B10')

        Returns:
            List of rows. Rows are not padded: Sheets drops trailing empty cells.
        """
        spreadsheet = self.get_spreadsheet(spreadsheet_id)
        logger.debug(f"Getting range: {range_name}")
        return spreadsheet.values_get(range_name).get("values", [])

    @retry_google_operation
    def get_all_values(
        self, spreadsheet_id: str, worksheet_name: str
    ) -> List[List[Any]]:
        """
        Get every row of a worksheet, padded to equal length.

        To read several tabs of one file, use get_tabs_values(): this costs
        three Sheets requests per tab.
        """
        worksheet = self.get_worksheet(spreadsheet_id, worksheet_name)
        logger.debug(f"Getting all values from worksheet: {worksheet_name}")
        return worksheet.get_all_values()

    @retry_google_operation
    def get_workbook(
        self,
        spreadsheet_id: str,
        worksheet_names: Optional[Sequence[str]] = None,
        missing_ok: bool = False,
    ) -> SheetsWorkbook:
        """
        Read a spreadsheet's properties, tab list and tab values in three
        Sheets requests, however many tabs are wanted.

        Use this, or get_tabs_values() for the values alone, when a job reads
        several tabs. get_all_values() costs three requests per tab, and Sheets
        allows 60 reads per minute per user. The user is the service account,
        so every job running as it shares that quota.

        `timezone` is the file's own setting. It is not always the zone its
        timestamps are written in: an integration can write local times into a
        file still set to GMT. Let a per-source override win when parsing dates.

        Args:
            spreadsheet_id: The Google Sheets spreadsheet ID
            worksheet_names: Worksheet titles to read; None reads every tab
            missing_ok: If True, a requested tab that does not exist is omitted
                from `values` instead of raising

        Returns:
            SheetsWorkbook(spreadsheet_id, title, timezone, tab_names, values).
            Rows are padded as in get_all_values(); an empty tab is [].

        Raises:
            ValueError: If a requested worksheet does not exist (unless missing_ok)
            ConnectionError: If a connection cannot be made, or if Sheets returns
                a different number of ranges than were requested

        Examples:
            >>> connector = SheetsConnector()
            >>> wb = connector.get_workbook('1ABC...', ['Week 2', 'Week 3'])
            >>> wb.title, len(wb.tab_names), len(wb.values['Week 2'])
        """
        spreadsheet = self.get_spreadsheet(spreadsheet_id)

        # A second metadata request: open_by_key fetched the metadata but gspread
        # keeps only its properties. Checking titles here makes a typo fail with
        # a clear message instead of an opaque API 400 on a range.
        existing = [ws.title for ws in spreadsheet.worksheets()]
        wanted = list(existing if worksheet_names is None else worksheet_names)

        missing = [name for name in wanted if name not in existing]
        if missing and not missing_ok:
            raise ValueError(
                f"worksheet(s) {missing} not found in spreadsheet "
                f"{spreadsheet_id}; tabs are {existing}"
            )
        wanted = [name for name in wanted if name in existing]

        # title and timezone cost nothing: open_by_key already fetched them.
        values = self._batch_get(spreadsheet, wanted) if wanted else {}
        return SheetsWorkbook(
            spreadsheet_id=spreadsheet_id,
            title=spreadsheet.title,
            timezone=getattr(spreadsheet, "timezone", None),
            tab_names=existing,
            values=values,
        )

    def _batch_get(
        self, spreadsheet: Any, worksheet_names: Sequence[str]
    ) -> Dict[str, List[List[Any]]]:
        """One values:batchGet for `worksheet_names`, which must all exist.
        Rows are padded as in get_all_values()."""
        # absolute_range_name quotes the title, which A1 notation needs for any
        # title containing a space, and doubles any single quote inside it.
        ranges = [absolute_range_name(name) for name in worksheet_names]
        logger.debug(
            f"Batch-getting {len(ranges)} worksheet(s) from {spreadsheet.id}"
        )
        response = spreadsheet.values_batch_get(ranges)
        value_ranges = response.get("valueRanges", [])

        # The API answers in request order. A short response would put values
        # under the wrong tab name, which no caller could detect.
        if len(value_ranges) != len(worksheet_names):
            raise ConnectionError(
                f"Sheets returned {len(value_ranges)} range(s) for "
                f"{len(worksheet_names)} requested worksheet(s) in "
                f"{spreadsheet.id}"
            )

        result: Dict[str, List[List[Any]]] = {}
        for name, value_range in zip(worksheet_names, value_ranges):
            values = value_range.get("values", [])
            # fill_gaps([]) returns [[]], which a caller would count as one row.
            result[name] = fill_gaps(values) if values else []
        return result

    def get_tabs_values(
        self,
        spreadsheet_id: str,
        worksheet_names: Optional[Sequence[str]] = None,
        missing_ok: bool = False,
    ) -> Dict[str, List[List[Any]]]:
        """
        Get all values from several worksheets of one spreadsheet, in three
        Sheets requests however many tabs are read.

        This is get_workbook() returning only the values. Call that instead if
        you also want the title, time zone or tab list, and see it for the
        read quota that makes this better than get_all_values() per tab.

        Args:
            spreadsheet_id: The Google Sheets spreadsheet ID
            worksheet_names: Worksheet titles to read; None reads every tab
            missing_ok: If True, a requested tab that does not exist is omitted
                from the result instead of raising

        Returns:
            Dict of worksheet name -> list of rows, in the order requested.
            Rows are padded as in get_all_values(); an empty tab is [].

        Raises:
            ValueError: If a requested worksheet does not exist (unless missing_ok)
            ConnectionError: As for get_workbook()
        """
        return self.get_workbook(
            spreadsheet_id, worksheet_names, missing_ok=missing_ok
        ).values

    @retry_google_operation
    def get_range_as_dicts(
        self, spreadsheet_id: str, range_name: str, header_row: int = 0
    ) -> List[Dict[str, Any]]:
        """
        Get a range as a list of dictionaries keyed by its header row.

        Args:
            spreadsheet_id: The Google Sheets spreadsheet ID
            range_name: Range in A1 notation
            header_row: Index of the header row within the range (default: 0).
                Rows above it are ignored.

        Returns:
            One dict per row below the header. Cells missing from a short row
            are "".
        """
        data = self.get_range(spreadsheet_id, range_name)

        if not data or len(data) <= header_row:
            return []

        headers = data[header_row]
        result = []

        for row in data[header_row + 1:]:
            padded_row = row + [""] * (len(headers) - len(row))
            result.append(dict(zip(headers, padded_row)))

        logger.debug(f"Converted {len(result)} rows to dictionaries")
        return result

    @retry_google_operation
    def get_worksheet_as_dicts(
        self, spreadsheet_id: str, worksheet_name: str, header_row: int = 0
    ) -> List[Dict[str, Any]]:
        """
        Get a whole worksheet as a list of dictionaries.

        Arguments and result are as in get_range_as_dicts().
        """
        data = self.get_all_values(spreadsheet_id, worksheet_name)

        if not data or len(data) <= header_row:
            return []

        headers = data[header_row]
        result = []

        for row in data[header_row + 1:]:
            padded_row = row + [""] * (len(headers) - len(row))
            result.append(dict(zip(headers, padded_row)))

        logger.debug(f"Converted {len(result)} rows to dictionaries")
        return result
