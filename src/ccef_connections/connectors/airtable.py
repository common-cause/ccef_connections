"""Airtable records and schema connector, a wrapper around pyairtable."""

import logging
from typing import Any, Dict, List, Optional

from pyairtable import Api, Table
from pyairtable.models.schema import BaseSchema

from ..core.base import BaseConnection
from ..core.retry import retry_airtable_operation
from ..exceptions import ConnectionError, CredentialError

logger = logging.getLogger(__name__)


class AirtableConnector(BaseConnection):
    """
    Airtable connector for records and base schemas.

    Reads a personal access token (PAT) from ``AIRTABLE_API_KEY_PASSWORD``.
    Methods connect on first use. pyairtable retries rate limits (HTTP 429)
    itself; other HTTP errors are raised.

    Records are dicts of ``id``, ``createdTime`` and ``fields``.

    Examples:
        >>> with AirtableConnector() as conn:
        ...     table = conn.get_table('appXXX', 'TableName')
        ...     records = table.all(formula="{status} = 'pending'")
    """

    def __init__(self) -> None:
        super().__init__()
        self._api: Optional[Api] = None

    def connect(self) -> None:
        """
        Load the token and build the API client. Makes no API call.

        Raises:
            CredentialError: If the Airtable token is missing
            ConnectionError: If anything else fails
        """
        try:
            api_key = self._credential_manager.get_airtable_key()
            self._api = Api(api_key)
            self._is_connected = True
            logger.info("Successfully connected to Airtable")
        except CredentialError:
            logger.error("Failed to connect to Airtable: missing credentials")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Airtable: {str(e)}")
            raise ConnectionError(f"Failed to connect to Airtable: {str(e)}") from e

    def disconnect(self) -> None:
        """Close the Airtable connection."""
        self._api = None
        self._is_connected = False
        logger.debug("Disconnected from Airtable")

    def health_check(self) -> bool:
        """Whether an API object exists. Makes no API call."""
        return self._is_connected and self._api is not None

    def get_table(self, base_id: str, table_name: str) -> Table:
        """
        Get a ``pyairtable.Table``, for operations this connector doesn't wrap.
        """
        if not self._is_connected or self._api is None:
            self.connect()

        if self._api is None:
            raise ConnectionError("Not connected to Airtable")

        logger.debug(f"Getting table: {base_id}/{table_name}")
        return self._api.table(base_id, table_name)

    @retry_airtable_operation
    def get_records(
        self,
        base_id: str,
        table_name: str,
        formula: Optional[str] = None,
        max_records: Optional[int] = None,
        view: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        """
        Get records from a table.

        Args:
            base_id: The Airtable base ID (e.g., 'appXXX')
            table_name: The table name
            formula: Airtable filter formula, e.g. ``"{status} = 'pending'"``
            max_records: Maximum number of records to return; None for all
            view: View name to read from, which applies its filters and order

        Returns:
            List of record dicts
        """
        table = self.get_table(base_id, table_name)
        return table.all(formula=formula, max_records=max_records, view=view)

    @retry_airtable_operation
    def get_base_schema(self, base_id: str) -> BaseSchema:
        """
        Fetch every table in a base with its fields and views.

        Uses the metadata API, which needs the ``schema.bases:read`` scope on
        the PAT. PATs are also scoped per base: one the token can't see is a 403.

        Returns:
            pyairtable.models.schema.BaseSchema. Iterate ``.tables``; each table
            has ``.id``, ``.name`` and ``.fields`` (with ``.name`` / ``.type``).

        Examples:
            >>> [t.name for t in connector.get_base_schema('appXXX').tables]
            ['Shifted Volunteers', 'Incident Reports']
        """
        if not self._is_connected or self._api is None:
            self.connect()

        if self._api is None:
            raise ConnectionError("Not connected to Airtable")

        logger.debug(f"Fetching base schema: {base_id}")
        return self._api.base(base_id).schema()

    @retry_airtable_operation
    def list_bases(self) -> List[Dict[str, Any]]:
        """
        List every base the PAT can see.

        Uses the metadata API, which needs the ``schema.bases:read`` scope.
        Useful for checking access before registering a base for sync.

        Returns:
            List of dicts: ``[{"id": "app...", "name": ..., "permission_level": ...}]``
        """
        if not self._is_connected or self._api is None:
            self.connect()

        if self._api is None:
            raise ConnectionError("Not connected to Airtable")

        logger.debug("Listing bases visible to the current PAT")
        return [
            {
                "id": base.id,
                "name": getattr(base, "name", None),
                "permission_level": getattr(base, "permission_level", None),
            }
            for base in self._api.bases()
        ]

    @retry_airtable_operation
    def update_record(
        self, base_id: str, table_name: str, record_id: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """
        Update one record, changing only the fields given.

        Args:
            base_id: The Airtable base ID
            table_name: The table name
            record_id: The record ID to update (``rec...``)
            fields: Field names and their new values

        Returns:
            The updated record
        """
        table = self.get_table(base_id, table_name)
        return table.update(record_id, fields)

    @retry_airtable_operation
    def batch_update(
        self, base_id: str, table_name: str, records: List[Dict[str, Any]]
    ) -> List[Dict[str, Any]]:
        """
        Update several records, changing only the fields given.

        Args:
            base_id: The Airtable base ID
            table_name: The table name
            records: Dicts of ``{"id": "rec...", "fields": {...}}``

        Returns:
            List of updated records
        """
        table = self.get_table(base_id, table_name)
        return table.batch_update(records)

    @retry_airtable_operation
    def batch_delete(
        self, base_id: str, table_name: str, record_ids: List[str]
    ) -> List[Dict[str, Any]]:
        """
        Delete records by ID.

        The API cannot undo this. Airtable keeps deleted records in the base's
        trash for a limited time, restorable only in the UI. Check what links to
        a record before deleting it, so nothing linked is orphaned.

        Args:
            base_id: The Airtable base ID
            table_name: The table name
            record_ids: Record IDs to delete (``rec...``). pyairtable splits
                them into Airtable's limit of 10 per request.

        Returns:
            List of ``{"id": ..., "deleted": True}`` dicts
        """
        if not record_ids:
            return []
        table = self.get_table(base_id, table_name)
        return table.batch_delete(record_ids)

    @retry_airtable_operation
    def create_record(
        self, base_id: str, table_name: str, fields: Dict[str, Any]
    ) -> Dict[str, Any]:
        """Create one record from a dict of field names and values, and return it."""
        table = self.get_table(base_id, table_name)
        return table.create(fields)

    @retry_airtable_operation
    def batch_upsert(
        self,
        base_id: str,
        table_name: str,
        records: List[Dict[str, Any]],
        key_fields: List[str],
        replace: bool = False,
    ) -> Dict[str, Any]:
        """
        Update records that match on key fields, and create the rest.

        Table records that are not in ``records`` are left alone; this never
        deletes.

        Args:
            base_id: The Airtable base ID
            table_name: The table name
            records: Dicts of ``{"fields": {...}}``, each including every field
                in ``key_fields``
            key_fields: Field names to match existing records on, typically one
                unique field like ``["Email"]``
            replace: When True, fields missing from ``fields`` are CLEARED on
                existing records. By default they are left as they are.

        Returns:
            Dict of ``createdRecords`` and ``updatedRecords`` (lists of record
            IDs) and ``records`` (full record objects)

        Examples:
            >>> result = connector.batch_upsert(
            ...     "appXXX", "Volunteers",
            ...     [{"fields": {"Email": "a@b.com", "First Name": "Alice"}}],
            ...     key_fields=["Email"],
            ... )
            >>> len(result["createdRecords"]), len(result["updatedRecords"])
        """
        if not records:
            return {"createdRecords": [], "updatedRecords": [], "records": []}
        table = self.get_table(base_id, table_name)
        return table.batch_upsert(
            records, key_fields=key_fields, replace=replace
        )
