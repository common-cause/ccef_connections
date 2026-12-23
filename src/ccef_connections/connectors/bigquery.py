"""BigQuery connector for reading and writing, using a service account."""

import logging
from typing import Any, Dict, List, Optional, Literal

from google.api_core.exceptions import NotFound
from google.cloud import bigquery
from google.oauth2.service_account import Credentials

from ..core.base import BaseConnection
from ..core.retry import retry_google_operation
from ..exceptions import ConnectionError, CredentialError, QueryError, WriteError

logger = logging.getLogger(__name__)

WriteDisposition = Literal["append", "replace", "fail_if_exists"]

# The Drive scope is needed to query external tables backed by Google Sheets.
# Without it they fail with "Permission denied while getting Drive credentials",
# and the default cloud-platform scope does not cover it.
BIGQUERY_SCOPES = [
    "https://www.googleapis.com/auth/bigquery",
    "https://www.googleapis.com/auth/drive",
]


class BigQueryConnector(BaseConnection):
    """
    BigQuery connector: queries, DML, streaming inserts and DataFrame loads.

    Methods connect on first use. Table IDs are 'dataset.table', which uses the
    connector's project, or 'project.dataset.table'.

    Examples:
        >>> connector = BigQueryConnector(project_id='your-project')
        >>> results = connector.query("SELECT * FROM dataset.table LIMIT 10")
        >>> connector.insert_rows('dataset.table', [{'col1': 'val1', 'col2': 'val2'}])
        >>>
        >>> # Needs the [pandas] extra
        >>> df = pd.DataFrame({'col1': [1, 2, 3], 'col2': ['a', 'b', 'c']})
        >>> connector.load_dataframe(df, 'dataset.table', if_exists='append')
    """

    def __init__(
        self,
        project_id: Optional[str] = None,
        credential_name: str = "BIGQUERY_CREDENTIALS",
    ) -> None:
        """
        Args:
            project_id: GCP project ID. Defaults to the credential's own project.
            credential_name: Service-account credential to use, without the
                ``_PASSWORD`` suffix. Pass another name (e.g.
                ``BIGQUERY_CC_CREDENTIALS``) to connect as a second service
                account, such as one that can write to a different GCP project.
        """
        super().__init__()
        self._project_id = project_id
        self._credential_name = credential_name
        self._credentials: Optional[Credentials] = None

    def connect(self) -> None:
        """
        Build the BigQuery client from the service account credentials.

        Raises:
            CredentialError: If the credentials are missing or invalid, or no
                project ID is available
            ConnectionError: If anything else fails
        """
        try:
            creds_dict = self._credential_manager.get_bigquery_credentials(
                self._credential_name
            )

            self._credentials = Credentials.from_service_account_info(
                creds_dict, scopes=BIGQUERY_SCOPES
            )

            if self._project_id is None:
                self._project_id = creds_dict.get("project_id")

            if not self._project_id:
                raise CredentialError(
                    "Project ID must be provided either in constructor or credentials"
                )

            self._client = bigquery.Client(
                credentials=self._credentials, project=self._project_id
            )
            self._is_connected = True
            logger.info(f"Successfully connected to BigQuery (project: {self._project_id})")
        except CredentialError:
            logger.error("Failed to connect to BigQuery: missing credentials")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to BigQuery: {str(e)}")
            raise ConnectionError(f"Failed to connect to BigQuery: {str(e)}") from e

    def disconnect(self) -> None:
        if self._client:
            self._client.close()
        self._client = None
        self._credentials = None
        self._is_connected = False
        logger.debug("Disconnected from BigQuery")

    def health_check(self) -> bool:
        """Whether a client exists. Makes no API call."""
        return self._is_connected and self._client is not None

    @retry_google_operation
    def query(
        self,
        sql: str,
        params: Optional[List[Any]] = None,
        timeout: Optional[float] = None,
    ) -> bigquery.table.RowIterator:
        """
        Run a SQL query and wait for it to finish.

        Args:
            sql: SQL query string
            params: BigQuery query parameters, e.g.
                ``[bigquery.ScalarQueryParameter("state", "STRING", "PA")]``
            timeout: Seconds to wait for the HTTP request that starts the query.
                It does not limit how long the query runs.

        Returns:
            RowIterator with query results; read a row as ``row['column_name']``

        Raises:
            QueryError: If the query fails
        """
        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to BigQuery")

        try:
            logger.debug(f"Executing query: {sql[:100]}...")
            job_config = bigquery.QueryJobConfig()

            if params:
                job_config.query_parameters = params

            query_job = self._client.query(sql, job_config=job_config, timeout=timeout)
            results = query_job.result()
            logger.debug(f"Query completed: {results.total_rows} rows")
            return results
        except Exception as e:
            logger.error(f"Query failed: {str(e)}")
            raise QueryError(f"Query failed: {str(e)}") from e

    @retry_google_operation
    def query_to_dataframe(
        self,
        sql: str,
        params: Optional[List[Any]] = None,
        timeout: Optional[float] = None,
    ) -> Any:
        """
        Run a SQL query and return the results as a pandas DataFrame.

        Arguments are as in :meth:`query`.

        Raises:
            QueryError: If the query fails
            ImportError: If pandas is not installed
        """
        # Only checks that pandas is installed; to_dataframe() below uses it.
        try:
            import pandas as pd  # noqa: F401
        except ImportError:
            raise ImportError(
                "pandas is required for query_to_dataframe. "
                "Install with: pip install ccef-connections[pandas]"
            )

        results = self.query(sql, params, timeout)
        # Use REST, never the BigQuery Storage Read API, which to_dataframe()
        # would pick if google-cloud-bigquery-storage is installed. Its gRPC
        # library offers only P-256 key exchange. REST uses the stdlib ssl module,
        # which negotiates post-quantum hybrid TLS with OpenSSL >= 3.5.
        df = results.to_dataframe(create_bqstorage_client=False)
        logger.debug(f"Converted query results to DataFrame: {len(df)} rows")
        return df

    @retry_google_operation
    def table_exists(self, table_id: str) -> bool:
        """
        Check if a table exists.

        Returns:
            True if the table exists, False if BigQuery says it does not

        Raises:
            Exception: The client's own error for anything but "not found" (no
                permission, timeout, expired login). Callers create or overwrite a
                table on False, so "could not tell" must not return it.
        """
        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to BigQuery")

        try:
            full_table_id = self._get_full_table_id(table_id)
            self._client.get_table(full_table_id)
            logger.debug(f"Table exists: {table_id}")
            return True
        except NotFound:
            logger.debug(f"Table does not exist: {table_id}")
            return False

    @retry_google_operation
    def insert_rows(
        self, table_id: str, rows: List[Dict[str, Any]]
    ) -> None:
        """
        Insert rows with a streaming insert.

        For batch jobs, where waiting out a transient failure is fine. In a
        request handler use :meth:`stream_rows`.

        Args:
            table_id: 'dataset.table' or 'project.dataset.table'; must exist
            rows: One dict per row, keyed by column name

        Raises:
            WriteError: If the insert fails or BigQuery rejects any row
        """
        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to BigQuery")

        try:
            full_table_id = self._get_full_table_id(table_id)
            table = self._client.get_table(full_table_id)
            errors = self._client.insert_rows_json(table, rows)

            if errors:
                error_msg = f"Insert failed with errors: {errors}"
                logger.error(error_msg)
                raise WriteError(error_msg)

            logger.info(f"Successfully inserted {len(rows)} rows into {table_id}")
        except WriteError:
            raise
        except Exception as e:
            logger.error(f"Insert failed: {str(e)}")
            raise WriteError(f"Insert failed: {str(e)}") from e

    def stream_rows(
        self,
        table_id: str,
        rows: List[Dict[str, Any]],
        timeout: float = 10.0,
    ) -> None:
        """
        Streaming insert with a time limit and no retries, for webhook receivers.

        :meth:`insert_rows` sets no timeout, and the BigQuery client retries it
        for up to ten minutes. In a receiver that holds a request thread, and
        enough of them stall the service. This fails fast so the sender's own
        retries provide the durability. It also skips the ``get_table`` call
        that ``insert_rows`` makes each time.

        Args:
            table_id: 'dataset.table' or 'project.dataset.table'
            rows: One dict per row, keyed by column name
            timeout: Timeout in seconds for the insert request

        Raises:
            WriteError: If the insert fails, times out, or BigQuery returns
                per-row errors. Answer with a non-2xx so the sender retries.

        Examples:
            >>> try:
            ...     connector.stream_rows('tatango_sync.staging_tt_optout_events', [row])
            ... except WriteError:
            ...     return "storage unavailable", 503  # sender will retry
        """
        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to BigQuery")

        full_table_id = self._get_full_table_id(table_id)
        try:
            errors = self._client.insert_rows_json(
                full_table_id, rows, retry=None, timeout=timeout
            )
        except Exception as e:
            logger.error(f"Streaming insert failed for {table_id}: {str(e)}")
            raise WriteError(f"Streaming insert failed for {table_id}: {str(e)}") from e

        if errors:
            logger.error(f"Streaming insert returned errors for {table_id}: {errors}")
            raise WriteError(f"Streaming insert returned errors for {table_id}: {errors}")

        logger.debug(f"Streamed {len(rows)} rows into {table_id}")

    @retry_google_operation
    def load_dataframe(
        self,
        df: Any,
        table_id: str,
        if_exists: WriteDisposition = "append",
    ) -> None:
        """
        Load a pandas DataFrame into a BigQuery table and wait for the job.

        Args:
            df: pandas DataFrame to load
            table_id: 'dataset.table' or 'project.dataset.table'
            if_exists: 'append'; 'replace', which erases the table's existing
                rows; or 'fail_if_exists', which fails only if the table
                already contains data

        Raises:
            WriteError: If the load fails
            ImportError: If pandas is not installed
        """
        # Only checks that pandas is installed; the caller supplies the DataFrame.
        try:
            import pandas as pd  # noqa: F401
        except ImportError:
            raise ImportError(
                "pandas is required for load_dataframe. "
                "Install with: pip install ccef-connections[pandas]"
            )

        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to BigQuery")

        try:
            full_table_id = self._get_full_table_id(table_id)

            write_disposition_map = {
                "append": bigquery.WriteDisposition.WRITE_APPEND,
                "replace": bigquery.WriteDisposition.WRITE_TRUNCATE,
                "fail_if_exists": bigquery.WriteDisposition.WRITE_EMPTY,
            }

            job_config = bigquery.LoadJobConfig(
                write_disposition=write_disposition_map[if_exists]
            )

            job = self._client.load_table_from_dataframe(
                df, full_table_id, job_config=job_config
            )
            job.result()  # Wait for job to complete

            logger.info(f"Successfully loaded {len(df)} rows into {table_id}")
        except Exception as e:
            logger.error(f"Load failed: {str(e)}")
            raise WriteError(f"Load failed: {str(e)}") from e

    @retry_google_operation
    def execute_dml(self, sql: str) -> int:
        """
        Run a DML statement (UPDATE, DELETE, etc.) and wait for it to finish.

        Returns:
            Number of affected rows

        Raises:
            QueryError: If the statement fails
        """
        if not self._is_connected or self._client is None:
            self.connect()

        if self._client is None:
            raise ConnectionError("Not connected to BigQuery")

        try:
            logger.debug(f"Executing DML: {sql[:100]}...")
            query_job = self._client.query(sql)
            query_job.result()  # Wait for job to complete
            rows_affected = query_job.num_dml_affected_rows or 0
            logger.info(f"DML completed: {rows_affected} rows affected")
            return rows_affected
        except Exception as e:
            logger.error(f"DML failed: {str(e)}")
            raise QueryError(f"DML failed: {str(e)}") from e

    def _get_full_table_id(self, table_id: str) -> str:
        """Add the connector's project to a 'dataset.table' ID."""
        parts = table_id.split(".")
        if len(parts) == 2:
            return f"{self._project_id}.{table_id}"
        return table_id

    @property
    def project_id(self) -> Optional[str]:
        """The GCP project in use; None until connected if it comes from the credential."""
        return self._project_id
