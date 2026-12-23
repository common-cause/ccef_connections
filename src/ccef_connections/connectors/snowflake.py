"""
Snowflake connector: read access to the CCEF Snowflake replica (``CMNC_DATA``).

The replica carries the ROI Solutions CRM data, the Unite data model, and Fivetran
mirrors of the BigQuery datasets.

Configuration
-------------
Each connection setting is resolved as **explicit keyword > environment variable >
built-in default**. The password always comes from ``SNOWFLAKE_CREDENTIALS_PASSWORD``::

    SnowflakeConnector()                        # everything from the environment
    SnowflakeConnector(schema="DATA_MODEL")     # override one setting

⚠ 60-second statement timeout
-----------------------------
``READER_WH`` stops every statement at **60 seconds, at the warehouse level**. That
overrides the session's ``STATEMENT_TIMEOUT_IN_SECONDS``, and the ``PUBLIC`` role
cannot raise it, so a ``timeout`` argument here can only lower the limit. For a bigger
join, pull narrow slices and combine them client-side, or pre-aggregate elsewhere.

⚠ Read-only
-----------
The service account is read-only, so there are no write methods. ``CREATE TEMPORARY
TABLE`` fails too, so join client-side instead of staging tables.
"""

import logging
from typing import Any, Dict, List, Optional, Sequence, Tuple

import snowflake.connector

from ..core.base import BaseConnection
from ..core.retry import retry_snowflake_operation
from ..exceptions import (
    AuthenticationError,
    ConnectionError,
    CredentialError,
    QueryError,
)

logger = logging.getLogger(__name__)

# ``role`` has no default on purpose. An unset role lands on the account's default role,
# which may not see the ``BQ_*`` mirror schemas, and a query then fails with "object does
# not exist" rather than a permission error.
DEFAULTS: Dict[str, str] = {
    "warehouse": "READER_WH",
    "database": "CMNC_DATA",
    "schema": "ROI",
}

# Settings that must be supplied; a missing one raises CredentialError.
REQUIRED_SETTINGS: Tuple[str, ...] = ("account", "user", "role")

# Environment variable per setting. The password goes through CredentialManager instead.
ENV_VARS: Dict[str, str] = {
    "account": "SNOWFLAKE_ACCOUNT",
    "user": "SNOWFLAKE_USER",
    "role": "SNOWFLAKE_ROLE",
    "warehouse": "SNOWFLAKE_WAREHOUSE",
    "database": "SNOWFLAKE_DATABASE",
    "schema": "SNOWFLAKE_SCHEMA",
}


class SnowflakeConnector(BaseConnection):
    """
    Snowflake connector for read access to the CCEF replica.

    Queries connect on first use, so calling connect() is optional.

    Examples:
        >>> connector = SnowflakeConnector()
        >>> cols, rows = connector.query("SELECT CURRENT_ROLE()")
        >>> for row in connector.query_dicts("SELECT ROI_ID FROM ACCOUNT_PROFILE LIMIT 5"):
        ...     print(row["ROI_ID"])
        >>>
        >>> # Another schema; the connection closes on exit
        >>> with SnowflakeConnector(schema="DATA_MODEL") as unite:
        ...     cols, rows = unite.query("SELECT COUNT(*) FROM FACT_TRANSACTION")
    """

    def __init__(
        self,
        account: Optional[str] = None,
        user: Optional[str] = None,
        role: Optional[str] = None,
        warehouse: Optional[str] = None,
        database: Optional[str] = None,
        schema: Optional[str] = None,
        timeout: Optional[int] = None,
    ) -> None:
        """
        Args:
            account: Snowflake account identifier (env ``SNOWFLAKE_ACCOUNT``). Required
            user: Snowflake user (env ``SNOWFLAKE_USER``). Required
            role: Role to assume (env ``SNOWFLAKE_ROLE``). Required
            warehouse: Warehouse (env ``SNOWFLAKE_WAREHOUSE``, default ``READER_WH``)
            database: Database (env ``SNOWFLAKE_DATABASE``, default ``CMNC_DATA``)
            schema: Default schema (env ``SNOWFLAKE_SCHEMA``, default ``ROI``)
            timeout: Session statement timeout in seconds. **Can only lower the
                warehouse limit, never raise it**
        """
        super().__init__()
        self._overrides: Dict[str, Optional[str]] = {
            "account": account,
            "user": user,
            "role": role,
            "warehouse": warehouse,
            "database": database,
            "schema": schema,
        }
        self._timeout = timeout
        self._config: Optional[Dict[str, Any]] = None

    def _resolve_config(self) -> Dict[str, Any]:
        """
        Resolve the settings into ``snowflake.connector.connect`` kwargs, password included.

        Raises:
            CredentialError: If the password or a required setting is missing. The
                message names the setting and its environment variable
        """
        creds = self._credential_manager.get_snowflake_credentials()

        config: Dict[str, Any] = {"password": creds["password"]}
        for setting, env_var in ENV_VARS.items():
            value = self._overrides.get(setting) or creds.get(setting) or DEFAULTS.get(setting)
            config[setting] = value

        missing = [s for s in REQUIRED_SETTINGS if not config.get(s)]
        if missing:
            details = ", ".join(f"{s} (env {ENV_VARS[s]})" for s in missing)
            raise CredentialError(
                f"Snowflake connection is missing required setting(s): {details}. "
                f"Pass them to SnowflakeConnector(...) or set the environment "
                f"variables."
            )

        if self._timeout is not None:
            # Can only lower the warehouse-level limit (see the module docstring).
            config["session_parameters"] = {
                "STATEMENT_TIMEOUT_IN_SECONDS": self._timeout
            }
        return config

    @property
    def config(self) -> Dict[str, Any]:
        """
        The resolved connection settings, with the password replaced by ``"***"``.

        Safe to log. Useful when a query hits the wrong schema.
        """
        config = dict(self._config or self._resolve_config())
        if "password" in config:
            config["password"] = "***"
        return config

    def connect(self) -> None:
        """
        Establish the Snowflake connection.

        Raises:
            CredentialError: If the password or a required setting is missing
            AuthenticationError: If Snowflake rejects the credentials
            ConnectionError: If the connection fails for any other reason. The
                replica is IP-allowlisted, so a new network fails here
        """
        try:
            self._config = self._resolve_config()
        except CredentialError:
            logger.error("Failed to connect to Snowflake: credentials incomplete")
            raise

        try:
            self._client = snowflake.connector.connect(**self._config)
            self._is_connected = True
            logger.info(
                "Connected to Snowflake (account: %s, role: %s, warehouse: %s, "
                "database: %s, schema: %s)",
                self._config.get("account"),
                self._config.get("role"),
                self._config.get("warehouse"),
                self._config.get("database"),
                self._config.get("schema"),
            )
        except Exception as e:
            logger.error(f"Failed to connect to Snowflake: {str(e)}")
            raise self._translate(e, "Failed to connect to Snowflake") from e

    def disconnect(self) -> None:
        """Close the Snowflake connection."""
        if self._client is not None:
            try:
                self._client.close()
            except Exception as e:  # a close failure must not mask the real error
                logger.debug(f"Error closing Snowflake connection: {str(e)}")
        self._client = None
        self._is_connected = False
        logger.debug("Disconnected from Snowflake")

    def health_check(self) -> bool:
        """
        Return True if ``SELECT 1`` succeeds, connecting first if needed.

        A real query also catches a session that was closed server-side.
        """
        try:
            _, rows = self.query("SELECT 1")
            return bool(rows)
        except Exception as e:
            logger.warning(f"Snowflake health check failed: {str(e)}")
            return False

    @retry_snowflake_operation
    def query(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        timeout: Optional[int] = None,
    ) -> Tuple[List[str], List[Tuple[Any, ...]]]:
        """
        Run a query and return ``(columns, rows)``: column names, and a list of tuples.

        Args:
            sql: SQL to execute
            params: Bind parameters for ``%s`` placeholders
            timeout: Statement timeout in seconds. **Can only lower the warehouse
                limit.** ⚠ It is set on the session, so it also applies to later
                queries on this connection

        Raises:
            QueryError: If the query fails, including on statement timeout
            CredentialError, AuthenticationError, ConnectionError: As for
                :meth:`connect`, if this call has to connect

        Examples:
            >>> connector = SnowflakeConnector()
            >>> cols, rows = connector.query("SELECT CURRENT_WAREHOUSE()")
            >>> cols
            ['CURRENT_WAREHOUSE()']
        """
        if not self._is_connected or self._client is None:
            self.connect()
        if self._client is None:
            raise ConnectionError("Not connected to Snowflake")

        cursor = self._client.cursor()
        try:
            logger.debug(f"Executing query: {sql[:100]}...")
            if timeout is not None:
                cursor.execute(
                    f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = {int(timeout)}"
                )
            cursor.execute(sql, params) if params else cursor.execute(sql)
            columns = [c[0] for c in cursor.description or []]
            rows = cursor.fetchall()
            logger.debug(f"Query returned {len(rows)} rows")
            return columns, rows
        except Exception as e:
            logger.error(f"Query failed: {str(e)}")
            raise self._translate(e, "Query failed") from e
        finally:
            cursor.close()

    def query_dicts(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        timeout: Optional[int] = None,
    ) -> List[Dict[str, Any]]:
        """
        Run a query and return one dict per row, keyed by column name.

        Arguments and exceptions are the same as for :meth:`query`. Snowflake returns
        unquoted column names in upper case.

        Examples:
            >>> connector = SnowflakeConnector()
            >>> rows = connector.query_dicts("SELECT CURRENT_ROLE() AS ROLE")
            >>> rows[0]["ROLE"]
            'PUBLIC'
        """
        columns, rows = self.query(sql, params, timeout)
        return [dict(zip(columns, row)) for row in rows]

    def query_to_dataframe(
        self,
        sql: str,
        params: Optional[Sequence[Any]] = None,
        timeout: Optional[int] = None,
    ) -> Any:
        """
        Run a query and return the results as a pandas DataFrame.

        Arguments and exceptions are the same as for :meth:`query`. Also raises
        ImportError if pandas is not installed (the ``pandas`` extra).
        """
        try:
            import pandas as pd
        except ImportError:
            raise ImportError(
                "pandas is required for query_to_dataframe. "
                'Install with: pip install "ccef-connections[pandas]"'
            )

        columns, rows = self.query(sql, params, timeout)
        df = pd.DataFrame(rows, columns=columns)
        logger.debug(f"Converted query results to DataFrame: {len(df)} rows")
        return df

    def list_tables(self, schema: Optional[str] = None) -> List[str]:
        """
        List the tables and views in a schema, sorted by name.

        Args:
            schema: Schema to inspect. Defaults to the connector's schema
        """
        target = schema or self.config.get("schema")
        database = self.config.get("database")
        _, rows = self.query(
            f"SELECT TABLE_NAME FROM {database}.INFORMATION_SCHEMA.TABLES "
            f"WHERE TABLE_SCHEMA = %s ORDER BY TABLE_NAME",
            (target,),
        )
        return [str(r[0]) for r in rows]

    def _translate(self, exc: Exception, prefix: str) -> Exception:
        """
        Return the library exception for a driver error, with a hint in the message.

        Snowflake reports several different problems in ways that read like a bad
        credential or bad SQL: a network missing from the IP allowlist, the warehouse
        statement timeout, a write on this read-only account, and a role that can't
        see the object.

        Args:
            exc: The exception raised by the driver
            prefix: Context for the message. One that starts with "Failed to connect"
                makes an unrecognised error a ConnectionError, not a QueryError
        """
        text = str(exc)
        lowered = text.lower()
        errno = getattr(exc, "errno", None)

        if errno == 250001 or "not allowed to access" in lowered or "network policy" in lowered:
            return ConnectionError(
                f"{prefix}: Snowflake refused the connection from this network. "
                f"The replica is IP-allowlisted, so this is usually the current IP "
                f"needing to be added — not a bad credential. Original error: {text}"
            )

        if errno in (390100, 390101) or "incorrect username or password" in lowered:
            return AuthenticationError(
                f"{prefix}: Snowflake rejected the credentials. Check "
                f"SNOWFLAKE_USER and SNOWFLAKE_CREDENTIALS_PASSWORD. "
                f"Original error: {text}"
            )

        if errno == 630 or "statement reached its statement or warehouse timeout" in lowered:
            return QueryError(
                f"{prefix}: the statement hit its timeout. READER_WH enforces a "
                f"60-second limit at the WAREHOUSE level, which overrides any "
                f"session timeout and cannot be raised by PUBLIC. Pull narrower "
                f"slices and join client-side, or pre-aggregate. "
                f"Original error: {text}"
            )

        if errno == 370001 or "read-only" in lowered:
            return QueryError(
                f"{prefix}: this account is read-only, so writes and "
                f"CREATE TEMPORARY TABLE are not available. Combine results "
                f"client-side instead of staging them. Original error: {text}"
            )

        if "does not exist or not authorized" in lowered:
            role = (self._config or {}).get("role") or self._overrides.get("role")
            role_note = f"role {role}" if role else f"the configured role ({ENV_VARS['role']})"
            return QueryError(
                f"{prefix}: object not found, or not visible to {role_note} "
                f"(set by {ENV_VARS['role']}). A role that cannot see a schema reports "
                f"it as a missing object rather than a permission error, so check the "
                f"role before the spelling. Original error: {text}"
            )

        if prefix.startswith("Failed to connect"):
            return ConnectionError(f"{prefix}: {text}")
        return QueryError(f"{prefix}: {text}")
