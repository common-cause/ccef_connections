"""Configuration read from a Google Sheet, with caching and environment overrides."""

import logging
import os
import time
from typing import Any, Dict, Optional

from .connectors.sheets import SheetsConnector
from .exceptions import ConfigurationError

logger = logging.getLogger(__name__)


class ConfigManager:
    """
    Application configuration read from a Google Sheet.

    The worksheet needs ``Section``, ``Key`` and ``Value`` columns; others are ignored:

    | Section    | Key        | Value        | Description          |
    |------------|------------|--------------|----------------------|
    | airtable   | base_id    | appXXX       | Airtable base ID     |
    | airtable   | table_name | Test Input   | Table name           |

    An environment variable ``CCEF_{SECTION}_{KEY}`` overrides the value of a key that
    is in the sheet. It cannot add a key.

    Values are converted: "true", "yes" and "1" become True; "false", "no" and "0"
    become False; other numbers become int or float.

    Examples:
        >>> config_mgr = ConfigManager(sheets_id='YOUR_SPREADSHEET_ID')
        >>> base_id = config_mgr.get('airtable', 'base_id')
        >>> config_mgr.refresh()  # re-read the sheet now
    """

    def __init__(
        self,
        sheets_id: str,
        worksheet_name: str = "Config",
        ttl: int = 300,
        auto_refresh: bool = True,
    ) -> None:
        """
        Set up the manager. The sheet is read on first use.

        Args:
            sheets_id: Google Sheets spreadsheet ID
            worksheet_name: Worksheet holding the config
            ttl: Cache lifetime in seconds
            auto_refresh: Re-read the sheet when the cache is empty or expired. If
                False, call :meth:`refresh` before the first read.
        """
        self._sheets_id = sheets_id
        self._worksheet_name = worksheet_name
        self._ttl = ttl
        self._auto_refresh = auto_refresh

        self._config_cache: Optional[Dict[str, Dict[str, Any]]] = None
        self._cache_timestamp: float = 0.0

        self._sheets_connector: Optional[SheetsConnector] = None

        logger.debug(f"Initialized ConfigManager (TTL: {ttl}s)")

    def get_config(self, refresh_if_expired: bool = True) -> Dict[str, Dict[str, Any]]:
        """
        Get the whole configuration as ``{section: {key: value}}``.

        Args:
            refresh_if_expired: If False, return an expired cache instead of
                re-reading the sheet

        Raises:
            ConfigurationError: If the sheet cannot be read, or nothing is cached and
                refreshing is off

        Examples:
            >>> config = config_mgr.get_config()
            >>> print(config['airtable']['base_id'])
        """
        current_time = time.time()

        if self._config_cache is not None and not self._is_cache_expired(current_time):
            logger.debug("Returning cached configuration")
            return self._config_cache

        if self._auto_refresh and refresh_if_expired:
            logger.debug("Cache expired or empty, refreshing configuration")
            self.refresh()
            if self._config_cache is None:
                raise ConfigurationError("Failed to load configuration")
            return self._config_cache

        # Refreshing is off, so an expired cache is better than nothing.
        if self._config_cache is not None:
            logger.warning("Returning expired cached configuration")
            return self._config_cache

        raise ConfigurationError(
            "No configuration available. Call refresh() to load from Google Sheets."
        )

    def refresh(self) -> None:
        """
        Re-read the configuration from Google Sheets and update the cache.

        Raises:
            ConfigurationError: If configuration cannot be loaded
        """
        try:
            logger.info("Refreshing configuration from Google Sheets")

            if self._sheets_connector is None:
                self._sheets_connector = SheetsConnector()

            config_data = self._sheets_connector.get_worksheet_as_dicts(
                self._sheets_id, self._worksheet_name
            )

            config = self._parse_config(config_data)

            config = self._apply_env_overrides(config)

            self._config_cache = config
            self._cache_timestamp = time.time()

            logger.info(f"Configuration refreshed successfully ({len(config)} sections)")

        except Exception as e:
            logger.error(f"Failed to refresh configuration: {str(e)}")
            raise ConfigurationError(f"Failed to refresh configuration: {str(e)}") from e

    def get(
        self, section: str, key: str, default: Any = None
    ) -> Any:
        """
        Get one configuration value, or ``default`` if the section or key is missing.

        Examples:
            >>> model = config_mgr.get('openai', 'model', default='gpt-4o')
        """
        config = self.get_config()
        return config.get(section, {}).get(key, default)

    def clear_cache(self) -> None:
        """Clear the configuration cache."""
        self._config_cache = None
        self._cache_timestamp = 0.0
        logger.debug("Configuration cache cleared")

    def _is_cache_expired(self, current_time: float) -> bool:
        """Return whether the cache is at least ``ttl`` seconds old."""
        age = current_time - self._cache_timestamp
        return age >= self._ttl

    def _parse_config(
        self, config_data: list[Dict[str, Any]]
    ) -> Dict[str, Dict[str, Any]]:
        """
        Turn sheet rows into ``{section: {key: value}}``.

        Rows look like ``{'Section': 'airtable', 'Key': 'base_id', 'Value': 'appXXX'}``.
        Rows without a section or key are skipped with a warning.
        """
        config: Dict[str, Dict[str, Any]] = {}

        for row in config_data:
            section = row.get("Section", "").strip()
            key = row.get("Key", "").strip()
            value = row.get("Value", "")

            if not section or not key:
                logger.warning(f"Skipping invalid config row: {row}")
                continue

            if section not in config:
                config[section] = {}

            config[section][key] = self._convert_value(value)

        return config

    def _convert_value(self, value: Any) -> Any:
        """
        Convert a string to bool, int or float, in that order, if it looks like one.

        "1" and "0" therefore become True and False, not integers. Values that are not
        strings, and strings that match nothing, come back unchanged.
        """
        if not isinstance(value, str):
            return value

        value_lower = value.lower()
        if value_lower in ("true", "yes", "1"):
            return True
        if value_lower in ("false", "no", "0"):
            return False

        try:
            return int(value)
        except ValueError:
            pass

        try:
            return float(value)
        except ValueError:
            pass

        return value

    def _apply_env_overrides(
        self, config: Dict[str, Dict[str, Any]]
    ) -> Dict[str, Dict[str, Any]]:
        """
        Replace values with ``CCEF_{SECTION}_{KEY}`` environment variables, in place.

        Only keys already in ``config`` are looked up.
        """
        for section in config:
            for key in config[section]:
                env_var = f"CCEF_{section.upper()}_{key.upper()}"
                env_value = os.getenv(env_var)

                if env_value is not None:
                    config[section][key] = self._convert_value(env_value)
                    logger.debug(f"Applied env override: {env_var}")

        return config

    @property
    def cache_age(self) -> float:
        """Age of the cache in seconds, or 0 if there is no cache."""
        if self._cache_timestamp == 0:
            return 0.0
        return time.time() - self._cache_timestamp

    @property
    def is_cache_valid(self) -> bool:
        """Whether there is a cache and it has not expired."""
        if self._config_cache is None:
            return False
        return not self._is_cache_expired(time.time())
