"""Abstract base class for all CCEF connectors."""

import logging
from abc import ABC, abstractmethod
from typing import Any, Optional

from .credentials import CredentialManager

logger = logging.getLogger(__name__)


class BaseConnection(ABC):
    """
    Abstract base class for all CCEF connectors.

    Usable as a context manager: entering connects, leaving disconnects.

    Attributes:
        _client: The underlying API client, for connectors that have one
        _is_connected: Whether :meth:`connect` has succeeded
        _credential_manager: The shared credential manager

    Examples:
        >>> with connector as conn:
        ...     ...
    """

    def __init__(self) -> None:
        """Set up an unconnected instance; no network call is made."""
        self._client: Optional[Any] = None
        self._is_connected: bool = False
        self._credential_manager = CredentialManager()
        logger.debug(f"Initialized {self.__class__.__name__}")

    @abstractmethod
    def connect(self) -> None:
        """
        Connect to the service.

        Raises:
            ConnectionError: If connection fails
            CredentialError: If credentials are missing or invalid
        """
        pass

    @abstractmethod
    def disconnect(self) -> None:
        """Close the connection and release its resources."""
        pass

    @abstractmethod
    def health_check(self) -> bool:
        """Return True if the connection works, False otherwise."""
        pass

    def is_connected(self) -> bool:
        """Return whether :meth:`connect` has succeeded. Does not contact the service."""
        return self._is_connected

    def __enter__(self) -> "BaseConnection":
        """Connect, and return self."""
        self.connect()
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        """Disconnect. Exceptions propagate."""
        self.disconnect()

    def __repr__(self) -> str:
        """Show the class name and connection status."""
        status = "connected" if self._is_connected else "disconnected"
        return f"<{self.__class__.__name__} status={status}>"
