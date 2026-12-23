"""Exceptions raised by the connectors. All derive from CCEFConnectionError."""

from typing import Optional


class CCEFConnectionError(Exception):
    """Base exception for all CCEF connection errors."""

    pass


class CredentialError(CCEFConnectionError):
    """Raised when a credential or connection setting is missing or malformed."""

    pass


class ConnectionError(CCEFConnectionError):
    """Raised when a request fails in transport or the API answers with an error status.

    ``status_code`` is the HTTP status when the API answered, and None when it did not
    (timeout, reset connection) or the connector does not set it. Test it rather than
    searching the message: a transport error's message contains the request URL, and an
    id in that URL can contain "404".
    """

    def __init__(self, *args: object, status_code: Optional[int] = None) -> None:
        super().__init__(*args)
        self.status_code = status_code


class AuthenticationError(CCEFConnectionError):
    """Raised when the service rejects the credentials, or they lack a permission."""

    pass


class RateLimitError(CCEFConnectionError):
    """
    Raised when an API rate limit is exceeded.

    ``retry_after`` is the number of seconds to wait before retrying, or None if the
    connector does not know.
    """

    def __init__(self, message: str, retry_after: int = None) -> None:
        """Set the message and ``retry_after`` (seconds)."""
        super().__init__(message)
        self.retry_after = retry_after


class ConfigurationError(CCEFConnectionError):
    """Raised when configuration is invalid or missing."""

    pass


class QueryError(CCEFConnectionError):
    """Raised when a query fails (BigQuery or Snowflake)."""

    pass


class WriteError(CCEFConnectionError):
    """Raised when a write fails or is refused (BigQuery, GitHub, Render or SFTP)."""

    pass
