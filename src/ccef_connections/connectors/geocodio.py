"""
Geocodio connector: forward and reverse geocoding with API v1.10.

Covers the US and Canada in both directions, and Mexico forward only.
"""

import logging
from typing import Any, Dict, List, Optional, Union

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_geocodio_operation
from ..exceptions import ConnectionError, CredentialError, RateLimitError

logger = logging.getLogger(__name__)

GEOCODIO_API_BASE = "https://api.geocod.io/v1.10"


class GeocodioConnector(BaseConnection):
    """
    Geocodio connector for single and batch geocoding, forward and reverse.

    The API key is read from ``GEOCODIO_API_KEY_PASSWORD`` (a plain string, not
    JSON). Methods connect on first use.

    Every method takes ``fields``, a list of extra data to append to each
    result: ``"cd"`` (congressional districts), ``"stateleg"`` (state
    legislatures), ``"census"``, ``"timezone"``, ``"school"``, ``"zip4"``.

    Every method raises RateLimitError on HTTP 429, after 5 attempts, and
    ConnectionError if the request fails or Geocodio refuses it.

    Examples:
        >>> connector = GeocodioConnector()
        >>> result = connector.geocode("1600 Pennsylvania Ave NW, Washington, DC")
        >>> print(result["results"][0]["location"])
        {'lat': 38.89767, 'lng': -77.03655}

        >>> results = connector.batch_geocode(
        ...     ["1600 Pennsylvania Ave NW, DC", "350 Fifth Ave, New York, NY"],
        ...     fields=["cd", "stateleg"],
        ... )
    """

    def __init__(self) -> None:
        super().__init__()
        self._api_key: Optional[str] = None

    def connect(self) -> None:
        """
        Load the API key. Makes no API call, so a bad key fails on first use.

        Raises:
            CredentialError: If ``GEOCODIO_API_KEY_PASSWORD`` is not set
            ConnectionError: If credential loading fails for any other reason
        """
        try:
            self._api_key = self._credential_manager.get_geocodio_key()
            self._is_connected = True
            logger.info("Successfully connected to Geocodio")
        except CredentialError:
            # Not wrapped: CredentialError and ConnectionError are siblings, so
            # wrapping would hide this from callers that catch CredentialError.
            logger.error("Failed to connect to Geocodio: credentials missing")
            raise
        except Exception as e:
            logger.error(f"Failed to connect to Geocodio: {str(e)}")
            raise ConnectionError(f"Failed to connect to Geocodio: {str(e)}") from e

    def disconnect(self) -> None:
        self._api_key = None
        self._is_connected = False
        logger.debug("Disconnected from Geocodio")

    def health_check(self) -> bool:
        """Whether an API key is loaded. Makes no API call."""
        return bool(self._is_connected and self._api_key)

    def _ensure_connected(self) -> None:
        if not self._is_connected:
            self.connect()

    def _base_params(self, fields: Optional[List[str]] = None) -> Dict[str, str]:
        """
        Build the query parameters: ``api_key`` and any ``fields``.

        Connects first. ``requests`` silently drops a parameter whose value is
        None, so reading the key before connecting would send the request without
        one, and Geocodio answers that with a misleading 403 "Invalid API key".

        Raises:
            ConnectionError: If no API key is available after connecting
        """
        self._ensure_connected()
        if not self._api_key:
            raise ConnectionError(
                "Geocodio API key is unavailable after connect(); refusing to send an "
                "unauthenticated request (it would return a misleading 403 "
                '"Invalid API key")'
            )
        params: Dict[str, str] = {"api_key": self._api_key}
        if fields:
            params["fields"] = ",".join(fields)
        return params

    def _request(
        self,
        method: str,
        endpoint: str,
        params: Optional[Dict[str, Any]] = None,
        json_body: Optional[Any] = None,
    ) -> Dict[str, Any]:
        """
        Make one request and return the parsed JSON.

        Args:
            method: ``"GET"`` or ``"POST"``
            endpoint: Path relative to the base URL (e.g. ``"/geocode"``)
            params: Query parameters from :meth:`_base_params`, which adds the
                API key. This method does not add it.
            json_body: JSON body for POST requests

        Raises:
            RateLimitError: On HTTP 429
            ConnectionError: On any other HTTP error or network failure
        """
        self._ensure_connected()
        url = f"{GEOCODIO_API_BASE}{endpoint}"

        try:
            resp = requests.request(
                method,
                url,
                params=params,
                json=json_body,
                timeout=60,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Geocodio request failed: {e}") from e

        if resp.status_code == 429:
            retry_after = int(resp.headers.get("Retry-After", 60))
            raise RateLimitError(
                f"Geocodio rate limit exceeded, retry after {retry_after}s",
                retry_after=retry_after,
            )

        if resp.status_code >= 400:
            raise ConnectionError(
                f"Geocodio API error {resp.status_code}: {resp.text}"
            )

        return resp.json()

    @retry_geocodio_operation
    def geocode(
        self,
        address: str,
        fields: Optional[List[str]] = None,
        limit: int = 1,
    ) -> Dict[str, Any]:
        """
        Geocode a single address (address → coordinates).

        Args:
            address: Full address on one line
            fields: Extra data to append (see the class docstring)
            limit: Maximum number of candidate results to return

        Returns:
            Dict of ``"input"`` and ``"results"``. Each result has
            ``"formatted_address"``, ``"location"`` (``{"lat": ..., "lng": ...}``),
            ``"accuracy"``, ``"accuracy_type"`` and ``"source"``.
        """
        params = self._base_params(fields)
        params["q"] = address
        params["limit"] = str(limit)
        return self._request("GET", "/geocode", params=params)

    @retry_geocodio_operation
    def batch_geocode(
        self,
        addresses: Union[List[str], Dict[str, str]],
        fields: Optional[List[str]] = None,
        limit: int = 1,
    ) -> Dict[str, Any]:
        """
        Geocode up to 10,000 addresses in a single request.

        Args:
            addresses: A list of address strings, or a dict of your own keys to
                address strings
            fields: Extra data to append (see the class docstring)
            limit: Maximum candidate results per address

        Returns:
            Dict with a ``"results"`` key: a list in input order, or a dict with
            your keys if you passed one. Each value has ``"query"`` and
            ``"response"``; the response is what :meth:`geocode` returns.

        Examples:
            >>> for item in connector.batch_geocode(addresses)["results"]:
            ...     print(item["response"]["results"][0]["location"])
        """
        params = self._base_params(fields)
        params["limit"] = str(limit)
        return self._request("POST", "/geocode", params=params, json_body=addresses)

    @retry_geocodio_operation
    def reverse_geocode(
        self,
        lat: float,
        lng: float,
        fields: Optional[List[str]] = None,
        limit: int = 1,
    ) -> Dict[str, Any]:
        """
        Reverse geocode one coordinate pair (coordinates → address).

        Args:
            lat: Latitude (decimal degrees)
            lng: Longitude (decimal degrees)
            fields: Extra data to append (see the class docstring)
            limit: Maximum number of candidate results

        Returns:
            Dict with a ``"results"`` list; each result is as in :meth:`geocode`
        """
        params = self._base_params(fields)
        params["q"] = f"{lat},{lng}"
        params["limit"] = str(limit)
        return self._request("GET", "/reverse", params=params)

    @retry_geocodio_operation
    def batch_reverse_geocode(
        self,
        coordinates: Union[List[str], Dict[str, str]],
        fields: Optional[List[str]] = None,
        limit: int = 1,
    ) -> Dict[str, Any]:
        """
        Reverse geocode up to 10,000 coordinate pairs in a single request.

        Args:
            coordinates: A list of ``"lat,lng"`` strings, or a dict of your own
                keys to ``"lat,lng"`` strings
            fields: Extra data to append (see the class docstring)
            limit: Maximum candidate results per coordinate

        Returns:
            Dict with a ``"results"`` key, shaped as in :meth:`batch_geocode`
        """
        params = self._base_params(fields)
        params["limit"] = str(limit)
        return self._request("POST", "/reverse", params=params, json_body=coordinates)
