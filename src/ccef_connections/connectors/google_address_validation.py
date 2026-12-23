"""
Google Address Validation connector: checks and standardizes one postal address per call.

Google returns the corrected address, a confirmation level per component, a verdict
(``possibleNextAction``: ACCEPT / CONFIRM / CONFIRM_ADD_SUBPREMISES / FIX), and, for US and
Puerto Rico addresses, USPS data including ZIP+4 and DPV.

**Every request is billed**, including a repeat of the same address, and there is no batch
endpoint. Send only the addresses you cannot resolve another way, and keep your own spend
cap (roi-account-contact-information has the pattern).

The key is read from ``GOOGLE_MAPS_API_KEY_PASSWORD``, a BARE ``AIza...`` string. It is sent
in the ``X-Goog-Api-Key`` header, not the ``?key=`` parameter, so it never appears in a
logged URL or an exception message.
"""

import logging
from typing import Any, Dict, List, Optional, Union

import requests

from ..core.base import BaseConnection
from ..core.retry import retry_google_address_validation_operation
from ..exceptions import ConnectionError, CredentialError, RateLimitError

logger = logging.getLogger(__name__)

ADDRESS_VALIDATION_URL = "https://addressvalidation.googleapis.com/v1:validateAddress"


class GoogleAddressValidationConnector(BaseConnection):
    """
    Google Maps Platform Address Validation. Methods connect on first use.

    ``requests_made`` counts the requests this instance sent that got any response,
    retries included. A request that failed without a response is not counted.

    Examples:
        >>> av = GoogleAddressValidationConnector()
        >>> resp = av.validate_address(["1600 Amphitheatre Pkwy"],
        ...                            locality="Mountain View",
        ...                            administrative_area="CA")
        >>> summary = GoogleAddressValidationConnector.summarize(resp)
        >>> summary["next_action"]      # e.g. "ACCEPT", "CONFIRM" or "FIX"
    """

    def __init__(self) -> None:
        super().__init__()
        self._api_key: Optional[str] = None
        self.requests_made = 0

    def connect(self) -> None:
        """Load the API key. Makes no API call; the key is checked on first use."""
        try:
            self._api_key = self._credential_manager.get_google_maps_key()
            self._is_connected = True
            logger.info("Successfully connected to Google Address Validation")
        except CredentialError:
            logger.error("Failed to connect to Google Address Validation: credentials missing")
            raise
        except Exception as e:
            raise ConnectionError(
                f"Failed to connect to Google Address Validation: {e}") from e

    def disconnect(self) -> None:
        self._api_key = None
        self._is_connected = False

    def health_check(self) -> bool:
        return bool(self._is_connected and self._api_key)

    def _ensure_connected(self) -> None:
        if not self._is_connected:
            self.connect()
        if not self._api_key:
            # Without a key Google's 403 would wrongly blame the credential.
            raise ConnectionError("Google Maps API key unavailable after connect()")

    def _post(self, body: Dict[str, Any]) -> Dict[str, Any]:
        self._ensure_connected()
        try:
            resp = requests.post(
                ADDRESS_VALIDATION_URL,
                json=body,
                headers={"X-Goog-Api-Key": self._api_key or ""},
                timeout=30,
            )
        except requests.RequestException as e:
            raise ConnectionError(f"Google Address Validation request failed: {e}") from e
        self.requests_made += 1

        if resp.status_code == 429:
            raise RateLimitError(
                "Google Address Validation quota or rate limit exceeded (429). "
                "A per-day quota resets at midnight Pacific.",
                retry_after=int(resp.headers.get("Retry-After", 30)),
            )
        if resp.status_code >= 400:
            # The body gives the reason (API_KEY_INVALID, BILLING_DISABLED, the API
            # not enabled, ...). It never contains the key, which is in a header.
            raise ConnectionError(
                f"Google Address Validation error {resp.status_code}: {resp.text[:500]}")
        return resp.json()

    @retry_google_address_validation_operation
    def validate_address(
        self,
        address_lines: Union[str, List[str]],
        *,
        region_code: str = "US",
        locality: Optional[str] = None,
        administrative_area: Optional[str] = None,
        postal_code: Optional[str] = None,
        enable_usps_cass: bool = False,
        previous_response_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """
        Validate one address. Billed on every call.

        Args:
            address_lines: Street line(s); a single string is one line. It can also
                be the whole address on one line, leaving the other args None.
            region_code: CLDR region, e.g. ``"US"``, ``"CA"``, ``"PR"``
            locality / administrative_area / postal_code: City, state, ZIP
            enable_usps_cass: Ask for CASS-certified processing (US/PR only)
            previous_response_id: The ``responseId`` of an earlier call on the
                SAME address, for Google's re-validation flow

        Returns:
            Google's response dict (``result``, ``responseId``); see :meth:`summarize`

        Raises:
            ValueError: If ``address_lines`` is empty
            RateLimitError: On 429, after 3 attempts
            ConnectionError: On any other error, including a bad key or a disabled
                API or billing account
        """
        lines = [address_lines] if isinstance(address_lines, str) else list(address_lines)
        lines = [line for line in (s.strip() for s in lines if s) if line]
        if not lines:
            raise ValueError("address_lines is empty")
        address: Dict[str, Any] = {"regionCode": region_code, "addressLines": lines}
        if locality:
            address["locality"] = locality
        if administrative_area:
            address["administrativeArea"] = administrative_area
        if postal_code:
            address["postalCode"] = postal_code
        body: Dict[str, Any] = {"address": address}
        if enable_usps_cass:
            body["enableUspsCass"] = True
        if previous_response_id:
            body["previousResponseId"] = previous_response_id
        return self._post(body)

    @staticmethod
    def summarize(response: Dict[str, Any]) -> Dict[str, Any]:
        """
        Flatten a response into the fields an address-cleaning rule decides on.

        Every key is always present, so a caller can write a row without checking
        each one. A field Google omits is None, except that the flags are False and
        the component lists are empty.
        """
        result = response.get("result") or {}
        verdict = result.get("verdict") or {}
        addr = result.get("address") or {}
        postal = addr.get("postalAddress") or {}
        usps = result.get("uspsData") or {}
        std = usps.get("standardizedAddress") or {}
        comps = addr.get("addressComponents") or []
        return {
            "response_id": response.get("responseId"),
            "next_action": verdict.get("possibleNextAction"),
            "validation_granularity": verdict.get("validationGranularity"),
            "address_complete": bool(verdict.get("addressComplete")),
            "has_unconfirmed_components": bool(verdict.get("hasUnconfirmedComponents")),
            "has_inferred_components": bool(verdict.get("hasInferredComponents")),
            "has_replaced_components": bool(verdict.get("hasReplacedComponents")),
            "formatted_address": addr.get("formattedAddress"),
            "address_lines": postal.get("addressLines"),
            "locality": postal.get("locality"),
            "administrative_area": postal.get("administrativeArea"),
            "postal_code": postal.get("postalCode"),
            "region_code": postal.get("regionCode"),
            "usps_first_line": std.get("firstAddressLine"),
            "usps_city": std.get("city"),
            "usps_state": std.get("state"),
            "zip5": std.get("zipCode"),
            "zip4": std.get("zipCodeExtension"),
            "dpv_confirmation": usps.get("dpvConfirmation"),
            "unconfirmed_components": [
                c.get("componentType") for c in comps
                if c.get("confirmationLevel") not in (None, "CONFIRMED")
            ],
            "replaced_components": [c.get("componentType") for c in comps if c.get("replaced")],
            "missing_components": addr.get("missingComponentTypes") or [],
        }
