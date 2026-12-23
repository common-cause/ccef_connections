"""
Credential loading for CCEF connections.

Credentials come from environment variables named ``{CREDENTIAL_NAME}_PASSWORD``,
the convention Civis uses, or from a local .env file.
"""

import json
import logging
import os
from typing import Any, Dict, Optional

from dotenv import load_dotenv

from ..exceptions import CredentialError

logger = logging.getLogger(__name__)


class CredentialManager:
    """
    Reads credentials from ``{CREDENTIAL_NAME}_PASSWORD`` environment variables.

    A singleton. Loads a .env file, if there is one, the first time it is created.
    Credentials are cached after the first read; call :meth:`clear_cache` to pick up a
    changed value.

    The service-specific ``get_*`` methods raise CredentialError when their credential is
    missing or malformed.
    """

    _instance: Optional["CredentialManager"] = None
    _credentials_cache: Dict[str, Any] = {}
    _env_loaded: bool = False

    def __new__(cls) -> "CredentialManager":
        """Return the single shared instance."""
        if cls._instance is None:
            cls._instance = super().__new__(cls)
        return cls._instance

    def __init__(self) -> None:
        """Load the .env file, once."""
        if not self._env_loaded:
            # Load .env file if it exists (local development)
            load_dotenv()
            self._env_loaded = True
            logger.debug("Environment variables loaded")

    def get_credential(
        self, name: str, required: bool = True, is_json: bool = False
    ) -> Optional[Any]:
        """
        Get a credential from the ``{name}_PASSWORD`` environment variable.

        Args:
            name: The credential name without ``_PASSWORD`` (e.g. 'AIRTABLE_API_KEY')
            required: Raise if the variable is not set, instead of returning None
            is_json: Parse the credential as JSON. Ignored if ``name`` is already
                cached: the cached value comes back as it was first read.

        Returns:
            The string or parsed JSON, or None if it is not required and not set. A
            variable that is set but empty comes back as "".

        Raises:
            CredentialError: If a required credential is not set, or JSON is invalid

        Examples:
            >>> manager = CredentialManager()
            >>> api_key = manager.get_credential('AIRTABLE_API_KEY')
            >>> gcp_creds = manager.get_credential('BIGQUERY_CREDENTIALS', is_json=True)
        """
        if name in self._credentials_cache:
            logger.debug(f"Retrieved credential from cache: {name}")
            return self._credentials_cache[name]

        env_var_name = f"{name}_PASSWORD"

        credential = os.getenv(env_var_name)

        if credential is None:
            if required:
                raise CredentialError(
                    f"Required credential not found: {env_var_name}\n"
                    f"Please set the environment variable {env_var_name} "
                    f"or add it to your .env file."
                )
            logger.debug(f"Optional credential not found: {name}")
            return None

        if is_json:
            try:
                credential = json.loads(credential)
                logger.debug(f"Parsed JSON credential: {name}")
            except json.JSONDecodeError as e:
                raise CredentialError(
                    f"Failed to parse JSON credential {env_var_name}: {str(e)}\n"
                    f"Ensure the credential is valid JSON."
                )

        self._credentials_cache[name] = credential
        logger.debug(f"Loaded and cached credential: {name}")

        return credential

    def get_airtable_key(self) -> str:
        """Get the Airtable API key (``AIRTABLE_API_KEY_PASSWORD``)."""
        return str(self.get_credential("AIRTABLE_API_KEY"))

    def get_openai_key(self) -> str:
        """Get the OpenAI API key (``OPENAI_API_KEY_PASSWORD``)."""
        return str(self.get_credential("OPENAI_API_KEY"))

    def get_google_sheets_credentials(self) -> Dict[str, Any]:
        """
        Get the Google Sheets service account JSON, parsed.

        Read from ``GOOGLE_SHEETS_CREDENTIALS_PASSWORD``.
        """
        creds = self.get_credential("GOOGLE_SHEETS_CREDENTIALS", is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(
                "GOOGLE_SHEETS_CREDENTIALS_PASSWORD must be a valid JSON object"
            )
        return creds

    def get_bigquery_credentials(
        self, credential_name: str = "BIGQUERY_CREDENTIALS"
    ) -> Dict[str, Any]:
        """
        Get BigQuery service account JSON, parsed.

        Args:
            credential_name: Credential name without the ``_PASSWORD`` suffix. Pass
                another (e.g. ``BIGQUERY_CC_CREDENTIALS``) when a project needs a
                second service account for a different GCP project.
        """
        creds = self.get_credential(credential_name, is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(f"{credential_name}_PASSWORD must be a valid JSON object")
        return creds

    def get_helpscout_credentials(self) -> Dict[str, Any]:
        """
        Get HelpScout OAuth2 client credentials.

        Returns:
            ``HELPSCOUT_CREDENTIALS_PASSWORD`` as a dict with 'app_id' and 'app_secret'
        """
        creds = self.get_credential("HELPSCOUT_CREDENTIALS", is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(
                "HELPSCOUT_CREDENTIALS_PASSWORD must be a valid JSON object"
            )
        missing = [k for k in ("app_id", "app_secret") if k not in creds]
        if missing:
            raise CredentialError(
                f"HELPSCOUT_CREDENTIALS_PASSWORD missing required keys: {', '.join(missing)}"
            )
        return creds

    def get_zendesk_credentials(self) -> Dict[str, Any]:
        """
        Get Zendesk OAuth2 client credentials.

        This is a client_credentials pair, not an API token: Zendesk deactivates all
        API tokens on 2027-04-30.

        Returns:
            ``ZENDESK_CREDENTIALS_PASSWORD`` as a dict with 'client_secret' and
            'client_id', which is the OAuth client's *Identifier* field (a slug its
            author chose), not its numeric id
        """
        creds = self.get_credential("ZENDESK_CREDENTIALS", is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(
                "ZENDESK_CREDENTIALS_PASSWORD must be a valid JSON object"
            )
        missing = [k for k in ("client_id", "client_secret") if k not in creds]
        if missing:
            raise CredentialError(
                f"ZENDESK_CREDENTIALS_PASSWORD missing required keys: {', '.join(missing)}"
            )
        return creds

    def get_action_network_key(self, credential_name: str = "ACTION_NETWORK_API_KEY") -> str:
        """
        Get an Action Network API key.

        Args:
            credential_name: Credential name without ``_PASSWORD``. Each AN group has
                its own key; the default is the original one.
        """
        return str(self.get_credential(credential_name))

    def get_zoom_credentials(self) -> Dict[str, Any]:
        """
        Get Zoom Server-to-Server OAuth credentials.

        Returns:
            ``ZOOM_CREDENTIALS_PASSWORD`` as a dict with 'account_id', 'client_id' and
            'client_secret'
        """
        creds = self.get_credential("ZOOM_CREDENTIALS", is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(
                "ZOOM_CREDENTIALS_PASSWORD must be a valid JSON object"
            )
        missing = [
            k for k in ("account_id", "client_id", "client_secret") if k not in creds
        ]
        if missing:
            raise CredentialError(
                f"ZOOM_CREDENTIALS_PASSWORD missing required keys: {', '.join(missing)}"
            )
        return creds

    def get_ptv_api_key(self) -> str:
        """Get the Protect the Vote (PTV) API key (``PTV_API_KEY_PASSWORD``)."""
        return str(self.get_credential("PTV_API_KEY"))

    def get_action_builder_credentials(self) -> Dict[str, Any]:
        """
        Get Action Builder API credentials.

        Returns:
            ``ACTION_BUILDER_CREDENTIALS_PASSWORD`` as a dict with 'api_token' and
            'subdomain'
        """
        creds = self.get_credential("ACTION_BUILDER_CREDENTIALS", is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(
                "ACTION_BUILDER_CREDENTIALS_PASSWORD must be a valid JSON object"
            )
        missing = [k for k in ("api_token", "subdomain") if k not in creds]
        if missing:
            raise CredentialError(
                f"ACTION_BUILDER_CREDENTIALS_PASSWORD missing required keys: {', '.join(missing)}"
            )
        return creds

    def get_asana_api_key(self) -> str:
        """Get the Asana Personal Access Token (``ASANA_API_KEY_PASSWORD``)."""
        return str(self.get_credential("ASANA_API_KEY"))

    def get_geocodio_key(self) -> str:
        """Get the Geocodio API key (``GEOCODIO_API_KEY_PASSWORD``)."""
        return str(self.get_credential("GEOCODIO_API_KEY"))

    def get_google_maps_key(self) -> str:
        """
        Get the Google Maps Platform API key (Address Validation).

        ``GOOGLE_MAPS_API_KEY_PASSWORD`` must be the bare ``AIza...`` string. A
        JSON-wrapped key raises CredentialError, because Google would answer it with
        "The provided API key is invalid", which hides the storage mistake.
        """
        key = str(self.get_credential("GOOGLE_MAPS_API_KEY")).strip()
        if key.startswith("{"):
            raise CredentialError(
                "GOOGLE_MAPS_API_KEY_PASSWORD looks like JSON; store the bare "
                "AIza... key string instead"
            )
        return key

    def get_signupgenius_key(self) -> str:
        """
        Get the SignUpGenius API key (``SIGNUPGENIUS_API_KEY_PASSWORD``).

        Pro accounts create one under Settings → Pro Tools → API Management.
        """
        return str(self.get_credential("SIGNUPGENIUS_API_KEY"))

    def get_actblue_credentials(self, entity: str) -> Dict[str, str]:
        """
        Get ActBlue CSV API credentials for one entity.

        Each entity has its own: ``ACTBLUE_C4_API_KEY_PASSWORD`` (Common Cause) and
        ``ACTBLUE_C3_API_KEY_PASSWORD`` (Common Cause Education Fund), both
        ``{"uuid": "...", "secret": "..."}``. Create them in ActBlue under
        Dashboard → Admin → API Credentials.

        Args:
            entity: ``"c4"`` or ``"c3"``

        Returns:
            Dict with ``uuid`` and ``secret``
        """
        entity = str(entity).lower()
        if entity not in ("c3", "c4"):
            raise CredentialError(f"ActBlue entity must be 'c3' or 'c4', got {entity!r}")
        name = f"ACTBLUE_{entity.upper()}_API_KEY"
        creds = self.get_credential(name, is_json=True)
        if not isinstance(creds, dict) or not creds.get("uuid") or not creds.get("secret"):
            raise CredentialError(
                f'{name}_PASSWORD must be a JSON object {{"uuid": ..., "secret": ...}}'
            )
        return {"uuid": str(creds["uuid"]), "secret": str(creds["secret"])}

    def get_callhub_credentials(self) -> Dict[str, Optional[str]]:
        """
        Get the CallHub manager API key and, optionally, the account's API domain.

        ``CALLHUB_API_KEY_PASSWORD`` is either the bare key or JSON that also carries the
        account's region-specific API domain. Both are under Settings → Account → API Key::

            {"api_key": "abc123...", "api_domain": "https://api-na1.callhub.io"}

        Returns:
            Dict with ``api_key`` and ``api_domain`` (None when not given)
        """
        text = str(self.get_credential("CALLHUB_API_KEY")).strip()
        if not text.startswith("{"):
            return {"api_key": text, "api_domain": None}
        try:
            obj = json.loads(text)
        except json.JSONDecodeError as e:
            raise CredentialError(
                f"Failed to parse CALLHUB_API_KEY_PASSWORD as JSON: {e}\n"
                'Expected {"api_key":"...","api_domain":"https://api-na1.callhub.io"} '
                "or a bare key."
            ) from e
        if not isinstance(obj, dict) or not obj.get("api_key"):
            raise CredentialError(
                'CALLHUB_API_KEY_PASSWORD is JSON but has no "api_key" field'
            )
        domain = obj.get("api_domain")
        return {
            "api_key": str(obj["api_key"]).strip(),
            "api_domain": str(domain).strip() if domain else None,
        }

    def get_user_profile_credentials(self) -> Dict[str, str]:
        """
        Get the Power Automate user-profile flow endpoint and automation key.

        The URL comes from ``USER_PROFILE_API_URI``, without the ``_PASSWORD`` suffix, and
        the key from ``USER_PROFILE_API_CREDENTIALS_PASSWORD``. Treat the URL as a secret
        too: it embeds the Power Platform environment ID, workflow GUID and SAS signature.

        Surrounding quotes are stripped from the URL. A stray trailing quote would become
        part of the SAS signature, and every call would fail with a 401 that looks like a
        bad key.

        Returns:
            Dict with ``uri`` and ``key``
        """
        uri = os.getenv("USER_PROFILE_API_URI")
        if not uri or not uri.strip():
            raise CredentialError(
                "Required credential not found: USER_PROFILE_API_URI\n"
                "Please set the environment variable USER_PROFILE_API_URI "
                "or add it to your .env file."
            )
        return {
            "uri": uri.strip().strip('"').strip("'"),
            "key": str(self.get_credential("USER_PROFILE_API_CREDENTIALS")).strip(),
        }

    def get_resend_api_key(self) -> str:
        """Get the Resend transactional-email API key (``RESEND_API_KEY_PASSWORD``)."""
        return str(self.get_credential("RESEND_API_KEY"))

    def get_graph_mail_credentials(self) -> Dict[str, str]:
        """
        Get the Microsoft Graph mail app ("Claude Mail Automation") credentials.

        Returns:
            ``SEND_EMAIL_CREDENTIALS_PASSWORD`` as a dict with ``tenant_id``,
            ``client_id``, ``client_secret`` and, when present, ``default_sender``
        """
        creds = self.get_credential("SEND_EMAIL_CREDENTIALS", is_json=True)
        required = ("tenant_id", "client_id", "client_secret")
        if not isinstance(creds, dict) or not all(creds.get(k) for k in required):
            raise CredentialError(
                "SEND_EMAIL_CREDENTIALS_PASSWORD must be a JSON object with "
                "tenant_id, client_id and client_secret (default_sender optional)"
            )
        out = {k: str(creds[k]).strip() for k in required}
        if creds.get("default_sender"):
            out["default_sender"] = str(creds["default_sender"]).strip()
        return out

    def get_github_pat(self, credential_name: str = "GITHUB_PAT") -> str:
        """
        Get a GitHub Personal Access Token.

        Args:
            credential_name: Credential name without ``_PASSWORD``. Give each
                GitHub-writing script in a shared environment its own (e.g.
                "DYNAMIC_ACTION_MAP_GITHUB_PAT") so each token has minimal scope.
        """
        return str(self.get_credential(credential_name))

    def get_hex_api_key(self, credential_name: str = "HEX_API_KEY") -> str:
        """Get a Hex personal access token from ``{credential_name}_PASSWORD``."""
        return str(self.get_credential(credential_name))

    def get_chariot_key(self, credential_name: str = "CHARIOT_API_KEY") -> str:
        """
        Get the Chariot REST API key from ``{credential_name}_PASSWORD``.

        ⚠ The credential is single-field JSON, ``{"key": "sk_live_..."}``. A bare string
        also works, as do the field names ``api_key``, ``token`` and ``secret``.
        """
        raw = self.get_credential(credential_name)
        if isinstance(raw, str):
            text = raw.strip()
            if text.startswith("{"):
                import json as _json

                try:
                    raw = _json.loads(text)
                except ValueError:
                    return text
            else:
                return text
        if isinstance(raw, dict):
            for field in ("key", "api_key", "token", "secret"):
                if raw.get(field):
                    return str(raw[field])
            raise CredentialError(
                f"{credential_name}_PASSWORD is JSON but carries no key field; "
                f"expected one of key/api_key/token/secret, got {sorted(raw)}"
            )
        return str(raw)

    def get_paypal_credentials(self, credential_name: str = "PAYPAL_API_KEY") -> Dict[str, str]:
        """
        Get a PayPal REST app's client id and secret from ``{credential_name}_PASSWORD``.

        The credential is JSON: ``{"client_id": "...", "secret": "..."}``. The spellings
        ``client ID`` / ``clientId`` / ``client id`` and ``client_secret`` /
        ``clientSecret`` work too.

        Returns:
            ``{"client_id": ..., "secret": ...}``

        Raises:
            CredentialError: If the credential is missing, not JSON or incomplete, or if
                both fields hold the same value. PayPal answers that last one with a bare
                ``invalid_client``, which looks like the wrong environment.
        """
        raw = self.get_credential(credential_name)
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except ValueError:
                raise CredentialError(
                    f"{credential_name}_PASSWORD is not JSON; expected "
                    '{"client_id": ..., "secret": ...}'
                )
        if not isinstance(raw, dict):
            raise CredentialError(f"{credential_name}_PASSWORD must be a JSON object")

        def pick(*names: str) -> Optional[str]:
            for n in names:
                if raw.get(n):
                    return str(raw[n]).strip()
            return None

        cid = pick("client_id", "client ID", "clientId", "client id")
        sec = pick("secret", "client_secret", "clientSecret")
        if not cid or not sec:
            raise CredentialError(
                f"{credential_name}_PASSWORD is missing a client id or secret; "
                f"keys present: {sorted(raw)}"
            )
        if cid == sec:
            raise CredentialError(
                f"{credential_name}_PASSWORD has the same value in both fields -- one "
                f"value was seeded twice. Reseed from the app's Client ID and Secret."
            )
        return {"client_id": cid, "secret": sec}

    def get_shopify_credentials(self, credential_name: str = "SHOPIFY_API_KEY") -> Dict[str, str]:
        """
        Get a Shopify Dev Dashboard app's store, client id and secret.

        ``{credential_name}_PASSWORD`` is JSON:
        ``{"shop": "...", "client_id": "...", "client_secret": "..."}``. Key names ignore
        case and may use spaces for underscores; common variants such as ``store``,
        ``api_key`` and ``api_secret`` work too.

        Returns:
            ``{"shop": ..., "client_id": ..., "client_secret": ...}``. ``shop`` is the
            store's myshopify.com name: ``https://x.myshopify.com/`` is trimmed to ``x``.

        Raises:
            CredentialError: If the credential is missing, not JSON or incomplete, or if
                the client id and secret are the same value
        """
        raw = self.get_credential(credential_name)
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except ValueError:
                raise CredentialError(
                    f"{credential_name}_PASSWORD is not JSON; expected "
                    '{"shop": ..., "client_id": ..., "client_secret": ...}'
                )
        if not isinstance(raw, dict):
            raise CredentialError(f"{credential_name}_PASSWORD must be a JSON object")
        norm = {str(k).strip().lower().replace(" ", "_"): v for k, v in raw.items()}

        def pick(*names: str) -> Optional[str]:
            for n in names:
                if norm.get(n):
                    return str(norm[n]).strip()
            return None

        shop = pick("shop", "store", "shop_name", "store_name", "domain")
        cid = pick("client_id", "clientid", "api_key")
        sec = pick("client_secret", "clientsecret", "secret", "api_secret")
        if not shop or not cid or not sec:
            raise CredentialError(
                f"{credential_name}_PASSWORD needs shop, client_id and client_secret; "
                f"keys present: {sorted(raw)}"
            )
        if cid == sec:
            raise CredentialError(
                f"{credential_name}_PASSWORD has the same value in both fields -- one "
                f"value was seeded twice. Reseed from the app's Client ID and secret."
            )
        shop = shop.lower().removeprefix("https://").removeprefix("http://")
        shop = shop.split("/")[0].removesuffix(".myshopify.com")
        return {"shop": shop, "client_id": cid, "client_secret": sec}

    def get_render_api_key(self, credential_name: str = "RENDER_API_KEY") -> str:
        """
        Get a Render API key (prefixed ``rnd_``) from ``{credential_name}_PASSWORD``.

        ⚠ Render keys are workspace-wide and unscoped: one key can read and modify every
        service, and there is no read-only or per-service kind. Keep it out of anything
        that also runs untrusted input.
        """
        return str(self.get_credential(credential_name))

    def get_civis_api_key(self, credential_name: str = "CIVIS_API_KEY") -> str:
        """
        Get a Civis Platform API key from ``{credential_name}_PASSWORD``.

        ⚠ Civis keys last at most 30 days, with no service-account alternative, and an
        expired key gets the same 401 as a wrong one. ``CivisConnector.api_key_status()``
        reads the live expiry.

        This is the key for calling Civis. It is not a secret that Civis injects into a
        container, although it follows the same naming.
        """
        return str(self.get_credential(credential_name))

    def get_roi_crm_credentials(self) -> Dict[str, Any]:
        """
        Get ROI CRM OAuth2 Client Credentials.

        Returns:
            ``ROI_CRM_CREDENTIALS_PASSWORD`` as a dict with 'client_id',
            'client_secret', 'audience' and 'roi_client_code'
        """
        creds = self.get_credential("ROI_CRM_CREDENTIALS", is_json=True)
        if not isinstance(creds, dict):
            raise CredentialError(
                "ROI_CRM_CREDENTIALS_PASSWORD must be a valid JSON object"
            )
        missing = [
            k
            for k in ("client_id", "client_secret", "audience", "roi_client_code")
            if k not in creds
        ]
        if missing:
            raise CredentialError(
                f"ROI_CRM_CREDENTIALS_PASSWORD missing required keys: {', '.join(missing)}"
            )
        return creds

    # ── Stripe ────────────────────────────────────────────────────────
    #
    # A Stripe API key is scoped to ONE Stripe account, and CCEF has several. Two
    # layouts are accepted:
    #
    #   One variable per account. Preferred, because each account can then be granted
    #   and rotated on its own. The account name comes from the variable name:
    #   STRIPE_C3_CREDENTIALS_PASSWORD -> "c3", STRIPE_STORE_TX_... -> "store_tx".
    #       STRIPE_C3_CREDENTIALS_PASSWORD={"api_name":"stripeclaudec3","key":"rk_live_..."}
    #
    #   One variable for all of them, or a bare key, which becomes account "default":
    #       STRIPE_CREDENTIALS_PASSWORD={"c3":"rk_live_...","c4":"rk_live_..."}
    #       STRIPE_CREDENTIALS_PASSWORD=rk_live_...

    _STRIPE_PREFIX = "STRIPE_"
    _STRIPE_SUFFIX = "_CREDENTIALS_PASSWORD"

    def get_stripe_accounts(self) -> Dict[str, Dict[str, str]]:
        """
        Get every configured Stripe account, with its key and optional api_name.

        Set one variable per account, ``STRIPE_{ACCOUNT}_CREDENTIALS_PASSWORD``, holding
        ``{"api_name": "...", "key": "rk_live_..."}`` or a bare key. Or set
        ``STRIPE_CREDENTIALS_PASSWORD`` to JSON of account name -> key, or to one bare
        key (account "default"). A per-account variable wins over the combined one, and
        an empty one is skipped.

        Reads the environment on every call, not the credential cache.

        Returns:
            Dict of account name -> {"key": ..., "api_name": ...}, where ``api_name``
            is "" when the credential did not carry one

        Raises:
            CredentialError: If no Stripe credential is set, one is malformed, or a key
                does not look like a full Stripe secret or restricted key

        Examples:
            >>> manager = CredentialManager()
            >>> sorted(manager.get_stripe_accounts())
            ['c3', 'c4']
        """
        found: Dict[str, Dict[str, str]] = {}

        def record(account: str, key: str, api_name: str, source: str) -> None:
            self._validate_stripe_key(account, key, source)
            found[account] = {"key": key, "api_name": api_name}

        for env_name, raw in sorted(os.environ.items()):
            if not (env_name.startswith(self._STRIPE_PREFIX)
                    and env_name.endswith(self._STRIPE_SUFFIX)):
                continue
            middle = env_name[len(self._STRIPE_PREFIX):-len(self._STRIPE_SUFFIX)]
            if not middle:
                continue  # this is the combined STRIPE_CREDENTIALS_PASSWORD form
            account = middle.lower()
            text = (raw or "").strip()
            if not text:
                # An empty placeholder is not an error; --reseed-credentials fills it.
                logger.debug("Stripe account %r declared but empty; skipped", account)
                continue
            if text.startswith("{"):
                try:
                    obj = json.loads(text)
                except json.JSONDecodeError as e:
                    raise CredentialError(
                        f"Failed to parse {env_name} as JSON: {e}\n"
                        f'Expected {{"api_name":"...","key":"rk_live_..."}} '
                        f"or a bare key."
                    ) from e
                if not isinstance(obj, dict) or "key" not in obj:
                    raise CredentialError(
                        f'{env_name} must be a JSON object with a "key" field, '
                        f'e.g. {{"api_name":"...","key":"rk_live_..."}}'
                    )
                record(account, str(obj["key"]).strip(),
                       str(obj.get("api_name") or "").strip(), env_name)
            else:
                record(account, text, "", env_name)

        # The combined variable. Per-account entries win, so a project can
        # override one account without rewriting the whole map.
        combined = os.environ.get(f"{self._STRIPE_PREFIX.rstrip('_')}"
                                  f"{self._STRIPE_SUFFIX}")
        if combined and combined.strip():
            text = combined.strip()
            if text.startswith("{"):
                try:
                    parsed = json.loads(text)
                except json.JSONDecodeError as e:
                    raise CredentialError(
                        f"Failed to parse STRIPE_CREDENTIALS_PASSWORD as JSON: {e}\n"
                        f'Expected {{"c3":"rk_live_...","c4":"rk_live_..."}} '
                        f"or a single bare key."
                    ) from e
                if not isinstance(parsed, dict) or not parsed:
                    raise CredentialError(
                        "STRIPE_CREDENTIALS_PASSWORD must be a non-empty JSON "
                        "object of account name -> API key"
                    )
                for k, v in parsed.items():
                    if str(k) not in found:
                        record(str(k), str(v).strip(), "",
                               "STRIPE_CREDENTIALS_PASSWORD")
            elif "default" not in found:
                record("default", text, "", "STRIPE_CREDENTIALS_PASSWORD")

        if not found:
            raise CredentialError(
                "No Stripe credential found. Set either a per-account variable, "
                'e.g. STRIPE_C3_CREDENTIALS_PASSWORD={"api_name":"...",'
                '"key":"rk_live_..."}, or the combined '
                "STRIPE_CREDENTIALS_PASSWORD."
            )
        return found

    @staticmethod
    def _validate_stripe_key(account: str, key: str, source: str) -> None:
        """
        Check a Stripe key's shape before anything tries to use it.

        The length check catches a key cut short when it was pasted, which Stripe
        rejects with the same 401 as a revoked one. A full key is about 107 characters;
        anything under 80 is refused.
        """
        if not key:
            raise CredentialError(f"{source}: account {account!r} has an empty key")
        if not key.startswith(("sk_live_", "sk_test_", "rk_live_", "rk_test_")):
            raise CredentialError(
                f"{source}: account {account!r} does not look like a Stripe secret "
                f"or restricted key (expected an sk_live_/sk_test_/rk_live_/"
                f"rk_test_ prefix)"
            )
        if len(key) < 80:
            raise CredentialError(
                f"{source}: account {account!r} is only {len(key)} characters, "
                f"which is short for a Stripe key — it was most likely truncated "
                f"when copied. Re-copy it in full from the Stripe dashboard."
            )

    def get_stripe_credentials(self) -> Dict[str, str]:
        """
        Get Stripe API keys as a dict of account name -> key.

        The same as :meth:`get_stripe_accounts`, without the ``api_name``.
        """
        return {name: rec["key"]
                for name, rec in self.get_stripe_accounts().items()}

    def get_snowflake_credentials(self) -> Dict[str, str]:
        """
        Get Snowflake connection settings and password.

        The settings are separate variables, not one JSON blob, so the password can be
        rotated without touching the rest::

            SNOWFLAKE_ACCOUNT=gptulaf-cmnc_reader
            SNOWFLAKE_USER=...
            SNOWFLAKE_ROLE=PUBLIC
            SNOWFLAKE_WAREHOUSE=READER_WH
            SNOWFLAKE_DATABASE=CMNC_DATA
            SNOWFLAKE_SCHEMA=ROI
            SNOWFLAKE_CREDENTIALS_PASSWORD=...

        Only the password is required here. The connector applies defaults and reports
        any other setting it needs.

        Returns:
            Dict with 'password' plus whichever of 'account', 'user', 'role',
            'warehouse', 'database' and 'schema' are set
        """
        settings: Dict[str, str] = {
            "password": str(self.get_credential("SNOWFLAKE_CREDENTIALS")),
        }
        for key in ("account", "user", "role", "warehouse", "database", "schema"):
            value = os.getenv(f"SNOWFLAKE_{key.upper()}")
            if value:
                settings[key] = value
        return settings

    def get_tatango_credentials(self) -> Dict[str, str]:
        """
        Get Tatango (MomoGood) Messaging API v2 credentials.

        Tatango uses HTTP Basic auth with the **login email** as the username and the API
        key as the password, read from ``TATANGO_LOGIN_EMAIL_PASSWORD`` and
        ``TATANGO_API_KEY_PASSWORD``.

        Returns:
            Dict with 'email' and 'api_key'
        """
        return {
            "email": str(self.get_credential("TATANGO_LOGIN_EMAIL")),
            "api_key": str(self.get_credential("TATANGO_API_KEY")),
        }

    def clear_cache(self) -> None:
        """Clear the credentials cache, for tests or after rotating a credential."""
        self._credentials_cache.clear()
        logger.debug("Credentials cache cleared")

    def has_credential(self, name: str) -> bool:
        """
        ⚠ Always returns True, even when the credential is not set.

        To test for one, use ``get_credential(name, required=False) is not None``.
        """
        try:
            self.get_credential(name, required=False)
            return True
        except CredentialError:
            return False


_credential_manager = CredentialManager()


def get_credential(name: str, required: bool = True, is_json: bool = False) -> Optional[Any]:
    """
    Get a credential from the shared manager.

    See :meth:`CredentialManager.get_credential`.

    Examples:
        >>> from ccef_connections.core.credentials import get_credential
        >>> api_key = get_credential('AIRTABLE_API_KEY')
    """
    return _credential_manager.get_credential(name, required, is_json)
