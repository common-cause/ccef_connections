"""
Retry decorators with backoff, one per service.

Each takes the function to wrap and nothing else, and re-raises the last
exception when its attempts run out. :func:`retry_with_backoff` is the general
one and takes arguments.

Examples:
    >>> @retry_zoom_operation
    ... def list_meetings(user_id):
    ...     return client.get(f"/users/{user_id}/meetings")
"""

import logging
import random
from typing import Any, Callable, Dict, Optional, Type, Tuple

from tenacity import (
    retry,
    stop_after_attempt,
    wait_exponential,
    retry_if_exception,
    retry_if_exception_type,
    before_sleep_log,
)

# This ConnectionError is ours and shadows the builtin in this module. It is
# unrelated to the builtin and to requests.exceptions.ConnectionError, so a
# retry predicate naming it matches only what our own connectors raise.
from ..exceptions import RateLimitError, ConnectionError

logger = logging.getLogger(__name__)


# ── What is safe to retry ────────────────────────────────────────────────────
#
# The per-service decorators retry rate limiting (HTTP 429) and nothing else,
# apart from the two exemptions below:
#
#   * A 429 was rejected, so nothing was applied. Safe to replay.
#   * Any other 4xx will fail again. Retrying only delays the error message
#     that says what to fix.
#   * A 5xx may or may not have been applied, and some methods are not
#     idempotent (AirtableConnector.batch_upsert,
#     ActionNetworkConnector.send_message). Let the caller decide.
#       - Exemption: transient 5xx from gspread; see _GSPREAD_TRANSIENT_STATUSES.
#         Don't extend it to api_core: BigQuery's query, execute_dml and
#         insert_rows share the decorator and can carry a MERGE or INSERT.
#       - Exemption: 502/503/504 on Action Network GET, PUT and DELETE, retried
#         per request in ActionNetworkConnector._request.
#   * An exception from our own code (KeyError, TypeError) is a bug. Retrying it
#     turns an instant traceback into a wait that looks like a network problem.
#
# So never put bare ``Exception`` in a retry predicate. The right error still
# surfaces in the end, so the only symptom would be unexplained slowness.


_GOOGLE_VENDOR_TYPES: Optional[Dict[str, Any]] = None


def _google_vendor_types() -> Dict[str, Any]:
    """
    Resolve the Google vendor exception types on first use, and cache them.

    They can't be imported at module scope because gspread and google-cloud-bigquery
    come from optional extras. A missing extra contributes nothing.

    Returns:
        Dict with ``api_core`` (tuple of exception types) and ``gspread``
        (the ``APIError`` class, or None if gspread is not installed).
    """
    global _GOOGLE_VENDOR_TYPES
    if _GOOGLE_VENDOR_TYPES is None:
        resolved: Dict[str, Any] = {"api_core": (), "gspread": None}
        try:
            from google.api_core.exceptions import TooManyRequests

            resolved["api_core"] = (TooManyRequests,)
        except ImportError:
            pass
        try:
            from gspread.exceptions import APIError

            resolved["gspread"] = APIError
        except ImportError:
            pass
        _GOOGLE_VENDOR_TYPES = resolved
    return _GOOGLE_VENDOR_TYPES


# Transient Sheets/Drive server errors, retried for gspread only: a Sheets 503
# is routine and means "try again", and gspread has no retry of its own.
#
# This is safe because every gspread method under this decorator either reads or
# converges on replay. The creates look up first, and the decorator wraps the
# whole method, so a replay finds what a lost response already created;
# write_worksheet rewrites the full contents. Don't decorate a gspread method
# that appends.
#
# 501 (Not Implemented) is left out because it is a permanent answer.
_GSPREAD_TRANSIENT_STATUSES = frozenset({500, 502, 503, 504})


def _is_google_retryable(exc: BaseException) -> bool:
    """
    True for a Google API failure that is safe to replay.

    gspread errors reach the decorator untranslated, so matching ``RateLimitError``
    alone would miss them. This matches:
      * our own ``RateLimitError``
      * api_core ``TooManyRequests`` (429), and nothing else from api_core, because
        BigQuery DML sits under the same decorator
      * gspread ``APIError`` with status 429 or one in
        ``_GSPREAD_TRANSIENT_STATUSES``. gspread has no typed subclasses, so the
        status is read from ``APIError.response.status_code``.

    It does not match QueryError or WriteError, which BigQueryConnector wraps around
    the errors of its query, DML, insert and load methods.
    """
    if isinstance(exc, RateLimitError):
        return True

    vendor = _google_vendor_types()

    api_core_types = vendor["api_core"]
    if api_core_types and isinstance(exc, api_core_types):
        return True

    gspread_api_error = vendor["gspread"]
    if gspread_api_error is not None and isinstance(exc, gspread_api_error):
        response = getattr(exc, "response", None)
        status = getattr(response, "status_code", None)
        return status == 429 or status in _GSPREAD_TRANSIENT_STATUSES

    return False


def retry_with_backoff(
    max_attempts: int = 3,
    min_wait: float = 1.0,
    max_wait: float = 60.0,
    multiplier: float = 2.0,
    exceptions: Tuple[Type[Exception], ...] = (ConnectionError, RateLimitError),
) -> Callable:
    """
    Build a decorator that retries with exponential backoff.

    The default ``exceptions`` include ConnectionError, which our connectors raise
    for most 4xx/5xx answers as well as network failures. Use the default only on
    calls that are safe to replay.

    Args:
        max_attempts: Total attempts, including the first
        min_wait: Shortest wait in seconds
        max_wait: Longest wait in seconds
        multiplier: Seconds to wait after the first failure; doubles each time
        exceptions: Exception types to retry on

    Examples:
        >>> @retry_with_backoff(max_attempts=5, min_wait=0.5)
        ... def fetch_data():
        ...     ...
    """
    return retry(
        stop=stop_after_attempt(max_attempts),
        wait=wait_exponential(multiplier=multiplier, min=min_wait, max=max_wait),
        retry=retry_if_exception_type(exceptions),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )


def retry_airtable_operation(func: Callable) -> Callable:
    """
    Decorator for Airtable operations (limit: 5 requests per second per base).

    Only retries on *our* RateLimitError, which AirtableConnector never raises, so
    the working retry is pyairtable's own, a layer below (429 only, on by default).
    Neither layer retries 5xx: ``batch_upsert`` is not idempotent, so replaying it
    risks duplicate records.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1.5, min=0.2, max=10.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_openai_operation(func: Callable) -> Callable:
    """
    Decorator for OpenAI API operations.

    Only retries on *our* RateLimitError, which nothing in the OpenAI path raises;
    ``openai.RateLimitError`` is an unrelated class. The working retry is the
    ``openai`` SDK's own, a layer below (429, 5xx and connection errors,
    ``max_retries=2`` by default). Don't add the SDK's class here: it would multiply
    the two layers and replay exhausted quota, which OpenAI also reports as 429. The
    connector tells the SDK not to retry that case; see ``_stop_quota_retry`` there.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_google_operation(func: Callable) -> Callable:
    """
    Decorator for Google API operations (Sheets, BigQuery).

    Retries 429 from every source :func:`_is_google_retryable` knows, plus transient
    5xx from gspread only (see ``_GSPREAD_TRANSIENT_STATUSES``). For the Sheets
    connectors this is the only retry.

    Two kinds of error are never retried here: ``googleapiclient`` errors
    (DriveConnector), and the QueryError/WriteError that BigQueryConnector raises.
    google-cloud-bigquery already retries transient errors itself, and its DML must
    not be replayed on a 5xx.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception(_is_google_retryable),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_helpscout_operation(func: Callable) -> Callable:
    """Decorator for HelpScout API operations. Retries RateLimitError only."""
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_zoom_operation(func: Callable) -> Callable:
    """Decorator for Zoom API operations. Retries RateLimitError only."""
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


_action_network_backoff = wait_exponential(multiplier=2.0, min=1.0, max=60.0)


def _wait_for_action_network_rate_limit(retry_state) -> float:
    """
    Exponential backoff, or Action Network's ``Retry-After`` + 2s if longer.

    Backoff stays the floor because AN's per-second limit often sends no
    ``Retry-After``, and the connector then reports 1s. The header matters for
    creating or retargeting a message, which AN allows once every 30 seconds:
    backoff alone (2+4+8+16s) gives up right at that boundary. Capped at 60s so
    an odd header cannot park a job.
    """
    wait = _action_network_backoff(retry_state)
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        wait = max(wait, float(exc.retry_after) + 2.0)
    return min(wait, 60.0)


def retry_action_network_operation(func: Callable) -> Callable:
    """
    Decorator for Action Network API operations (limit: 4 requests per second).

    Retries RateLimitError only, waiting longer when AN's Retry-After asks for it.
    Many decorated methods write to a people database or send email, so replaying a
    request that may have been applied is not safe. Gateway errors (502/503/504) are
    retried one layer down, in ``ActionNetworkConnector._request``, for GET, PUT and
    DELETE only; retrying per request keeps a multi-step method from replaying a
    POST that already succeeded.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_action_network_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_ptv_operation(func: Callable) -> Callable:
    """
    Decorator for Protect the Vote (PTV) API operations. Retries RateLimitError only.

    Don't add ConnectionError to cover network blips: the connector raises it for
    4xx/5xx answers too, so a 404 would cost five attempts and about 30s before it
    surfaced. A caller pulling many states should re-run on a transport failure.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_roi_crm_operation(func: Callable) -> Callable:
    """
    Decorator for ROI CRM API operations. Retries RateLimitError only.

    ROI documents a limit of 500 requests per rolling 5 minutes, but reads somewhat
    above that rate were not throttled. Sequential calls are bounded by latency (about
    2 per second), not by the limit. For concurrent reads, 16 workers is the useful
    maximum; beyond that latency rises faster than throughput. Concurrent writes have
    not been measured.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_stripe_rate_limit(retry_state) -> float:
    """Wait as long as Stripe asks (Retry-After), plus a 1s buffer."""
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return float(exc.retry_after) + 1.0
    return 2.0


def retry_stripe_operation(func: Callable) -> Callable:
    """
    Decorator for Stripe API operations (about 100 reads per second in live mode).

    Retries RateLimitError only, waiting as long as Stripe's Retry-After asks so a
    long rate-limit window does not use up every attempt. A 403 means the restricted
    key lacks a permission, which is fixed in the Stripe dashboard, not by waiting.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_stripe_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_ab_rate_limit(retry_state) -> float:
    """Wait as long as Action Builder asked (Retry-After), plus a 2s buffer."""
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return float(exc.retry_after) + 2.0
    return 5.0


def retry_action_builder_operation(func: Callable) -> Callable:
    """
    Decorator for Action Builder API operations (limit: 4 requests per second).

    Retries RateLimitError only. Waits as long as Retry-After asks plus 2 seconds;
    exponential backoff would use up every attempt before the window clears.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_ab_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_github_rate_limit(retry_state) -> float:
    """Wait as long as GitHub asked, plus a 2s buffer."""
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return float(exc.retry_after) + 2.0
    return 5.0


def retry_github_operation(func: Callable) -> Callable:
    """
    Decorator for GitHub API operations.

    Retries RateLimitError only. GitHub signals a rate limit with 429, or with 403
    and ``x-ratelimit-remaining: 0``; the connector turns both into RateLimitError
    with ``retry_after`` set, and this waits that long plus 2 seconds.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_github_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_asana_rate_limit(retry_state) -> float:
    """Wait as long as Asana asked (Retry-After), plus a 2s buffer."""
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return float(exc.retry_after) + 2.0
    return 5.0


def retry_asana_operation(func: Callable) -> Callable:
    """
    Decorator for Asana API operations.

    Retries RateLimitError only, waiting as long as Retry-After asks plus 2 seconds.
    The limit is per token: 1,500 requests per minute on paid domains, 150 on free.
    A 402 (paid feature on a free workspace) surfaces immediately.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_asana_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_zendesk_rate_limit(retry_state) -> float:
    """Wait as long as Zendesk asked (Retry-After), plus a 2s buffer."""
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return float(exc.retry_after) + 2.0
    return 10.0


def retry_zendesk_operation(func: Callable) -> Callable:
    """
    Decorator for Zendesk API operations (400 requests per minute on Suite Growth).

    Retries RateLimitError only, waiting as long as Retry-After asks plus 2 seconds.
    The limit is per account, not per credential, so a 429 may come from someone
    else's automation; waiting the full interval avoids making that worse.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_zendesk_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_email_operation(func: Callable) -> Callable:
    """
    Decorator for transactional email (Resend) operations.

    Retries RateLimitError only: Resend answers 429 when the per-second or daily send
    limit is exceeded.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_graph_mail_operation(func: Callable) -> Callable:
    """
    Decorator for Microsoft Graph mail sends.

    Retries RateLimitError only. A 429 means Graph did not accept the message, so
    resending can't duplicate it. After a 5xx Graph may have queued it, so that
    surfaces rather than risk a double send.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_tatango_operation(func: Callable) -> Callable:
    """
    Decorator for Tatango (MomoGood) Messaging v2 operations.

    Retries RateLimitError only. Tatango publishes no rate limit; the connector paces
    itself to 1 request per 3 seconds, which has run clean. Business-level refusals
    arrive inside HTTP 201 bodies, never as exceptions. A 403 can be the WAF blocking
    the request body.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=3.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_snowflake_operation(func: Callable) -> Callable:
    """
    Decorator for Snowflake operations.

    Retries RateLimitError only, which SnowflakeConnector never raises, so in practice
    nothing is retried here. That is deliberate:

    * ``snowflake-connector-python`` already retries transient network failures.
    * ⚠ **A statement timeout must never be retried.** ``READER_WH`` caps statements
      at 60 seconds and ``PUBLIC`` cannot raise that, so the query would time out again.
    * An IP-allowlist rejection, bad password, missing object or read-only violation
      is permanent until a person changes something.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_civis_rate_limit(retry_state) -> float:
    """
    Wait as long as Civis asked, plus a 2s buffer, capped at 60s.

    Civis' limit is per *hour*, so an exhausted quota can mean "come back in forty
    minutes". Sleeping that long would look like a hang in a scheduled job; with the
    cap, it surfaces as an error the caller can act on.
    """
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return min(float(exc.retry_after) + 2.0, 60.0)
    return 10.0


def retry_civis_operation(func: Callable) -> Callable:
    """
    Decorator for Civis Platform API operations (1000 requests per hour per key).

    Retries RateLimitError only, waiting as Civis asks up to 60 seconds.

    * ⚠ **A 401 from Civis usually means the API key EXPIRED.** Keys last at most 30
      days. The connector raises AuthenticationError, which is not retried.
    * Decorated methods include run triggers and object changes on a platform shared
      with other TMC member orgs, so a write that may have been applied is never
      replayed.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_civis_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_chariot_operation(func: Callable) -> Callable:
    """
    Decorator for Chariot API operations.

    Retries RateLimitError only. Chariot publishes no rate limit and none has been
    seen; this handles a 429 if one ever appears.
    """
    return retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_paypal_operation(func: Callable) -> Callable:
    """
    Decorator for PayPal API operations.

    Retries RateLimitError only. PayPal publishes no fixed limit for Transaction
    Search; it answers bursts with 429 ``RATE_LIMIT_REACHED``.
    """
    return retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_shopify_operation(func: Callable) -> Callable:
    """
    Decorator for Shopify Admin API operations.

    Retries RateLimitError only. Shopify's GraphQL Admin API meters query COST (a
    leaky bucket per app and store) and answers an empty bucket with a THROTTLED
    error inside a 200, which the connector raises as RateLimitError.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_geocodio_operation(func: Callable) -> Callable:
    """
    Decorator for Geocodio API operations.

    Retries RateLimitError only. Geocodio answers 429 both when the request rate is
    too high and when the account's lookup quota is used up.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=wait_exponential(multiplier=2.0, min=1.0, max=60.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_signupgenius_operation(func: Callable) -> Callable:
    """
    Decorator for SignUpGenius API operations.

    Retries RateLimitError only. SignUpGenius publishes no rate limit and sends no
    rate-limit headers; this handles a 429 if one ever appears. A bad key is a 403 and
    a refused signup is ``200 success:false``; neither improves by waiting.
    """
    return retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_actblue_operation(func: Callable) -> Callable:
    """
    Decorator for ActBlue CSV API operations.

    Retries RateLimitError only. ActBlue publishes no rate limit for the CSV API.
    Never retry a CSV *request* on other errors: each POST starts a real export job.
    """
    return retry(
        stop=stop_after_attempt(4),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_callhub_rate_limit(retry_state) -> float:
    """
    Wait as long as CallHub asked, plus a 1s buffer, capped at 60s.

    CallHub allows 5 bulk imports and 5 export creations per *hour*, so a throttle
    can mean "come back in fifty minutes". The cap makes that surface as an error
    instead of looking like a hang.
    """
    exc = retry_state.outcome.exception()
    if isinstance(exc, RateLimitError) and exc.retry_after:
        return min(float(exc.retry_after) + 1.0, 60.0)
    return 2.0


def retry_callhub_operation(func: Callable) -> Callable:
    """
    Decorator for CallHub API operations.

    CallHub publishes per-method limits: 20 req/s overall; retrieves 2/s and
    10,800/day; creates 1/s and 7,200/day; bulk_create and export creation 5/hour and
    100/day; ``upsert_contact`` 3,600/day. The connector paces itself under the
    per-second limits; this handles the 429s that remain, honoring ``Retry-After`` up
    to 60 seconds.

    Retries RateLimitError only. That is safe even for a campaign create or status
    change, because a 429 was rejected. A 5xx is not replayed: several decorated
    methods start campaigns that call or text real people.
    """
    return retry(
        stop=stop_after_attempt(4),
        wait=_wait_for_callhub_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def _wait_for_render_rate_limit(retry_state) -> float:
    """
    Wait as long as Render asked plus 2s, plus up to 2s of random jitter.

    Render asks for jitter because its per-minute windows are shared by every caller
    using the same API key, and callers retrying in step would collide again.
    """
    exc = retry_state.outcome.exception()
    base = 5.0
    if isinstance(exc, RateLimitError) and exc.retry_after:
        base = float(exc.retry_after) + 2.0
    return base + random.uniform(0, 2.0)


def retry_render_operation(func: Callable) -> Callable:
    """
    Decorator for Render API operations.

    Retries RateLimitError only. The limits are 400 reads per minute, 30 writes per
    minute, and 10 deploys per minute per service.
    """
    return retry(
        stop=stop_after_attempt(5),
        wait=_wait_for_render_rate_limit,
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)


def retry_google_address_validation_operation(func: Callable) -> Callable:
    """
    Decorator for Google Address Validation API calls.

    Google answers 429 (``RESOURCE_EXHAUSTED``) for both a per-minute rate limit and
    an exhausted daily quota. Retries RateLimitError only, and makes 3 attempts,
    because a spent daily quota will not recover within the backoff.
    """
    return retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=2.0, min=2.0, max=30.0),
        retry=retry_if_exception_type(RateLimitError),
        before_sleep=before_sleep_log(logger, logging.WARNING),
        reraise=True,
    )(func)
