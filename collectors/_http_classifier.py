"""
HTTP Error Classification for API Collectors
---------------------------------------------
Shared helpers for classifying HTTP errors raised by external API
clients (requests, aiohttp, library wrappers) into retryable vs
permanent. Extracted from `collectors/tennet.py` after the multi-model
review battery on 7c0de64 flagged that the pattern (35 lines of
boilerplate) would be copy-pasted at the next ENTSO-E/NED/GIE
incident.

Usage in a collector's `_fetch_raw_data`:

    from collectors._http_classifier import raise_if_permanent

    try:
        return await api_call(...)
    except Exception as e:
        raise_if_permanent(e, context="MyCollector")  # re-raises as
        raise                                          # NonRetryableError
                                                       # or propagates for retry

`raise_if_permanent` looks at the exception's HTTP status (if any) and
re-raises as `NonRetryableError` when the status is in the permanent
set. Anything else (no status, retryable status, network error) is left
alone so `BaseCollector._retry_with_backoff` retries normally.

File: collectors/_http_classifier.py
Created: 2026-06-07
"""

from __future__ import annotations

import re
from typing import Any, Dict, Optional

from collectors.base import NonRetryableError

# HTTP statuses that are permanent for the current request window. Refer
# to RFC 7231 §6.5 for client-error semantics:
#   400 Bad Request          — malformed parameter / unsupported value
#   401 Unauthorized         — bad/missing/expired credentials
#   403 Forbidden            — credentials lack permission for this endpoint
#   404 Not Found            — resource doesn't exist at this URL
#   422 Unprocessable Entity — request well-formed but semantically invalid
#                              (TenneT returns this when data hasn't been
#                              published yet for the requested window)
# Statuses NOT included: 408 (request timeout — retry), 409 (conflict),
# 423 (locked), 429 (rate-limited — retry with backoff), all 5xx (server
# errors — retry).
PERMANENT_HTTP_STATUSES = frozenset({400, 401, 403, 404, 422})


def extract_http_status(exc: Exception) -> Optional[int]:
    """
    Extract an HTTP status code from an exception, if one is available.

    Tries several common shapes:
      - `requests.exceptions.HTTPError` → `exc.response.status_code`
      - `aiohttp.ClientResponseError`   → `exc.status`
      - Library-wrapped errors that set `.code` or `.status_code` directly

    Returns None when the status cannot be determined — the caller
    should treat that as "retryable" (don't suppress unknown errors).

    Args:
        exc: The exception caught from an API call.

    Returns:
        Integer HTTP status code, or None when not present.
    """
    # The canonical requests-library path
    response = getattr(exc, 'response', None)
    if response is not None:
        status = getattr(response, 'status_code', None)
        if isinstance(status, int):
            return status
    # aiohttp.ClientResponseError sets .status directly; some library
    # wrappers use .code or .status_code on the exception itself.
    for attr in ('status', 'code', 'status_code'):
        val = getattr(exc, attr, None)
        if isinstance(val, int):
            return val
    return None


_EXCERPT_CHARS = 300
# Scrubbing for anything that lands in a quality record: the report under
# data/ is PLAINTEXT in a public repo. Never use str(exc) here: requests puts
# the full URL in it, and ENTSO-E's securityToken rides in the query string.
_URL_QUERY = re.compile(r'\?\S*')
_SECRET_PARAM = re.compile(r'(?i)(api[_-]?key|apikey|token|securitytoken|key|secret|password)'
                           r'(["\']?\s*[:=]\s*["\']?)[^"\'&\s,}]+')
_AUTH_SCHEME = re.compile(r'(?i)\b(bearer|basic)\s+\S+')
_LONG_TOKEN = re.compile(r'[A-Za-z0-9_\-]{32,}')


def scrub_excerpt(text: str, limit: int = _EXCERPT_CHARS) -> str:
    """Shorten and de-secret an upstream response body for a quality record."""
    text = ' '.join(str(text).split())
    text = _URL_QUERY.sub('?[query removed]', text)
    text = _SECRET_PARAM.sub(r'\1\2[redacted]', text)
    text = _AUTH_SCHEME.sub(r'\1 [redacted]', text)
    text = _LONG_TOKEN.sub('[redacted]', text)
    return text[:limit] + ('…' if len(text) > limit else '')


def describe_http_error(exc: BaseException) -> Dict[str, Any]:
    """Structured, publishable detail of a failed upstream call.

    Returns {'error_type', 'http_status', 'response_excerpt'}: the exception
    class, the HTTP status when one is known, and a scrubbed excerpt of the
    response BODY (not the exception text, which carries the URL). Walks
    __cause__ so a NonRetryableError wrapping an HTTPError still yields the
    upstream body.

    Why: TenneT's balance_delta failed on 165 daily runs while the quality
    record said only "endpoint permanent error or empty response". Measured
    on 2026-12-12, the answer was HTTP 422 with the body "Period out of
    bounds": the body named the fix, and no record had kept it.
    """
    seen = exc
    for _ in range(4):  # follow wrapping, bounded
        if extract_http_status(seen) is not None or seen.__cause__ is None:
            break
        seen = seen.__cause__
    detail: Dict[str, Any] = {
        'error_type': type(seen).__name__,
        'http_status': extract_http_status(seen),
    }
    body = None
    response = getattr(seen, 'response', None)
    if response is not None:
        try:  # .text can raise (e.g. "content already consumed")
            body = getattr(response, 'text', None)
        except Exception:
            body = None
    if not isinstance(body, str) or not body.strip():
        body = getattr(seen, 'message', None)  # aiohttp.ClientResponseError
    if isinstance(body, str) and body.strip():
        detail['response_excerpt'] = scrub_excerpt(body)
    return detail


def raise_if_permanent(
    exc: Exception,
    *,
    context: str = "",
) -> None:
    """
    Inspect an exception and re-raise as `NonRetryableError` if its HTTP
    status indicates a permanent client error.

    Pattern for use inside a collector's `_fetch_raw_data`:

        try:
            return await api.fetch(...)
        except Exception as e:
            raise_if_permanent(e, context="MyCollector")
            raise

    The `context` string is included in the wrapping `NonRetryableError`
    message so error logs identify the collector that bailed out.

    Args:
        exc:     The exception under inspection.
        context: Optional short string identifying the calling collector,
                 used in the NonRetryableError message.

    Raises:
        NonRetryableError: If the exception carries a status in
            `PERMANENT_HTTP_STATUSES`. The original exception is chained
            as `__cause__` so the original stack trace is preserved.
    """
    status = extract_http_status(exc)
    if status is None or status not in PERMANENT_HTTP_STATUSES:
        return
    prefix = f"{context}: " if context else ""
    raise NonRetryableError(
        f"{prefix}upstream returned HTTP {status} — permanent for this "
        f"request window. Original error: {exc}"
    ) from exc
