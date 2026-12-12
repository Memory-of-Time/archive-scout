from __future__ import annotations

import base64
import hashlib
import re
import urllib.error
import urllib.parse
from datetime import timezone
from email.utils import parsedate_to_datetime

from ..network.replay_turn import ReplayTurnExpired, ReplayTurnInterrupted


class AlternateReplayUnverified(RuntimeError):
    """An alternate replay did not yield provable bytes for the selected capture."""

    def __init__(self, message, response=None, observed_digests=None):
        super().__init__(message)
        if response is not None:
            from ..network.transports import response_diagnostic

            self.representation_diagnostic = {
                **response_diagnostic(response.get('status', 0), response.get('headers', {}), response.get('final_url', '')),
                'received_sha256': response.get('content_hash', ''), 'decoded_bytes_received': response.get('bytes', 0),
                **(observed_digests or {}),
            }


class IdentityReplayUnverified(AlternateReplayUnverified):
    """The exact replay without negotiated compression could not be proven."""


class ReplayTimestampMismatch(IdentityReplayUnverified):
    """A redirected replay cannot establish the requested instant."""


def check_replay_time(request_url, response, timestamp):
    """Check Wayback's timestamp separately from redirect host policy.

    Injected non-Wayback endpoints (local fixtures) have no replay envelope.
    A changed original permitted by explicit redirect policy retains its final URL.
    """
    final = response.get("final_url")
    if final != request_url and is_archive_replay(request_url) and not matches_replay_time(final, timestamp):
        raise ReplayTimestampMismatch("Replay did not establish the selected timestamp", response)
    headers = response.get("headers", {})
    reported = headers.get("memento-datetime") or headers.get("Memento-Datetime")
    if reported:
        try:
            instant = parsedate_to_datetime(reported)
            if instant.tzinfo is None:
                instant = instant.replace(tzinfo=timezone.utc)
            observed = instant.astimezone(timezone.utc).strftime("%Y%m%d%H%M%S")
        except (TypeError, ValueError, OverflowError):
            raise ReplayTimestampMismatch("Invalid Memento-Datetime on replay", response) from None
        if observed != str(timestamp):
            raise ReplayTimestampMismatch("Memento-Datetime conflicts with the selected timestamp", response)


def is_archive_replay(url):
    try:
        parts = urllib.parse.urlsplit(str(url))
    except ValueError:
        return False
    return parts.hostname in {"web.archive.org", "wwwb-app0.us.archive.org"}


def matches_replay_time(url, timestamp):
    if not is_archive_replay(url):
        return False
    path = urllib.parse.urlsplit(str(url)).path
    match = re.match(r"^/web/([0-9]{14})(?:[a-z0-9]+_)?/https?://", path, re.I)
    return bool(match and match[1] == str(timestamp))


def check_indexed_body(row, response, *, data=None, path=None, representation_proof=None, request_url=None):
    """Require comparable CDX SHA-1 proof before publishing a new body.

    This is the decoded candidate, independent of the local SHA-256 receipt.
    Native streaming backends compute both hashes in the same write pass.
    Range resumes and older clients may need a bounded second pass.
    """
    from ..network.transports import PayloadDigestMismatch, _valid_cdx_digest, response_diagnostic

    expected = _valid_cdx_digest(row["digest"] if "digest" in row.keys() else "")
    if not expected:
        return
    actual = response.get("candidate_digest") if data is None else None
    if not actual:
        candidate = hashlib.sha1()
        if data is not None:
            candidate.update(data)
        else:
            with path.open("rb") as stream:
                for block in iter(lambda: stream.read(1024 * 1024), b""):
                    candidate.update(block)
        actual = base64.b32encode(candidate.digest()).decode("ascii")
    if actual == expected:
        return
    if (data is None and representation_proof is not None
            and representation_proof.matches(response, request_url)):
        return
    error = PayloadDigestMismatch("Retained representation conflicts with the indexed CDX SHA-1")
    error.representation_diagnostic = {
        **response_diagnostic(response["status"], response["headers"], response["final_url"]),
        "expected_cdx_digest": expected, "actual_candidate_digest": actual,
        "received_sha256": response.get("content_hash") or (hashlib.sha256(data).hexdigest() if data is not None else ""),
        "decoded_bytes_received": len(data) if data is not None else response["bytes"],
    }
    if representation_proof is not None and representation_proof.observed:
        error.representation_diagnostic.update(representation_proof.observed)
    raise error


def classify_exception(exc: Exception) -> tuple[str, int | None, bool]:
    if isinstance(exc, ReplayTimestampMismatch):
        return "replay_timestamp_mismatch", None, True
    if isinstance(exc, IdentityReplayUnverified):
        return "identity_replay_unverified", None, True
    if isinstance(exc, AlternateReplayUnverified):
        return "alternate_replay_unverified", None, True
    if isinstance(exc, ReplayTurnExpired):
        return "replay_deadline", None, True
    if isinstance(exc, ReplayTurnInterrupted):
        return "replay_interrupted", None, True
    message = str(exc).casefold()
    category_token = message.split(":",1)[0]
    status = getattr(exc, "status", None)
    # Resolve nested transport exceptions by type before guessing from their
    # textual messages. Pool exhaustion is not an archive read timeout.
    import httpx
    import urllib3
    from ..network.transports import (ContentEncodingMismatch,
                                     CdxResponseTimeout,
                                     PayloadDigestMismatch, IncompleteRepresentationError,
                                     exception_chain, normalize_transport_error,
                                     is_transport_connection_failure)
    for current in exception_chain(normalize_transport_error(exc)):
        if isinstance(current, ContentEncodingMismatch):
            return "content_encoding_mismatch", status, True
        if isinstance(current, PayloadDigestMismatch):
            return "payload_digest_mismatch", status, True
        if isinstance(current, IncompleteRepresentationError):
            return "incomplete_representation", status, True
        if isinstance(current, httpx.PoolTimeout) or isinstance(current, urllib3.exceptions.EmptyPoolError):
            return "connection_pool_timeout", status, True
        if isinstance(current, urllib3.exceptions.NewConnectionError):
            return "connection", status, True
        if isinstance(current, (httpx.ConnectTimeout, urllib3.exceptions.ConnectTimeoutError)):
            return "connect_timeout", status, True
        if isinstance(current, (CdxResponseTimeout, httpx.ReadTimeout, urllib3.exceptions.ReadTimeoutError)):
            return "read_timeout", status, True
    if any(getattr(current, "response_started", False) for current in exception_chain(exc)):
        return "response_transfer", status, True
    if is_transport_connection_failure(exc):
        return "connection", status, True
    from ..cdx.client import TransientRequestError, MalformedCDXResponse
    if isinstance(exc, MalformedCDXResponse):
        return "cdx_response_unverified", status, True
    if isinstance(exc, TransientRequestError) and status is None:
        return ("connection" if exc.connection_failed else
                "read_timeout" if exc.timed_out else "transient_request"), None, True
    if isinstance(exc, TransientRequestError):
        return ("rate_limit" if status == 429 else
                "http_server_error" if status >= 500 else "http_client_error"), status, True
    explicit_category = str(getattr(exc, "category", "") or "")
    if explicit_category in {"wayback_excluded", "robots_blocked", "wayback_forbidden", "missing_capture", "http_client_error"}:
        return explicit_category, int(status) if status else None, False
    if message.startswith(("incomplete_media_range", "incomplete_media_length")):
        return "incomplete_media_representation", status, True
    if message.startswith("invalid_media_range"):
        return "invalid_media_representation", status, False
    replay_categories = {
        "wayback_excluded": ("wayback_excluded", None, False),
        "robots_blocked": ("robots_blocked", None, False),
        "missing_capture": ("missing_capture", 404, False),
        "invalid_wayback_replay": ("invalid_wayback_replay", None, False),
        "origin_unavailable": ("origin_unavailable", None, True),
        "soft_404": ("missing_capture", 404, False),
    }
    if category_token in replay_categories:
        category, default_status, retryable = replay_categories[category_token]
        return category, status if status is not None else default_status, retryable
    if "excluded from the wayback machine" in message or "blocked site error" in message:
        return "wayback_excluded", 403, False
    if "robots.txt" in message:
        return "robots_blocked", 403, False
    if "429" in message or "rate limit" in message:
        return "rate_limit", 429, True
    match = re.search(r"http\s+(\d{3})", message)
    if match:
        status = int(match.group(1))
        if status == 404:
            return "missing_capture", status, False
        if 400 <= status < 500:
            return "http_client_error", status, status in {408, 425, 429}
        return "http_server_error", status, True
    if "timeout" in message or "timed out" in message:
        return "timeout", status, True
    if "ssl" in message or "certificate" in message:
        return "ssl", status, True
    if "exceeds" in message and "bytes" in message:
        return "oversized_response", status, False
    if "network failure" in message or "urlopen" in message or "connection" in message:
        return "connection", status, True
    return "local_processing_error", status, False
