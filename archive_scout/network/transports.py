from __future__ import annotations

import hashlib
import errno
import http.client
import io
import json
import re
import base64
import zlib
import itertools
import os
import shutil
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import urllib.parse
import urllib.request
from collections import Counter
from contextvars import ContextVar
from dataclasses import dataclass
from functools import wraps
from pathlib import Path
from typing import Callable, Iterable

import httpx
from httpcore import ReadTimeout as HttpcoreReadTimeout
import urllib3

from ..events import Stopped
from ..error_runs import active_error_run, request_identity, safe_url
from ..runtime import ensure_frozen_bundle_available
from .replay_turn import (
    ReplayDispatchDeferred, ReplayPauseInterrupted, ReplayTurnExpired, ReplayTurnInterrupted,
    replay_timeout, replay_turn,
)

try:
    import brotli
except ImportError:  # Older source installs can still open and resume projects.
    brotli = None

try:
    import truststore
except ImportError:  # pragma: no cover - exercised in minimal source installs
    truststore = None


class BackendUnavailable(RuntimeError):
    pass


class CdxResponseTimeout(TimeoutError):
    pass


def _deadline_remaining(deadline):
    if deadline is None:
        return None
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise CdxResponseTimeout('CDX response exceeded its active request deadline; page checkpoint retained')
    return remaining


def is_transport_pool_timeout(exc: BaseException) -> bool:
    return any(isinstance(error, (httpx.PoolTimeout, urllib3.exceptions.EmptyPoolError))
               for error in exception_chain(exc))


class CurlTransportError(OSError):
    """Preserve curl's exit code instead of inferring its phase from prose."""

    def __init__(self, code: int, message: str):
        self.curl_code = int(code)
        super().__init__(message)


def exception_chain(exc: BaseException) -> Iterable[BaseException]:
    """Walk wrapped library errors, including urllib3's exception arguments."""
    pending, seen = [exc], set()
    while pending and len(seen) < 64:
        current = pending.pop()
        if id(current) in seen:
            continue
        seen.add(id(current))
        yield current
        for value in (current.__context__, getattr(current, "reason", None),
                      *current.args[:16], current.__cause__):
            if isinstance(value, BaseException):
                pending.append(value)
        pending.extend(error for _, error in getattr(current, "failures", ())
                       if isinstance(error, BaseException))


def normalize_transport_error(exc: BaseException) -> BaseException:
    """Normalize failed representations without treating arbitrary resets as EOF."""
    for error in exception_chain(exc):
        if isinstance(error, IncompleteRepresentationError):
            return error
        incomplete = isinstance(error, (http.client.IncompleteRead, urllib3.exceptions.IncompleteRead))
        incomplete |= isinstance(error, CurlTransportError) and error.curl_code == 18
        if isinstance(error, (httpx.RemoteProtocolError, urllib3.exceptions.ProtocolError)):
            message = str(error).casefold()
            incomplete |= any(part in message for part in (
                "without sending complete message body", "incomplete chunked read",
                "response ended prematurely", "incompleteread("))
        if incomplete:
            normalized = IncompleteRepresentationError(str(error))
            normalized.__cause__ = exc
            return normalized
    return exc


class PermitRevoked(RuntimeError):
    """A shared host pause began while awaiting the physical network slot."""


class RedirectPolicyError(RuntimeError):
    """A redirect rejected before the destination is contacted."""

    def __init__(self, source: str, destination: str, category: str):
        self.source = source
        self.destination = destination
        self.category = category
        self.status = None
        super().__init__(f"{category}: {source} -> {destination}")


class TransportExhaustedError(RuntimeError):
    def __init__(self, url: str, failures: list[tuple[str, BaseException]]) -> None:
        self.url = url
        self.failures = failures
        self.timed_out = any(is_transport_timeout(exc) for _, exc in failures)
        self.read_timed_out = any(is_transport_read_timeout(exc) for _, exc in failures)
        self.connection_failed = bool(failures) and all(
            is_transport_connection_failure(exc) for _, exc in failures
        )
        active_turn = replay_turn.get()
        self.turn_id = active_turn.turn_id if active_turn is not None else None
        self.proven_no_request_sent = (active_turn.proven_no_request_sent if active_turn is not None
            else bool(failures) and all(getattr(error, 'proven_no_request_sent', False)
                                       for _, error in failures))
        summary = "; ".join(f"{name}: {type(exc).__name__}: {exc}" for name, exc in failures)
        super().__init__(f"attempted network backend(s) failed for {url}: {summary}")


@dataclass(slots=True)
class TransportResponse:
    status: int
    headers: dict[str, str]
    final_url: str
    data: bytes | bytearray
    backend: str
    elapsed: float


@dataclass(slots=True)
class TransportFileResponse:
    status: int
    headers: dict[str, str]
    final_url: str
    path: Path
    bytes_written: int
    content_hash: str
    preview: bytes
    backend: str
    elapsed: float
    candidate_digest: str = ""


def is_transport_timeout(exc: BaseException) -> bool:
    timeout_types = (
        TimeoutError,
        httpx.TimeoutException,
        urllib3.exceptions.TimeoutError,
        urllib3.exceptions.ReadTimeoutError,
        urllib3.exceptions.ConnectTimeoutError,
    )
    for current in exception_chain(exc):
        if isinstance(current, urllib3.exceptions.NewConnectionError):
            continue  # urllib3 subclasses ConnectTimeoutError even for ECONNREFUSED/DNS.
        if isinstance(current, timeout_types):
            return True
    return False




def is_transport_connection_failure(exc: BaseException) -> bool:
    """Classify DNS, proxy, TLS, and socket setup failures across backends."""
    connection_types = (
        ConnectionError,
        ConnectionRefusedError,
        socket.gaierror,
        ssl.SSLError,
        httpx.ConnectError,
        httpx.ConnectTimeout,
        httpx.ProxyError,
        urllib3.exceptions.NewConnectionError,
        urllib3.exceptions.NameResolutionError,
        urllib3.exceptions.ConnectTimeoutError,
        urllib3.exceptions.ProxyError,
    )
    if getattr(exc, "response_started", False):
        return False
    for current in exception_chain(exc):
        if isinstance(current, connection_types):
            return True
        if isinstance(current, CurlTransportError):
            if current.curl_code in {5, 6, 7, 35, 60, 97}:
                return True
        if isinstance(current, OSError):
            text = str(current).casefold()
            # Compatibility with injected/older curl wrappers that lost the code.
            if re.search(r"curl:\s*\((?:5|6|7|35|60|97)\)", text):
                return True
            if current.errno in {errno.ECONNRESET, 10054} or getattr(current, "winerror", None) == 10054:
                return True
            if any(token in text for token in (
                "could not resolve", "name resolution", "failed to resolve",
                "connection refused", "connect call failed", "failed to connect",
                "connection timed out", "resolving timed out", "proxy",
                "certificate", "ssl", "tls", "network is unreachable",
                "no route to host",
            )):
                return True
    return False


def transport_failure_phase(exc):
    if isinstance(exc, IncompleteRepresentationError):
        return 'representation'
    if is_transport_pool_timeout(exc):
        return 'pool'
    if getattr(exc, 'response_started', False):
        return 'response_timeout' if is_transport_timeout(exc) else 'response_transfer'
    chain = list(exception_chain(exc))
    if any(isinstance(error, (socket.gaierror, urllib3.exceptions.NameResolutionError))
           or isinstance(error, CurlTransportError) and error.curl_code in {5, 6} for error in chain):
        return 'dns'
    if any(isinstance(error, (ssl.SSLError, httpx.ProxyError, urllib3.exceptions.ProxyError))
           or isinstance(error, CurlTransportError) and error.curl_code in {35, 60, 97} for error in chain):
        return 'tls_or_proxy'
    if is_transport_connection_refused(exc):
        return 'connection_refused'
    if is_transport_connection_failure(exc):
        return 'connect_timeout' if is_transport_timeout(exc) else 'connection_setup'
    if is_transport_timeout(exc):
        return 'response_timeout'
    return 'transport_other'


def is_transport_connection_refused(exc: BaseException) -> bool:
    """Only explicit connect refusals qualify for suppressing library fallback.

    Curl exit 7 alone includes failures other than refusal. Connection resets,
    TLS failures and protocol errors keep their independent backend fallback.
    """
    if getattr(exc, 'response_started', False):
        return False
    chain = list(exception_chain(exc))
    if any(isinstance(error, (httpx.ReadError, httpx.RemoteProtocolError,
                              ssl.SSLError, urllib3.exceptions.ProtocolError)) for error in chain):
        return False
    for error in chain:
        if isinstance(error, ConnectionRefusedError):
            return True
        if isinstance(error, OSError) and (error.errno in {errno.ECONNREFUSED, 10061}
                or getattr(error, 'winerror', None) == 10061):
            return True
        if isinstance(error, (httpx.ConnectError, urllib3.exceptions.NewConnectionError)):
            # HTTP libraries may preserve only the native errno in the
            # message, not the original OSError or its (localized) strerror.
            # ECONNREFUSED is 111 on Linux, 61 on macOS and platform-specific
            # elsewhere; do not interpret Linux's errno on every platform.
            message = str(error).casefold()
            if re.search(r'\bconnection refused\b|\bwinerror\s+10061\b', message):
                return True
            if re.search(rf'\berrno\s+(?:{errno.ECONNREFUSED}|10061)\b', message):
                return True
        if isinstance(error, CurlTransportError) and error.curl_code == 7:
            if re.search(r'\bconnection refused\b', str(error).casefold()):
                return True
    return False


def _proven_setup_failure(exc):
    if getattr(exc, 'response_started', False):
        return False
    return is_transport_connection_refused(exc) or any(
        isinstance(error, (socket.gaierror, urllib3.exceptions.NameResolutionError))
        or isinstance(error, CurlTransportError) and error.curl_code in {5, 6}
        for error in exception_chain(exc))


def is_transport_read_timeout(exc: BaseException) -> bool:
    read_types = (
        CdxResponseTimeout,
        httpx.ReadTimeout,
        urllib3.exceptions.ReadTimeoutError,
    )
    for current in exception_chain(exc):
        if isinstance(current, read_types):
            return True
    return False

def _ssl_context() -> ssl.SSLContext:
    return truststore.SSLContext(ssl.PROTOCOL_TLS_CLIENT) if truststore else ssl.create_default_context()


def _observe_body_phase(function):
    @wraps(function)
    def measured(*args, **kwargs):
        controls = _backend_controls.get()
        if controls is None or controls.connection_callback is None:
            return function(*args, **kwargs)
        started = time.monotonic()
        try:
            return function(*args, **kwargs)
        finally:
            _connection_observation("body_phase_ms", int((time.monotonic()-started)*1000))
            _connection_observation("body_phase_samples")
    return measured


@_observe_body_phase
def _read_limited(chunks: Iterable[bytes], max_bytes: int, stop_event: threading.Event, deadline=None) -> bytearray:
    data = bytearray()
    for chunk in chunks:
        if stop_event.is_set():
            raise Stopped
        _deadline_remaining(deadline)
        if not chunk:
            continue
        data.extend(chunk)
        if len(data) > max_bytes:
            raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
    _deadline_remaining(deadline)
    # Returning the bytearray avoids a full-size bytes copy at the exact moment
    # the response buffer is largest. Consumers only require the bytes-like API.
    return data




@_observe_body_phase
def _write_limited(
    chunks: Iterable[bytes],
    destination: Path,
    max_bytes: int,
    stop_event: threading.Event,
    preview_bytes: int = 20_000,
    preserve_on_stream_error: bool = False,
    response_metadata: dict | None = None,
    candidate_hash=None,
) -> tuple[int, str, bytes]:
    destination.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    preview = bytearray()
    total = 0
    try:
        with destination.open("wb") as handle:
            for chunk in chunks:
                if stop_event.is_set():
                    raise Stopped
                if not chunk:
                    continue
                total += len(chunk)
                if total > max_bytes:
                    raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
                handle.write(chunk)
                digest.update(chunk)
                if candidate_hash is not None:
                    candidate_hash.update(chunk)
                if len(preview) < preview_bytes:
                    preview.extend(chunk[: preview_bytes - len(preview)])
        return total, digest.hexdigest(), bytes(preview)
    except (Stopped, httpx.HTTPError, urllib3.exceptions.HTTPError, OSError, TimeoutError) as exc:
        _transfer_diagnostic(exc, preview, total, digest.hexdigest(), response_metadata)
        if not preserve_on_stream_error:
            destination.unlink(missing_ok=True)
        raise
    except Exception as exc:
        _transfer_diagnostic(exc, preview, total, digest.hexdigest(), response_metadata)
        destination.unlink(missing_ok=True)
        raise


_DIAGNOSTIC_HEADERS = frozenset({
    'content-type', 'content-length', 'content-encoding', 'transfer-encoding',
    'retry-after', 'memento-datetime', 'x-archive-orig-content-encoding',
    'x-archive-orig-content-length', 'x-archive-src',
    'content-range', 'server', 'via', 'date', 'age', 'cf-ray', 'x-app-server',
    'connection', 'keep-alive',
})


def _transfer_diagnostic(exc, preview, total, digest, metadata=None):
    if isinstance(exc, Stopped):
        return
    # Failure-only bounded evidence, never a validated body or resume receipt.
    exc.transfer_diagnostic = {
        'decoded_bytes_received': total, 'received_sha256': digest,
        'decoded_prefix_base64': base64.b64encode(preview[:4096]).decode('ascii'),
        **(metadata or {}),
    }


def response_diagnostic(status, fields, final_url):
    return {'response_status': int(status), 'final_url': str(final_url)[:1500],
            'response_headers': {str(k).lower(): str(v)[:500] for k, v in fields.items()
                                 if str(k).lower() in _DIAGNOSTIC_HEADERS}}


class IncompleteRepresentationError(RuntimeError):
    """The received bytes do not establish a complete HTTP representation."""


class ContentEncodingMismatch(IncompleteRepresentationError):
    """Declared compression contradicts the raw received representation."""


class PayloadDigestMismatch(IncompleteRepresentationError):
    """The candidate representation did not match the indexed archived payload."""


_SUPPORTED_CONTENT_CODINGS = frozenset({'', 'identity', 'gzip', 'x-gzip', 'deflate', 'br'})


def _check_full_range(status: int, headers: dict[str, str]) -> None:
    """A standalone 206 prefix must never be published as an entire document."""
    if status != 206:
        return
    value = headers.get("content-range", headers.get("Content-Range", ""))
    match = re.fullmatch(r"bytes\s+(\d+)-(\d+)/(\d+)", value.strip(), re.I)
    if not match:
        raise IncompleteRepresentationError("partial HTTP 206 without a verifiable complete range")
    start, end, total = map(int, match.groups())
    if start != 0 or end + 1 != total:
        raise IncompleteRepresentationError("HTTP 206 contains only part of the selected representation")


def _decoded_verified_chunks(chunks: Iterable[bytes], headers: dict[str, str],
                             stop_event: threading.Event, *,
                             expected_digest: str = "") -> Iterable[bytes]:
    """Decode every content coding in reverse order; preserve failure evidence."""
    codings = [value.strip().casefold() for value in
               headers.get('content-encoding', 'identity').split(',')]
    # A streaming text acquisition can prove a CDX digest at an intermediate
    # content-decoding boundary. The observer is local to that transfer; media
    # resumes and other callers retain their existing representation semantics.
    from ..downloads.representation import active_layer_proof
    proof = active_layer_proof.get()
    if proof is not None:
        if proof.start(codings, _valid_cdx_digest(expected_digest)):
            chunks = proof.track(chunks, 0)
        else:
            proof = None
    prefix = bytearray()
    received = 0

    def raw_chunks():
        nonlocal received
        for chunk in chunks:
            received += len(chunk)
            if len(prefix) < 4096:
                prefix.extend(chunk[:4096-len(prefix)])
            yield chunk

    try:
        if codings != ['none'] and (len(codings) > 4 or any(coding not in _SUPPORTED_CONTENT_CODINGS for coding in codings)):
            raise IncompleteRepresentationError('unsupported HTTP content encoding chain: ' +
                                                ', '.join(codings)[:200])
        if len(codings) == 1:
            decoded = _decode_single_verified_chunks(raw_chunks(), headers, stop_event,
                                                      expected_digest=expected_digest)
            yield from (proof.track(decoded, 1) if proof is not None else decoded)
        else:
            decoded = raw_chunks()
            for index, coding in enumerate(reversed(codings), 1):
                # Inner lengths describe intermediate bytes, not the HTTP wire.
                decoded = _decode_single_verified_chunks(decoded, {'content-encoding': coding},
                                                         stop_event)
                if proof is not None:
                    decoded = proof.track(decoded, index)
            yield from decoded
            advertised = headers.get('content-length', '')
            if advertised.isdigit() and int(advertised) != received:
                raise IncompleteRepresentationError(
                    f'HTTP Content-Length mismatch: received {received}, expected {advertised}')
        if proof is not None:
            proof.complete()
    except Exception as exc:
        if not isinstance(exc, Stopped):
            exc.representation_diagnostic = {
                'raw_bytes_received': received,
                'raw_prefix_base64': base64.b64encode(prefix).decode('ascii'),
                'expected_cdx_digest': str(expected_digest)[:100],
                'actual_candidate_digest': getattr(exc, 'actual_digest', ''),
            }
        raise


def _decode_single_verified_chunks(chunks: Iterable[bytes], headers: dict[str, str],
                                   stop_event: threading.Event, *,
                                   expected_digest: str = "") -> Iterable[bytes]:
    """Bounded raw-wire decoder with framing and compression verification.

    Libraries' convenience decoded iterators may accept an incomplete gzip
    stream with a valid HTTP Content-Length. Decode raw chunks ourselves so
    every backend uses the same framing requirements, including multiple
    concatenated gzip members. Ordinary identity bodies take the fast path.
    """
    encoding = headers.get("content-encoding", "identity").split(",", 1)[0].strip().casefold()
    nonstandard_identity = encoding == "none"
    if not nonstandard_identity and encoding not in _SUPPORTED_CONTENT_CODINGS:
        raise IncompleteRepresentationError(f"unsupported HTTP content encoding: {encoding}")
    repair_digest = ""
    repair_hash = None
    if nonstandard_identity:
        repair_digest = _valid_cdx_digest(expected_digest)
        if not repair_digest:
            raise ContentEncodingMismatch("none content encoding has no comparable capture digest for recovery")
        repair_hash = hashlib.sha1()
        encoding = "identity"
    elif encoding in {"gzip", "x-gzip"}:
        iterator = iter(chunks)
        prefix = bytearray()
        while len(prefix) < 2:
            if stop_event.is_set():
                raise Stopped
            try:
                prefix.extend(next(iterator))
            except StopIteration:
                break
        chunks = itertools.chain((bytes(prefix),), iterator)
        if prefix and not prefix.startswith(b"\x1f\x8b"):
            repair_digest = _valid_cdx_digest(expected_digest)
            if not repair_digest:
                raise ContentEncodingMismatch("gzip header contradicts payload; no comparable capture digest for recovery")
            # Never guess from HTML appearance. The complete candidate must
            # match this capture's CDX payload digest before it can publish.
            repair_hash = hashlib.sha1()
            encoding = "identity"
    advertised = headers.get("content-length", "")
    expected_wire = int(advertised) if advertised.isdigit() else None
    received_wire = 0
    framing_error = None
    if encoding in {"", "identity"}:
        try:
            for chunk in chunks:
                if stop_event.is_set():
                    raise Stopped
                received_wire += len(chunk)
                if repair_hash is not None:
                    repair_hash.update(chunk)
                yield chunk
        except Exception as exc:
            if (repair_hash is None or nonstandard_identity
                    or not isinstance(normalize_transport_error(exc), IncompleteRepresentationError)):
                raise
            framing_error = exc
    elif encoding == "br":
        if brotli is None:
            raise IncompleteRepresentationError("Brotli decoder unavailable; update Archive Scout's runtime dependencies")
        decoder = brotli.Decompressor()
        try:
            for chunk in chunks:
                if not chunk:
                    continue
                if stop_event.is_set():
                    raise Stopped
                received_wire += len(chunk)
                if decoder.is_finished():
                    raise IncompleteRepresentationError("unexpected bytes after Brotli stream")
                expanded = decoder.process(chunk, output_buffer_limit=4 * 1024)
                while expanded:
                    yield expanded
                    if stop_event.is_set():
                        raise Stopped
                    if decoder.is_finished():
                        break
                    expanded = decoder.process(b"", output_buffer_limit=4 * 1024)
        except brotli.error as exc:
            raise IncompleteRepresentationError(f"invalid Brotli stream: {exc}") from exc
        if not decoder.is_finished():
            raise IncompleteRepresentationError("incomplete Brotli stream; end marker missing")
    else:
        gzip_mode = encoding in {"gzip", "x-gzip"}
        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS if gzip_mode else zlib.MAX_WBITS)
        started = False
        for chunk in chunks:
            if stop_event.is_set():
                raise Stopped
            received_wire += len(chunk)
            pending = chunk
            while pending:
                started = True
                try:
                    expanded = decoder.decompress(pending, 64 * 1024)
                except zlib.error as exc:
                    raise IncompleteRepresentationError(f"invalid {encoding} stream: {exc}") from exc
                if expanded:
                    yield expanded
                if decoder.eof:
                    pending = decoder.unused_data
                    if pending:
                        if not gzip_mode:
                            raise IncompleteRepresentationError("unexpected bytes after deflate stream")
                        decoder = zlib.decompressobj(16 + zlib.MAX_WBITS)
                    continue
                pending = decoder.unconsumed_tail
        if not started or not decoder.eof:
            raise IncompleteRepresentationError(f"incomplete {encoding} stream; end marker or checksum missing")
    if stop_event.is_set():
        raise Stopped
    if (repair_hash is None or nonstandard_identity) and expected_wire is not None and expected_wire != received_wire:
        raise IncompleteRepresentationError(
            f"HTTP Content-Length mismatch: received {received_wire}, expected {expected_wire}")
    if repair_hash is not None:
        actual = base64.b32encode(repair_hash.digest()).decode("ascii").rstrip("=")
        if actual != repair_digest:
            error = PayloadDigestMismatch("encoding-header recovery failed the selected capture's CDX digest")
            error.actual_digest = actual
            raise error
        repair_reason = "none content encoding" if nonstandard_identity else "gzip header mismatch"
        headers["x-archive-scout-encoding-recovery"] = f"{repair_reason}; CDX SHA-1 verified: {actual}"
        if framing_error is not None or (expected_wire is not None and expected_wire != received_wire):
            headers["x-archive-scout-encoding-recovery"] += (
                f"; replay framing contradicted verified payload ({received_wire} bytes, advertised {advertised or 'chunked'})")


def _partial_metadata_path(destination: Path) -> Path:
    return destination.with_name(destination.name + ".resume.json")


def _valid_cdx_digest(value: str) -> str:
    value = str(value or "").upper().removeprefix("SHA1:").rstrip("=")
    return value if re.fullmatch(r"[A-Z2-7]{32}", value) else ""


def _file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        while chunk := stream.read(1024 * 1024):
            digest.update(chunk)
    return digest.hexdigest()


def _save_partial_metadata(destination: Path, url: str, final_url: str,
                           headers: dict, expected_total: int) -> None:
    """Commit a resumable prefix record after a failed full transfer only."""
    size = destination.stat().st_size if destination.exists() else 0
    encoding = str(headers.get("content-encoding", "identity")).casefold()
    if not (0 < size < expected_total and final_url == url
            and encoding in {"", "identity"}):
        destination.unlink(missing_ok=True)
        return
    metadata = {
        "url": url, "final_url": final_url, "size": size, "total": expected_total,
        "etag": str(headers.get("etag") or ""),
        "last_modified": str(headers.get("last-modified") or ""),
        "sha256": _file_sha256(destination),
    }
    metadata_path = _partial_metadata_path(destination)
    staging = metadata_path.with_name(metadata_path.name + ".tmp")
    try:
        staging.write_text(json.dumps(metadata, separators=(",", ":")), encoding="utf-8")
        os.replace(staging, metadata_path)
    finally:
        staging.unlink(missing_ok=True)


def _discard_partial(destination: Path) -> None:
    destination.unlink(missing_ok=True)
    _partial_metadata_path(destination).unlink(missing_ok=True)


def _resume_partial_httpx(backend, url: str, headers: dict, destination: Path,
                          max_bytes: int, stop_event: threading.Event,
                          expected_digest: str = "") -> TransportFileResponse | None:
    """Failure-only Range continuation. Never append if the identity is uncertain.

    Return None to start a fresh full request. Preserve the prefix on temporary
    transfer failures. All accepted 206 bodies match the saved offset and total.
    """
    meta_path = _partial_metadata_path(destination)
    if not meta_path.is_file() or not destination.is_file():
        return None
    try:
        meta = json.loads(meta_path.read_text(encoding="utf-8"))
        size = destination.stat().st_size
        total = int(meta["total"])
        if (meta["url"] != url or meta["final_url"] != url or
                size != int(meta["size"]) or not 0 < size < total <= max_bytes or
                _file_sha256(destination) != meta["sha256"]):
            _discard_partial(destination)
            return None
    except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError):
        _discard_partial(destination)
        return None
    digest_expected = _valid_cdx_digest(expected_digest)
    etag = str(meta.get("etag") or "")
    strong_etag = etag if etag and not etag.startswith("W/") else ""
    if not strong_etag and not digest_expected:
        # No reliable identity validator; repeating a complete request is safer.
        _discard_partial(destination)
        return None
    request_headers = dict(headers)
    request_headers["Range"] = f"bytes={size}-"
    request_headers["Accept-Encoding"] = "identity"
    if strong_etag:
        request_headers["If-Range"] = strong_etag
    started = time.monotonic()
    _backend_attempted(url)
    with backend.client.stream("GET", url, headers=request_headers, follow_redirects=False) as response:
        status = int(response.status_code)
        _backend_response_headers(status, response.headers)
        if status != 206:
            if status in {429, 503}:
                raise RuntimeError(f"Range recovery returned HTTP {status}; prefix preserved")
            _discard_partial(destination)
            if status != 200 or str(response.url) != url:
                return None
            # Some Wayback replay endpoints ignore Range and send the entire
            # representation. Consume that same 200 response as a clean full
            # download rather than immediately issuing another GET.
            full_headers = _copy_headers(response.headers.items())
            announced = full_headers.get("content-length", "")
            if announced.isdigit() and int(announced) > max_bytes:
                raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
            try:
                written, sha256, preview = _write_limited(
                    response.iter_bytes(64 * 1024), destination, max_bytes, stop_event,
                    preserve_on_stream_error=True,
                )
            except (Stopped, httpx.HTTPError, TimeoutError, OSError):
                if announced.isdigit() and int(announced) <= max_bytes:
                    _save_partial_metadata(destination, url, url, full_headers, int(announced))
                else:
                    _discard_partial(destination)
                raise
            return TransportFileResponse(
                status=200, headers=full_headers, final_url=url, path=destination,
                bytes_written=written, content_hash=sha256, preview=preview,
                backend="httpx-full-range-ignored", elapsed=time.monotonic() - started,
            )
        fields = _copy_headers(response.headers.items())
        match = re.fullmatch(r"bytes (\d+)-(\d+)/(\d+)", fields.get("content-range", "").strip())
        if (not match or fields.get("content-encoding", "identity").casefold() not in {"", "identity"}
                or str(response.url) != url):
            _discard_partial(destination)
            return None
        start, end, length = map(int, match.groups())
        if start != size or end + 1 != length or length != total:
            _discard_partial(destination)
            return None
        new_etag = fields.get("etag", "")
        if strong_etag and new_etag and new_etag != strong_etag:
            _discard_partial(destination)
            return None
        # Derive the complete-file digests on this exceptional path only.
        sha256 = hashlib.sha256()
        sha1 = hashlib.sha1()
        preview = bytearray()
        with destination.open("rb") as stream:
            while chunk := stream.read(1024 * 1024):
                sha256.update(chunk)
                sha1.update(chunk)
                if len(preview) < 20_000:
                    preview.extend(chunk[:20_000 - len(preview)])
        written = size
        try:
            with destination.open("ab") as stream:
                for chunk in response.iter_bytes(1024 * 1024):
                    if stop_event.is_set():
                        raise Stopped
                    written += len(chunk)
                    if written > total:
                        raise ValueError("Range body exceeds the advertised total")
                    stream.write(chunk)
                    sha256.update(chunk)
                    sha1.update(chunk)
                    if len(preview) < 20_000:
                        preview.extend(chunk[:20_000 - len(preview)])
        except (Stopped, httpx.HTTPError, TimeoutError, OSError):
            # The last bytes came from a validated range of this exact body.
            # Persist the newly accumulated prefix for a later retry.
            _save_partial_metadata(destination, url, url, fields, total)
            raise
        if written != total:
            _save_partial_metadata(destination, url, url, fields, total)
            raise httpx.RemoteProtocolError("Incomplete 206 response; prefix preserved")
        if digest_expected and base64.b32encode(sha1.digest()).decode("ascii").rstrip("=") != digest_expected:
            _discard_partial(destination)
            raise ValueError("Range-completed media disagrees with indexed CDX digest; never publish")
        meta_path.unlink(missing_ok=True)
        return TransportFileResponse(
            status=200, headers=fields, final_url=url, path=destination,
            bytes_written=written, content_hash=sha256.hexdigest(),
            preview=bytes(preview), backend="httpx-range", elapsed=time.monotonic() - started,
        )


def _copy_headers(items: Iterable[tuple[object, object]]) -> dict[str, str]:
    headers: dict[str, str] = {}
    for raw_key, raw_value in items:
        key = str(raw_key)
        value = str(raw_value)
        headers[key] = value
        headers[key.casefold()] = value
    return headers


@dataclass(slots=True)
class _BackendControls:
    pacer: object
    permit_checker: Callable[[], bool] | None
    on_headers: Callable[[], None] | None
    response_callback: Callable[[int], None] | None = None
    response_status: int | None = None
    capture_diagnostics: bool = False
    diagnostic_url: str = ""
    diagnostic_status: int | None = None
    dial_target: tuple[str, int] | None = None
    connected_peer: tuple[str, int] | None = None
    request_callback: Callable[[], None] | None = None
    headers_callback: Callable[[int], None] | None = None
    request_calls: int = 0
    headers_received: int = 0
    before_request: Callable[[str], None] | None = None
    response_headers_callback: Callable[[int, dict], None] | None = None
    connection_callback: Callable[[str, int], None] | None = None
    call_serial: int = 0
    call_started: float = 0.0
    call_has_headers: bool = False
    call_connection_observed: bool = False
    response_fields: dict | None = None


_backend_controls: ContextVar[_BackendControls | None] = ContextVar("backend_controls", default=None)
_physical_call_serial = itertools.count(1)


def _connection_observation(event: str, amount: int = 1) -> None:
    controls = _backend_controls.get()
    if controls is not None and controls.connection_callback is not None:
        controls.connection_callback(event, amount)


# Only active text replay turns; CDX and media behavior remain unchanged.
REPLAY_DRAIN_BYTES = 16 * 1024
REPLAY_DRAIN_SECONDS = 0.20
_cleanup_deadline: ContextVar[float | None] = ContextVar("cleanup_deadline", default=None)


@dataclass(slots=True)
class _CleanupBudget:
    stop_event: threading.Event
    remaining: int = REPLAY_DRAIN_BYTES


_cleanup_budget: ContextVar[_CleanupBudget | None] = ContextVar("cleanup_budget", default=None)


def _cleanup_read_limit(size):
    budget = _cleanup_budget.get()
    if budget is not None:
        if budget.stop_event.is_set() or budget.remaining <= 0:
            raise TimeoutError("bounded response cleanup cancelled or exhausted")
        return min(size, budget.remaining)
    return size


def _cleanup_read_observed(count):
    budget = _cleanup_budget.get()
    if budget is not None:
        budget.remaining -= count


def _read_timeout():
    remaining = replay_timeout()
    end = _cleanup_deadline.get()
    if end is not None:
        cleanup = _cleanup_budget.get()
        if cleanup is not None and cleanup.stop_event.is_set():
            raise TimeoutError("bounded response cleanup cancelled")
        budget = end - time.monotonic()
        if budget <= 0:
            raise TimeoutError("bounded response cleanup expired")
        return budget if remaining is None else min(remaining, budget)
    return remaining


def _drain_replay_response(response, stop_event, *, httpx_backend):
    """Bounded raw drain, including small chunked 429/503 control bodies.

    The header callback applies controls first. The deadline is enforced
    at every underlying read, including chunk framing and trickling data,
    rather than restarted for each chunk. Ineligible/incomplete bodies close.
    """
    if (replay_turn.get() is None or stop_event.is_set()
            or os.environ.get("ARCHIVE_SCOUT_DRAIN_REPLAY", "1") == "0"):
        return False
    fields = response.headers
    length = str(fields.get("Content-Length", ""))
    encoding = str(fields.get("Transfer-Encoding", "")).strip().casefold()
    status = getattr(response, "status_code", getattr(response, "status", None))
    chunked = (not length and encoding == "chunked" and status in {429, 503}
               and os.environ.get("ARCHIVE_SCOUT_DRAIN_CHUNKED", "1") != "0")
    if (not chunked and (not length.isascii() or not length.isdecimal() or len(length) > 8
            or int(length) > REPLAY_DRAIN_BYTES or encoding)
            or "close" in {v.strip().casefold() for v in str(fields.get("Connection", "")).split(",")}):
        _connection_observation("drain_skipped")
        return False
    expected = None if chunked else int(length)
    if chunked:
        _connection_observation("drain_chunked_attempts")
    started = time.monotonic()
    token = _cleanup_deadline.set(started + REPLAY_DRAIN_SECONDS)
    budget_token = _cleanup_budget.set(_CleanupBudget(stop_event))
    total = 0
    _connection_observation("drain_attempts")
    try:
        # Socket reads also have a raw-byte budget (including chunk framing).
        # A library may already have buffered bytes while reading headers;
        # count every yielded body byte and never retain the body here.
        chunks = (response.iter_raw() if httpx_backend else
                  iter(lambda: response.read1(max(1, REPLAY_DRAIN_BYTES-total+1),
                                              decode_content=False), b""))
        for chunk in chunks:
            total += len(chunk)
            if total > (REPLAY_DRAIN_BYTES if expected is None else expected) or stop_event.is_set():
                return False
            _read_timeout()
        _read_timeout()
        if expected is not None and total != expected:
            return False
        _connection_observation("drain_completed")
        return True
    except Exception:
        return False
    finally:
        _cleanup_budget.reset(budget_token)
        _cleanup_deadline.reset(token)
        _connection_observation("drain_bytes", total)
        _connection_observation("drain_elapsed_ms", int((time.monotonic()-started)*1000))


@dataclass(slots=True)
class _ConnectionUse:
    """State belongs to a live connection, never an unbounded socket registry."""
    last_call_serial: int = 0
    used: bool = False


def _backend_connection_used(state: _ConnectionUse) -> None:
    controls = _backend_controls.get()
    if controls is None or not controls.call_serial:
        return
    controls.call_connection_observed = True
    if state.last_call_serial == controls.call_serial:
        return
    _connection_observation('connection_uses')
    _connection_observation('reused_connection_uses' if state.used else 'new_connection_uses')
    state.last_call_serial = controls.call_serial
    state.used = True


def _backend_attempted(url: str) -> None:
    controls = _backend_controls.get()
    if controls is not None:
        if controls.before_request is not None:
            controls.before_request(url)
        controls.call_serial = next(_physical_call_serial)
        controls.call_started = time.monotonic()
        controls.call_has_headers = False
        controls.call_connection_observed = False
        controls.response_fields = None
        controls.response_status = None
        _connection_observation('request_calls')
        controls.request_calls += 1
        if controls.request_callback is not None:
            controls.request_callback()
        active_turn = replay_turn.get()
        if active_turn is not None:
            active_turn.physical_request_calls += 1
        controls.diagnostic_url = url
        controls.diagnostic_status = None
        controls.dial_target = None
        controls.connected_peer = None


def _backend_peer(get_address) -> None:
    controls = _backend_controls.get()
    if controls is None or controls.diagnostic_url == '':
        return
    try:
        address = get_address()
        if isinstance(address, tuple) and len(address) >= 2 and type(address[1]) is int:
            controls.connected_peer = (str(address[0]), address[1])
    except Exception:
        pass


def _managed_redirects() -> bool:
    controls = _backend_controls.get()
    # Every physical hop needs its own observation and permit recheck, even
    # when the caller has configured zero pacing delay.
    return controls is not None


def _backend_response_headers(status: int, fields) -> None:
    controls = _backend_controls.get()
    if controls is not None:
        controls.response_fields = {
            str(key).lower(): str(value)[:500] for key, value in fields.items()
            if str(key).lower() in {'retry-after', 'connection', 'keep-alive'}
        }
    _backend_received_headers(status)


def _backend_received_headers(status: int) -> None:
    controls = _backend_controls.get()
    if controls is None or not 200 <= status <= 599 or controls.call_has_headers:
        return
    controls.call_has_headers = True
    controls.response_status = status
    fields = controls.response_fields or {}
    _connection_observation('header_latency_ms', int((time.monotonic()-controls.call_started)*1000))
    _connection_observation('response_headers')
    _connection_observation('headers_' + str(status))
    if not controls.call_connection_observed:
        _connection_observation('connection_use_unobserved_headers')
    connection = {value.strip().casefold() for value in fields.get('connection', '').split(',')}
    if 'close' in connection:
        _connection_observation('headers_connection_close')
    if 'keep-alive' in connection:
        _connection_observation('headers_connection_keep_alive')
    if 'keep-alive' in fields:
        _connection_observation('headers_keep_alive_present')
    controls.headers_received += 1
    active_turn = replay_turn.get()
    if active_turn is not None:
        active_turn.response_headers_received += 1
    if controls.capture_diagnostics:
        controls.diagnostic_status = status
    # Record the physical fact even if a control callback fails. Apply the
    # actual service restriction before health votes or recovery releases can
    # authorize another request. Keep the legacy status-only callback.
    if controls.response_headers_callback is not None:
        controls.response_headers_callback(status, fields)
    if controls.response_callback is not None:
        controls.response_callback(status)
    if controls.headers_callback is not None:
        controls.headers_callback(status)
    if controls.on_headers is not None:
        controls.on_headers()
        controls.on_headers = None


def _response_error(exc):
    normalized = normalize_transport_error(exc)
    controls = _backend_controls.get()
    if controls is not None and controls.response_status is not None:
        normalized.response_started = True
        if not hasattr(normalized, 'transfer_diagnostic'):
            normalized.transfer_diagnostic = next((error.transfer_diagnostic for error in exception_chain(exc)
                if hasattr(error, 'transfer_diagnostic')), {'response_status': controls.response_status})
    return normalized


def _pace_redirect_hop(stop_event: threading.Event) -> None:
    controls = _backend_controls.get()
    if controls is not None:
        if controls.pacer is not None:
            controls.pacer.wait(stop_event)
        if controls.permit_checker is not None and not controls.permit_checker():
            raise PermitRevoked("host permit expired before a redirected physical request")
    if stop_event.is_set():
        raise Stopped
    if controls is not None:
        controls.response_status = None


class _TimedNetworkStream:
    def __init__(self, stream, connection_use=None):
        self.stream = stream
        self.connection_use = connection_use or _ConnectionUse()

    def read(self, max_bytes, timeout=None):
        remaining = _read_timeout()
        deadline_limited = remaining is not None and (timeout is None or remaining <= timeout)
        try:
            data = self.stream.read(_cleanup_read_limit(max_bytes),
                                    timeout=remaining if deadline_limited else timeout)
            _cleanup_read_observed(len(data))
            return data
        except HttpcoreReadTimeout as exc:
            if deadline_limited:
                raise ReplayTurnExpired("text replay exceeded its active deadline; capture remains retryable") from exc
            raise

    def write(self, buffer, timeout=None):
        _backend_connection_used(self.connection_use)
        self.stream.write(buffer, timeout=replay_timeout(timeout))

    def start_tls(self, ssl_context, server_hostname=None, timeout=None):
        return _TimedNetworkStream(self.stream.start_tls(
            ssl_context, server_hostname, timeout=replay_timeout(timeout)), self.connection_use)

    def get_extra_info(self, info):
        return self.stream.get_extra_info(info)

    def close(self):
        self.stream.close()


class _TimedNetworkBackend:
    def __init__(self, backend):
        self.backend = backend

    def connect_tcp(self, host, port, timeout=None, local_address=None, socket_options=None):
        controls = _backend_controls.get()
        if controls is not None:
            controls.dial_target = (host.decode('ascii', 'replace') if isinstance(host, bytes) else str(host), port)
        _connection_observation('tcp_connect_attempts')
        started = time.monotonic()
        try:
            stream = self.backend.connect_tcp(host, port, timeout=replay_timeout(timeout),
                                              local_address=local_address, socket_options=socket_options)
        except BaseException:
            _connection_observation('tcp_connect_failed_elapsed_ms', int((time.monotonic()-started)*1000))
            raise
        finally:
            _connection_observation('tcp_connect_elapsed_ms', int((time.monotonic()-started)*1000))
        _connection_observation('tcp_connect_succeeded')
        return _TimedNetworkStream(stream)

    def connect_unix_socket(self, path, timeout=None, socket_options=None):
        stream = self.backend.connect_unix_socket(path, timeout=replay_timeout(timeout),
                                                  socket_options=socket_options)
        return _TimedNetworkStream(stream)

    def sleep(self, seconds):
        self.backend.sleep(replay_timeout(seconds))


class HttpxBackend:
    name = "httpx"

    def __init__(self, pool_size: int, connect_timeout: float, read_timeout: float, trust_env: bool = True) -> None:
        self.connect_timeout = max(1.0, float(connect_timeout))
        self.read_timeout = max(1.0, float(read_timeout))
        self.client = httpx.Client(
            verify=_ssl_context(),
            follow_redirects=True,
            max_redirects=10,
            trust_env=bool(trust_env),
            http2=False,
            limits=httpx.Limits(
                max_connections=max(2, int(pool_size)),
                max_keepalive_connections=max(1, int(pool_size)),
                keepalive_expiry=90.0,
            ),
            timeout=httpx.Timeout(
                connect=self.connect_timeout,
                read=self.read_timeout,
                write=self.connect_timeout,
                pool=max(5.0, self.connect_timeout),
            ),
        )

        # HTTPX builds direct and proxy HTTPcore pools itself. Decorate their
        # sync streams before use so pooled sockets use the current replay's
        # deadline on each read, including split headers and chunk framing.
        for transport in {self.client._transport, *self.client._mounts.values()}:
            pool = getattr(transport, "_pool", None)
            network = getattr(pool, "_network_backend", None)
            if network is not None:
                pool._network_backend = _TimedNetworkBackend(network)

    def close(self) -> None:
        self.client.close()

    def request(
        self,
        url: str,
        headers: dict[str, str],
        max_bytes: int,
        stop_event: threading.Event,
        redirect_validator: Callable[[str, str], None] | None = None,
        deadline: float | None = None,
    ) -> TransportResponse:
        ensure_frozen_bundle_available()
        started = time.monotonic()
        current_url = url
        for _ in range(11):
            options = {"follow_redirects": False} if (redirect_validator is not None or _managed_redirects()) else {}
            remaining = _deadline_remaining(deadline)
            if remaining is not None:
                options['timeout'] = httpx.Timeout(min(self.read_timeout, remaining),
                    connect=min(self.connect_timeout, remaining))
            _backend_attempted(current_url)
            with self.client.stream("GET", current_url, headers=headers, **options) as response:
                stream = getattr(response, 'extensions', {}).get('network_stream')
                if stream is not None:
                    _backend_peer(lambda: stream.get_extra_info('server_addr'))
                _backend_response_headers(int(response.status_code), response.headers)
                location = response.headers.get("Location")
                if response.status_code in {301,302,303,307,308} and not location and redirect_validator:
                    redirect_validator(current_url, current_url)
                    raise IncompleteRepresentationError("redirect response has no Location header")
                if response.status_code in {301, 302, 303, 307, 308} and location and (
                    redirect_validator is not None or _managed_redirects()
                ):
                    destination = urllib.parse.urljoin(current_url, location)
                    try:
                        if redirect_validator is not None:
                            redirect_validator(current_url, destination)
                    finally:
                        _drain_replay_response(response, stop_event, httpx_backend=True)
                        response.close()
                    _pace_redirect_hop(stop_event)
                    current_url = destination
                    continue
                if response.status_code in {429, 503}:
                    _drain_replay_response(response, stop_event, httpx_backend=True)
                    return TransportResponse(int(response.status_code),
                        _copy_headers(response.headers.items()), str(response.url), b"",
                        self.name, time.monotonic()-started)
                announced = response.headers.get("Content-Length")
                if announced and announced.isdigit() and int(announced) > max_bytes:
                    raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
                data = _read_limited(response.iter_bytes() if deadline is not None else response.iter_bytes(1024 * 1024),
                                     max_bytes, stop_event, deadline)
                return TransportResponse(
                    status=int(response.status_code), headers=_copy_headers(response.headers.items()),
                    final_url=str(response.url), data=data, backend=self.name,
                    elapsed=time.monotonic() - started,
                )
        raise RuntimeError(f"too many redirects: {url}")



    def download(
        self,
        url: str,
        headers: dict[str, str],
        destination: Path,
        max_bytes: int,
        stop_event: threading.Event,
        *,
        retain_partial: bool = False,
        expected_digest: str = "",
        redirect_validator: Callable[[str, str], None] | None = None,
        _redirect_depth: int = 0,
    ) -> TransportFileResponse:
        ensure_frozen_bundle_available()
        if retain_partial and destination.exists() and _partial_metadata_path(destination).exists():
            controls = _backend_controls.get()
            calls_before = controls.request_calls if controls is not None else 0
            resumed = _resume_partial_httpx(
                self, url, headers, destination, max_bytes, stop_event, expected_digest
            )
            if resumed is not None:
                return resumed
            if controls is not None and controls.request_calls > calls_before:
                _pace_redirect_hop(stop_event)
        started = time.monotonic()
        # Range requires byte-identity: never retain compressed representations.
        request_headers = dict(headers)
        if retain_partial:
            request_headers["Accept-Encoding"] = "identity"
        if _redirect_depth > 10:
            raise RuntimeError(f"too many redirects: {url}")
        options = {"follow_redirects": False} if redirect_validator or _managed_redirects() else {}
        if replay_turn.get() is not None:
            options["timeout"] = httpx.Timeout(
                connect=replay_timeout(self.connect_timeout), read=replay_timeout(self.read_timeout),
                write=replay_timeout(self.connect_timeout), pool=replay_timeout(max(5.0, self.connect_timeout)))
        _backend_attempted(url)
        with self.client.stream("GET", url, headers=request_headers, **options) as response:
            stream = getattr(response, 'extensions', {}).get('network_stream')
            if stream is not None:
                _backend_peer(lambda: stream.get_extra_info('server_addr'))
            _backend_response_headers(int(response.status_code), response.headers)
            if (redirect_validator or _managed_redirects()) and int(response.status_code) in {301,302,303,307,308}:
                location = response.headers.get("location")
                if not location:
                    if redirect_validator:
                        redirect_validator(url, url)
                    raise IncompleteRepresentationError("redirect response has no Location header")
                if location:
                    next_url = urllib.parse.urljoin(url, location)
                    try:
                        if redirect_validator is not None:
                            redirect_validator(url, next_url)
                    finally:
                        _drain_replay_response(response, stop_event, httpx_backend=True)
                        response.close()
                    _pace_redirect_hop(stop_event)
                    return self.download(next_url, headers, destination, max_bytes, stop_event,
                        retain_partial=False, expected_digest="", redirect_validator=redirect_validator,
                        _redirect_depth=_redirect_depth+1)
            fields = _copy_headers(response.headers.items())
            if not retain_partial:
                _check_full_range(int(response.status_code), fields)
            # Error bodies need not be decoded before the 429/503 gate observes
            # their status. Do not turn a malformed error page into a cooldown.
            if int(response.status_code) in {429, 503}:
                _drain_replay_response(response, stop_event, httpx_backend=True)
                destination.unlink(missing_ok=True)
                return TransportFileResponse(int(response.status_code), fields,
                    str(response.url), destination, 0, hashlib.sha256(b"").hexdigest(),
                    b"", self.name, time.monotonic()-started)
            announced = response.headers.get("Content-Length")
            if announced and announced.isdigit() and int(announced) > max_bytes:
                raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
            try:
                raw_chunks = response.iter_raw() if not retain_partial else response.iter_bytes(64 * 1024)
                verified_chunks = (_decoded_verified_chunks(raw_chunks, fields, stop_event, expected_digest=expected_digest)
                                   if not retain_partial else raw_chunks)
                candidate = hashlib.sha1() if _valid_cdx_digest(expected_digest) else None
                total, content_hash, preview = _write_limited(
                    verified_chunks,
                    destination, max_bytes, stop_event,
                    preserve_on_stream_error=retain_partial,
                    candidate_hash=candidate,
                    response_metadata=response_diagnostic(response.status_code, fields, str(response.url)),
                )
            except (Stopped, httpx.HTTPError, OSError, TimeoutError):
                announced = response.headers.get("Content-Length", "")
                if (retain_partial and int(response.status_code) == 200 and
                        announced.isdigit() and int(announced) <= max_bytes):
                    _save_partial_metadata(destination, url, str(response.url),
                                           _copy_headers(response.headers.items()), int(announced))
                else:
                    _discard_partial(destination)
                raise
            return TransportFileResponse(
                status=int(response.status_code),
                headers=fields,
                final_url=str(response.url),
                path=destination,
                bytes_written=total,
                content_hash=content_hash,
                candidate_digest=base64.b32encode(candidate.digest()).decode('ascii') if candidate is not None else '',
                preview=preview,
                backend=self.name,
                elapsed=time.monotonic() - started,
            )


class _TimedSocketFile(io.RawIOBase):
    def __init__(self, sock):
        self.socket = sock
        self.timeout = sock.gettimeout()
        self.raw = sock.makefile("rb", buffering=0)

    def readable(self):
        return True

    def readinto(self, buffer):
        remaining = _read_timeout()
        deadline_limited = remaining is not None and (self.timeout is None or remaining <= self.timeout)
        self.socket.settimeout(remaining if deadline_limited else self.timeout)
        try:
            if _cleanup_budget.get() is not None:
                buffer = memoryview(buffer)[:_cleanup_read_limit(len(buffer))]
            count = self.raw.readinto(buffer)
            _cleanup_read_observed(count or 0)
            return count
        except TimeoutError as exc:
            if deadline_limited:
                raise ReplayTurnExpired("text replay exceeded its active deadline; capture remains retryable") from exc
            raise

    def close(self):
        try:
            self.raw.close()
        finally:
            super().close()


class _TimedResponseSocket:
    def __init__(self, sock):
        self.socket = sock

    def makefile(self, mode):
        return io.BufferedReader(_TimedSocketFile(self.socket))


class _TimedUrllib3Response(http.client.HTTPResponse):
    def __init__(self, sock, *args, **kwargs):
        if replay_turn.get() is not None:
            sock = _TimedResponseSocket(sock)
        super().__init__(sock, *args, **kwargs)


def _timed_urllib3_pools(manager):
    # Use an instance-local mapping. Default, HTTP-proxy and SOCKS
    # managers keep their own connection classes and TLS behavior.
    pools = {}
    for scheme, pool in manager.pool_classes_by_scheme.items():
        base_connection = pool.ConnectionCls

        def _new_conn(self, _base=base_connection._new_conn):
            controls = _backend_controls.get()
            if controls is not None:
                controls.dial_target = (str(self.host), self.port)
            _connection_observation('tcp_connect_attempts')
            started = time.monotonic()
            try:
                sock = _base(self)
            except BaseException:
                _connection_observation('tcp_connect_failed_elapsed_ms', int((time.monotonic()-started)*1000))
                raise
            finally:
                _connection_observation('tcp_connect_elapsed_ms', int((time.monotonic()-started)*1000))
            _connection_observation('tcp_connect_succeeded')
            self._scout_connection_use = _ConnectionUse()
            return sock

        def request(self, *args, _base=base_connection.request, **kwargs):
            state = getattr(self, '_scout_connection_use', None)
            if self.sock is not None and state is not None:
                _backend_connection_used(state)
            try:
                return _base(self, *args, **kwargs)
            finally:
                state = getattr(self, '_scout_connection_use', None)
                if self.sock is not None and state is not None:
                    _backend_connection_used(state)

        connection = type("Timed" + pool.ConnectionCls.__name__, (pool.ConnectionCls,),
                          {"response_class": _TimedUrllib3Response,
                           "_new_conn": _new_conn, "request": request})
        pools[scheme] = type("Timed" + pool.__name__, (pool,), {"ConnectionCls": connection})
    manager.pool_classes_by_scheme = pools
    return manager


class Urllib3Backend:
    name = "urllib3"

    def __init__(self, pool_size: int, connect_timeout: float, read_timeout: float,
                 trust_env: bool = True) -> None:
        self.connect_timeout = max(1.0, float(connect_timeout))
        self.read_timeout = max(1.0, float(read_timeout))
        self.timeout = urllib3.Timeout(connect=max(1.0, connect_timeout), read=max(1.0, read_timeout))
        self.trust_env = bool(trust_env)
        self.pool_size = max(2, int(pool_size))
        self.pool_timeout = max(5.0, self.connect_timeout)
        self.pool = _timed_urllib3_pools(urllib3.PoolManager(
            num_pools=4, maxsize=self.pool_size, block=True,
            ssl_context=_ssl_context(), retries=False,
        ))
        self.proxy_pools: dict[str, object] = {}
        self.proxy_lock = threading.Lock()

    def _pool_for(self, url: str):
        if not self.trust_env:
            return self.pool
        parsed = urllib.parse.urlsplit(url)
        if parsed.hostname and urllib.request.proxy_bypass(parsed.hostname):
            return self.pool
        proxy = urllib.request.getproxies().get(parsed.scheme)
        if not proxy:
            return self.pool
        # Proxy clients are created lazily and reused; credentials are never
        # included in diagnostics. SOCKS without support must fail closed.
        with self.proxy_lock:
            if proxy not in self.proxy_pools:
                if proxy.lower().startswith(("socks4://", "socks5://", "socks5h://")):
                    from urllib3.contrib.socks import SOCKSProxyManager
                    pool = SOCKSProxyManager(proxy, num_pools=4,
                        maxsize=self.pool_size, block=True, retries=False)
                else:
                    pool = urllib3.ProxyManager(proxy, num_pools=4,
                        maxsize=self.pool_size, block=True, retries=False)
                self.proxy_pools[proxy] = _timed_urllib3_pools(pool)
            return self.proxy_pools[proxy]

    def close(self) -> None:
        self.pool.clear()
        for pool in self.proxy_pools.values():
            pool.clear()

    @staticmethod
    def _discard(response, *, complete=False) -> None:
        if response is None:
            return
        try:
            if not complete:
                response.close()
            response.release_conn()
        except Exception:
            try:
                response.close()
            except Exception:
                pass

    def request(
        self,
        url: str,
        headers: dict[str, str],
        max_bytes: int,
        stop_event: threading.Event,
        redirect_validator: Callable[[str, str], None] | None = None,
        deadline: float | None = None,
    ) -> TransportResponse:
        ensure_frozen_bundle_available()
        started = time.monotonic()
        current_url = url
        response = None
        try:
            for _ in range(11):
                remaining = _deadline_remaining(deadline)
                _backend_attempted(current_url)
                response = self._pool_for(current_url).request(
                    "GET",
                    current_url,
                    headers=headers,
                    preload_content=False,
                    redirect=False,
                    retries=False,
                    pool_timeout=(self.pool_timeout if remaining is None else min(self.pool_timeout, remaining)),
                    timeout=(self.timeout if remaining is None else urllib3.Timeout(
                        connect=min(self.connect_timeout, remaining), read=min(self.read_timeout, remaining))),
                )
                _backend_peer(lambda: response.connection.sock.getpeername())
                if int(response.status) not in {301, 302, 303, 307, 308}:
                    break
                _backend_response_headers(int(response.status), response.headers)
                location = response.headers.get("Location")
                if not location:
                    if redirect_validator:
                        redirect_validator(current_url, current_url)
                    raise IncompleteRepresentationError("redirect response has no Location header")
                destination = urllib.parse.urljoin(current_url, location)
                try:
                    if redirect_validator is not None:
                        redirect_validator(current_url, destination)
                finally:
                    self._discard(response, complete=_drain_replay_response(response, stop_event, httpx_backend=False))
                    response = None
                _pace_redirect_hop(stop_event)
                current_url = destination
            else:
                raise RuntimeError(f"too many redirects: {url}")

            assert response is not None
            _backend_response_headers(int(response.status), response.headers)
            if int(response.status) in {429, 503}:
                fields = _copy_headers(response.headers.items())
                status = int(response.status)
                self._discard(response, complete=_drain_replay_response(response, stop_event, httpx_backend=False))
                response = None
                return TransportResponse(status, fields, current_url, b"",
                    self.name, time.monotonic()-started)
            announced = response.headers.get("Content-Length")
            if announced and str(announced).isdigit() and int(announced) > max_bytes:
                raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
            chunks = (iter(lambda: response.read1(64 * 1024, decode_content=True), b'')
                      if deadline is not None else response.stream(amt=1024 * 1024, decode_content=True))
            data = _read_limited(chunks, max_bytes, stop_event, deadline)
            result = TransportResponse(
                status=int(response.status),
                headers=_copy_headers(response.headers.items()),
                final_url=current_url,
                data=data,
                backend=self.name,
                elapsed=time.monotonic() - started,
            )
            self._discard(response, complete=True)
            response = None
            return result
        finally:
            if response is not None:
                self._discard(response)



    def _download_chunks(self, response):
        if replay_turn.get() is None:
            yield from response.stream(amt=64 * 1024, decode_content=False)
            return
        while True:
            replay_timeout()
            chunk = response.read1(64 * 1024, decode_content=False)
            if not chunk:
                return
            yield chunk

    def download(
        self,
        url: str,
        headers: dict[str, str],
        destination: Path,
        max_bytes: int,
        stop_event: threading.Event,
        redirect_validator: Callable[[str, str], None] | None = None,
        *, expected_digest: str = "",
    ) -> TransportFileResponse:
        ensure_frozen_bundle_available()
        started = time.monotonic()
        current_url = url
        response = None
        try:
            for _ in range(11):
                _backend_attempted(current_url)
                response = self._pool_for(current_url).request(
                    "GET", current_url, headers=headers, preload_content=False,
                    redirect=False, retries=False,
                    timeout=(self.timeout if replay_turn.get() is None else urllib3.Timeout(
                        connect=replay_timeout(self.connect_timeout), read=replay_timeout(self.read_timeout))),
                    pool_timeout=replay_timeout(self.pool_timeout),
                )
                _backend_peer(lambda: response.connection.sock.getpeername())
                if int(response.status) not in {301, 302, 303, 307, 308}:
                    break
                _backend_response_headers(int(response.status), response.headers)
                location = response.headers.get("Location")
                if not location:
                    if redirect_validator:
                        redirect_validator(current_url, current_url)
                    raise IncompleteRepresentationError("redirect response has no Location header")
                destination_url = urllib.parse.urljoin(current_url, location)
                try:
                    if redirect_validator is not None:
                        redirect_validator(current_url, destination_url)
                finally:
                    self._discard(response, complete=_drain_replay_response(response, stop_event, httpx_backend=False))
                    response = None
                _pace_redirect_hop(stop_event)
                current_url = destination_url
                expected_digest = ""  # source capture evidence does not identify a different replay
            else:
                raise RuntimeError(f"too many redirects: {url}")
            assert response is not None
            _backend_response_headers(int(response.status), response.headers)
            fields = _copy_headers(response.headers.items())
            _check_full_range(int(response.status), fields)
            if int(response.status) in {429, 503}:
                status = int(response.status)
                self._discard(response, complete=_drain_replay_response(response, stop_event, httpx_backend=False))
                response = None
                return TransportFileResponse(status, fields,
                    current_url, destination, 0, hashlib.sha256(b"").hexdigest(),
                    b"", self.name, time.monotonic()-started)
            announced = response.headers.get("Content-Length")
            if announced and str(announced).isdigit() and int(announced) > max_bytes:
                raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
            candidate = hashlib.sha1() if _valid_cdx_digest(expected_digest) else None
            total, content_hash, preview = _write_limited(
                _decoded_verified_chunks(self._download_chunks(response),
                                         fields, stop_event, expected_digest=expected_digest),
                destination, max_bytes, stop_event,
                candidate_hash=candidate,
                response_metadata=response_diagnostic(response.status, fields, current_url),
            )
            result = TransportFileResponse(
                status=int(response.status),
                headers=fields,
                final_url=current_url,
                path=destination,
                bytes_written=total,
                content_hash=content_hash,
                candidate_digest=base64.b32encode(candidate.digest()).decode('ascii') if candidate is not None else '',
                preview=preview,
                backend=self.name,
                elapsed=time.monotonic() - started,
            )
            self._discard(response, complete=True)
            response = None
            return result
        finally:
            if response is not None:
                self._discard(response)


class CurlBackend:
    name = "curl"

    def __init__(self, connect_timeout: float, read_timeout: float,
                 trust_env: bool = True) -> None:
        self.trust_env = bool(trust_env)
        executable = shutil.which("curl")
        if not executable:
            raise BackendUnavailable("curl executable was not found")
        self.executable = executable
        self.connect_timeout = max(1.0, float(connect_timeout))
        self.read_timeout = max(1.0, float(read_timeout))

    def close(self) -> None:
        return

    def _curl_environment(self) -> dict[str, str] | None:
        if self.trust_env:
            return None
        return {key: value for key, value in os.environ.items()
                if key.casefold() not in {"http_proxy", "https_proxy", "all_proxy", "no_proxy"}}

    @staticmethod
    def _connection_report(stdout: str) -> None:
        # A process has no pool shared with earlier calls. num_connects counts
        # successful new connections, not attempted dials or rejected SYNs.
        # Killing a control response can prevent write-out; keep that unknown.
        lines = stdout.splitlines()
        if len(lines) >= 3 and lines[-3].isdigit():
            _connection_observation('curl_connection_reports')
            _connection_observation('curl_connections_reported', int(lines[-3]))
        else:
            _connection_observation('curl_connection_reports_unavailable')

    @staticmethod
    def _early_control_status(path: Path, *, redirects: bool = False,
                              process_finished: bool = False, any_status: bool = False) -> tuple[int, dict[str, str]] | None:
        """Read a bounded complete header block, never a potentially huge body.

        Curl writes `--dump-header` as soon as response headers arrive. This
        permits prompt handling of HTTP 429/503 even if their body stalls.
        """
        try:
            with path.open("rb") as stream:
                prefix = stream.read(64 * 1024)
        except FileNotFoundError:
            return None
        if not prefix or len(prefix) >= 64 * 1024:
            return None
        normalized = prefix.replace(b"\r\n", b"\n")
        header_blocks = normalized.split(b"\n\n")
        # curl can exit on an oversized Content-Length before dumping the
        # final blank line. Only after exit may complete header lines be used.
        candidates = header_blocks if process_finished else header_blocks[:-1]
        blocks = [block for block in candidates if block.startswith(b"HTTP/")]
        if not blocks:
            return None
        last = blocks[-1].decode("iso-8859-1", "replace")
        parts = last.splitlines()[0].split()
        accepted = {"429", "503"} | ({"301", "302", "303", "307", "308"} if redirects else set())
        if len(parts) < 2 or (parts[1] not in accepted and not (any_status and parts[1].isdigit() and 200 <= int(parts[1]) <= 599)):
            return None
        if "connection established" in last.splitlines()[0].casefold():
            return None
        fields = {}
        lines = last.splitlines()
        if process_finished and not normalized.endswith(b'\n') and header_blocks[-1].startswith(b'HTTP/'):
            lines = lines[:-1]  # Never interpret a partially written field.
        for line in lines[1:]:
            if ":" in line:
                key, value = line.split(":", 1)
                fields[key.strip().casefold()] = value.strip()
        return int(parts[1]), fields

    @staticmethod
    def _parse_headers(raw: str) -> dict[str, str]:
        blocks = [block for block in raw.replace("\r\n", "\n").split("\n\n") if block.strip()]
        block = blocks[-1] if blocks else raw
        headers: dict[str, str] = {}
        for line in block.splitlines()[1:]:
            if ":" not in line:
                continue
            key, value = line.split(":", 1)
            clean_key = key.strip()
            clean_value = value.strip()
            headers[clean_key] = clean_value
            headers[clean_key.casefold()] = clean_value
        return headers

    def request(self, url: str, headers: dict[str, str], max_bytes: int,
                stop_event: threading.Event,
                redirect_validator: Callable[[str, str], None] | None = None,
                deadline: float | None = None) -> TransportResponse:
        if redirect_validator is None and not _managed_redirects():
            return self._request_once(url, headers, max_bytes, stop_event, deadline=deadline)
        started = time.monotonic()
        current_url = url
        for _ in range(11):
            response = self._request_once(current_url, headers, max_bytes, stop_event, False, deadline=deadline)
            location = response.headers.get("location")
            if response.status in {301,302,303,307,308} and not location:
                if redirect_validator:
                    redirect_validator(current_url, current_url)
                raise IncompleteRepresentationError("redirect response has no Location header")
            if response.status not in {301, 302, 303, 307, 308} or not location:
                response.elapsed = time.monotonic() - started
                return response
            destination = urllib.parse.urljoin(current_url, location)
            if redirect_validator is not None:
                redirect_validator(current_url, destination)
            _pace_redirect_hop(stop_event)
            current_url = destination
        raise RuntimeError(f"too many redirects: {url}")

    def _request_once(
        self,
        url: str,
        headers: dict[str, str],
        max_bytes: int,
        stop_event: threading.Event,
        follow_redirects: bool = True,
        deadline: float | None = None,
    ) -> TransportResponse:
        ensure_frozen_bundle_available()
        started = time.monotonic()
        remaining = _deadline_remaining(deadline)
        with tempfile.TemporaryDirectory(prefix="archive-scout-curl-") as temp_dir:
            header_path = Path(temp_dir) / "headers.txt"
            body_path = Path(temp_dir) / "body.bin"
            command = [
                self.executable,
                "--disable", "--location",
                "--compressed",
                "--http1.1",
                "--silent",
                "--show-error",
                "--connect-timeout",
                str(int(self.connect_timeout)),
                "--max-time",
                str(self.connect_timeout + self.read_timeout if remaining is None else remaining),
                "--max-filesize",
                str(int(max_bytes)),
                "--dump-header",
                str(header_path),
                "--output",
                str(body_path),
                "--write-out",
                "%{num_connects}\n%{http_code}\n%{url_effective}",
            ]
            if not follow_redirects:
                command.remove("--location")
            for key, value in headers.items():
                command.extend(["--header", f"{key}: {value}"])
            command.extend(["--", url])
            creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            _backend_attempted(url)
            proc = subprocess.Popen(
                command,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                creationflags=creationflags, env=self._curl_environment(),
            )
            _connection_observation('curl_process_calls')
            early_control = None
            headers_observed = False
            while proc.poll() is None:
                if not headers_observed:
                    received = self._early_control_status(header_path, any_status=True)
                    if received is not None:
                        _backend_response_headers(received[0], received[1])
                        headers_observed = True
                early_control = self._early_control_status(header_path, redirects=not follow_redirects)
                if early_control is not None:
                    proc.kill()
                    break
                if stop_event.wait(0.2):
                    proc.kill()
                    proc.wait(timeout=5)
                    _connection_observation('curl_connection_reports_unavailable')
                    raise Stopped
            stdout, stderr = proc.communicate()
            self._connection_report(stdout)
            if not headers_observed:
                received = self._early_control_status(header_path, any_status=True, process_finished=True)
                if received is not None:
                    _backend_response_headers(received[0], received[1])
            if early_control is None:
                # A short redirect can finish (or close its irrelevant body)
                # between polls. Its headers still take priority over curl's
                # transfer/decompression error for that discarded body.
                early_control = self._early_control_status(header_path, redirects=not follow_redirects,
                                                          process_finished=True)
            if early_control is not None:
                status, fields = early_control
                return TransportResponse(status, fields, url, b"", self.name,
                    time.monotonic()-started)
            if proc.returncode != 0:
                message = (stderr or stdout or f"curl exited {proc.returncode}").strip()
                if proc.returncode == 28:
                    raise TimeoutError(message)
                raise CurlTransportError(proc.returncode, message)
            lines = stdout.splitlines()
            status = int(lines[-2]) if len(lines) >= 2 and lines[-2].isdigit() else 0
            final_url = lines[-1] if lines else url
            data = body_path.read_bytes() if body_path.exists() else b""
            if len(data) > max_bytes:
                raise RuntimeError(f"response exceeds {max_bytes:,} bytes")
            raw_headers = header_path.read_text(encoding="iso-8859-1", errors="replace") if header_path.exists() else ""
            return TransportResponse(
                status=status,
                headers=self._parse_headers(raw_headers),
                final_url=final_url,
                data=data,
                backend=self.name,
                elapsed=time.monotonic() - started,
            )



    def download(
        self,
        url: str,
        headers: dict[str, str],
        destination: Path,
        max_bytes: int,
        stop_event: threading.Event,
        redirect_validator: Callable[[str, str], None] | None = None,
        _redirect_depth: int = 0,
        *, expected_digest: str = "",
    ) -> TransportFileResponse:
        ensure_frozen_bundle_available()
        started = time.monotonic()
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.unlink(missing_ok=True)
        with tempfile.TemporaryDirectory(prefix="archive-scout-curl-") as temp_dir:
            header_path = Path(temp_dir) / "headers.txt"
            raw_path = Path(temp_dir) / "raw-response.bin"
            command = [
                self.executable, "--disable", "--location", "--http1.1",
                "--silent", "--show-error", "--connect-timeout", str(max(.001, replay_timeout(self.connect_timeout))),
                "--max-time", str(max(.001, replay_timeout(self.connect_timeout + self.read_timeout))),
                "--max-filesize", str(int(max_bytes)), "--dump-header", str(header_path),
                "--output", str(raw_path), "--write-out", "%{num_connects}\n%{http_code}\n%{url_effective}",
            ]
            if redirect_validator or _managed_redirects():
                command.remove("--location")
            for key, value in headers.items():
                command.extend(["--header", f"{key}: {value}"])
            command.extend(["--", url])
            creationflags = subprocess.CREATE_NO_WINDOW if os.name == "nt" else 0
            _backend_attempted(url)
            proc = subprocess.Popen(
                command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
                creationflags=creationflags, env=self._curl_environment(),
            )
            _connection_observation('curl_process_calls')
            early_control = None
            headers_observed = False
            while proc.poll() is None:
                if not headers_observed:
                    received = self._early_control_status(header_path, any_status=True)
                    if received is not None:
                        _backend_response_headers(received[0], received[1])
                        headers_observed = True
                early_control = self._early_control_status(header_path,
                    redirects=bool(redirect_validator or _managed_redirects()))
                if early_control is not None:
                    proc.kill()
                    break
                if stop_event.wait(0.2):
                    proc.kill()
                    proc.wait(timeout=5)
                    _connection_observation('curl_connection_reports_unavailable')
                    destination.unlink(missing_ok=True)
                    raise Stopped
            stdout, stderr = proc.communicate()
            self._connection_report(stdout)
            if not headers_observed:
                received = self._early_control_status(header_path, any_status=True, process_finished=True)
                if received is not None:
                    _backend_response_headers(received[0], received[1])
            if early_control is None:
                early_control = self._early_control_status(header_path,
                    redirects=bool(redirect_validator or _managed_redirects()),
                    process_finished=True)
            if early_control is not None:
                status, fields = early_control
                if status in {301,302,303,307,308} and not fields.get("location"):
                    if redirect_validator:
                        redirect_validator(url, url)
                    raise IncompleteRepresentationError("redirect response has no Location header")
                if status in {301, 302, 303, 307, 308} and fields.get("location"):
                    if _redirect_depth >= 10:
                        raise RuntimeError(f"too many redirects: {url}")
                    next_url = urllib.parse.urljoin(url, fields["location"])
                    if redirect_validator:
                        redirect_validator(url, next_url)
                    _pace_redirect_hop(stop_event)
                    return self.download(next_url, headers, destination, max_bytes, stop_event,
                        redirect_validator=redirect_validator, _redirect_depth=_redirect_depth+1,
                        expected_digest="")
                return TransportFileResponse(status, fields, url, destination, 0,
                    hashlib.sha256(b"").hexdigest(), b"", self.name,
                    time.monotonic()-started)
            if proc.returncode not in {0, 18}:
                destination.unlink(missing_ok=True)
                message = (stderr or stdout or f"curl exited {proc.returncode}").strip()
                if proc.returncode == 28:
                    raise TimeoutError(message)
                raise CurlTransportError(proc.returncode, message)
            lines = stdout.splitlines()
            status = int(lines[-2]) if len(lines) >= 2 and lines[-2].isdigit() else 0
            final_url = lines[-1] if lines else url
            raw_headers = header_path.read_text(encoding="iso-8859-1", errors="replace") if header_path.exists() else ""
            parsed_headers = self._parse_headers(raw_headers)
            location = parsed_headers.get("location")
            if (redirect_validator or _managed_redirects()) and status in {301,302,303,307,308} and location:
                if _redirect_depth >= 10:
                    raise RuntimeError(f"too many redirects: {url}")
                next_url = urllib.parse.urljoin(url, location)
                if redirect_validator:
                    redirect_validator(url, next_url)
                _pace_redirect_hop(stop_event)
                return self.download(next_url, headers, destination, max_bytes, stop_event,
                    redirect_validator=redirect_validator, _redirect_depth=_redirect_depth+1,
                    expected_digest="")
            _check_full_range(status, parsed_headers)
            if status in {429, 503}:
                return TransportFileResponse(status, parsed_headers, final_url,
                    destination, 0, hashlib.sha256(b"").hexdigest(), b"", self.name,
                    time.monotonic()-started)
            with raw_path.open("rb") as raw:
                def raw_chunks():
                    yield from iter(lambda: raw.read(64 * 1024), b"")
                    if proc.returncode == 18:
                        raise CurlTransportError(18, (stderr or 'curl: incomplete transfer').strip())
                candidate = hashlib.sha1() if _valid_cdx_digest(expected_digest) else None
                size, content_hash, preview = _write_limited(
                    _decoded_verified_chunks(raw_chunks(), parsed_headers, stop_event, expected_digest=expected_digest),
                    destination, max_bytes, stop_event,
                    candidate_hash=candidate,
                    response_metadata=response_diagnostic(status, parsed_headers, final_url))
            return TransportFileResponse(
                status=status, headers=parsed_headers, final_url=final_url,
                path=destination, bytes_written=size, content_hash=content_hash,
                candidate_digest=base64.b32encode(candidate.digest()).decode('ascii') if candidate is not None else '',
                preview=preview, backend=self.name, elapsed=time.monotonic() - started,
            )

from .replay_recovery import (
    RoutePermit, endpoint_key, reserve_shared_replay_route, shared_replay_route,
)
from .observations import BackendObservations


_route_permit_context: ContextVar[RoutePermit | None] = ContextVar('replay_route_permit', default=None)


@dataclass(frozen=True, slots=True)
class _BackendTurn:
    name: str
    generation: int
    probe: bool = False
    replay_recovery_incident: int | None = None
    lease_serial: int | None = None
    route_permit: RoutePermit | None = None


class ResilientTransport:
    """Persistent multi-backend HTTP transport.

    Auto mode prefers httpx because it honors operating-system proxy settings,
    falls back to urllib3 for a second independent Python stack, and finally uses
    the operating system's curl implementation when available. Library-specific
    failures cool down that backend. Persistent replay setup refusals share an
    endpoint coordinator, so swapping libraries does not multiply refused
    requests. HTTP restrictions remain owned by the caller's shared host gate.
    """

    BACKEND_RECOVERY_SECONDS = 30.0
    CONNECTION_FAILURE_THRESHOLD = 3
    REPLAY_RECOVERY_CONFIRMATIONS = 2
    REPLAY_PARTIAL_RESPONSE_WINDOW = 30.0

    def __init__(
        self,
        *,
        pool_size: int,
        connect_timeout: float,
        read_timeout: float,
        mode: str = "auto",
        trust_env: bool = True,
        callback: Callable[[str], None] | None = None,
    ) -> None:
        requested = mode.strip().casefold() or "auto"
        if requested not in {"auto", "httpx", "urllib3", "curl"}:
            raise ValueError("network backend must be auto, httpx, urllib3, or curl")
        self.callback = callback
        self.error_run = active_error_run.get()
        self.cdx_response_seconds = max(1.0, float(read_timeout))
        self.lock = threading.Lock()
        self.condition = threading.Condition(self.lock)
        self.recovery_probes: set[str] = set()
        self.probe_started: dict[str, float] = {}
        self.backend_generations: dict[str, int] = {}
        self.connection_failure_streaks: dict[str, int] = {}
        self.probe_serials: dict[str, int] = {}
        self.next_probe_serial = 0
        self.backend_waiters = 0
        self.cooldown_until: dict[str, float] = {}
        self.replay_route_recovery = False
        self.replay_endpoint = None
        self.replay_endpoint_url = None
        self.trust_environment = bool(trust_env)
        self.worker_ceiling = max(1, int(pool_size))
        self.connection_observations = BackendObservations()
        self.replay_recovery_incidents = 0
        self.replay_confirmations_remaining = 0
        self.replay_probe_not_before = 0.0
        self.last_replay_answer_at: float | None = None
        self.physical_backend_attempts = 0
        self.physical_request_calls = 0
        self.response_headers_received = Counter()
        self.backend_failures = Counter()
        self.interrupted_by_pause = 0
        self.proven_unsent_failures = 0
        self.fallback_pacer = None
        self.last_success: str | None = None
        # Explicit backends must not instantiate unused stacks. In particular,
        # a missing optional SOCKS dependency must not break urllib3-only mode.
        factories = {
            "httpx": lambda: HttpxBackend(pool_size, connect_timeout, read_timeout, trust_env=trust_env),
            "urllib3": lambda: Urllib3Backend(pool_size, connect_timeout, read_timeout, trust_env=trust_env),
            "curl": lambda: CurlBackend(connect_timeout, read_timeout, trust_env=trust_env),
        }
        self.backends: dict[str, object] = {}
        names = ("httpx", "urllib3", "curl") if requested == "auto" else (requested,)
        for name in names:
            try:
                self.backends[name] = factories[name]()
            except (BackendUnavailable, ImportError, ValueError, RuntimeError, OSError) as exc:
                if requested != "auto":
                    raise BackendUnavailable(f"requested network backend unavailable: {name}: {exc}") from exc
                if callback:
                    callback(f"Network backend {name} unavailable during initialization; using an available backend.")
        if not self.backends:
            raise BackendUnavailable("no network backend available")
        self.order = list(self.backends)

    @property
    def backend_names(self) -> tuple[str, ...]:
        return tuple(self.order)

    def close(self) -> None:
        for backend in self.backends.values():
            backend.close()
        route = getattr(self, 'replay_endpoint', None)
        if route is not None:
            route.detach(self)

    def bind_replay_endpoint(self, url: str) -> None:
        if not self.replay_route_recovery:
            return
        previous = getattr(self, 'replay_endpoint', None)
        self.replay_endpoint_url = url
        self.replay_endpoint = shared_replay_route(url, owner=self)
        if previous is not None and previous is not self.replay_endpoint:
            previous.detach(self)
        self.replay_endpoint.configure(self.BACKEND_RECOVERY_SECONDS)

    def reserve_replay_slots(self, count: int, ceiling: int) -> list[RoutePermit]:
        if not self.replay_route_recovery or self.replay_endpoint is None:
            return []
        return self.replay_endpoint.reserve(count, ceiling)

    @staticmethod
    def release_replay_slot(permit: RoutePermit | None) -> None:
        if isinstance(permit, RoutePermit):
            permit.route.release(permit)

    def _enter_route(self, url):
        if not getattr(self, 'replay_route_recovery', False):
            return None, None, False
        replay = replay_turn.get()
        permit = getattr(replay, 'route_permit', None)
        owned = permit is None
        if owned:
            # Standalone transport users reserve here. Persistent acquisition
            # reserves before its SQL claim and passes the same credit through.
            permits = reserve_shared_replay_route(url, self.worker_ceiling, self.BACKEND_RECOVERY_SECONDS)
            if not permits:
                if replay is not None and replay.physical_request_calls:
                    raise ReplayTurnInterrupted('endpoint recovery deferred a later replay call')
                raise ReplayDispatchDeferred('endpoint replay recovery is waiting for its sole probe')
            permit = permits[0]
        if not isinstance(permit, RoutePermit) or not permit.route.valid(permit):
            if owned:
                self.release_replay_slot(permit)
            if replay is not None and replay.physical_request_calls:
                raise ReplayTurnInterrupted('endpoint admission changed after an earlier replay call')
            raise ReplayDispatchDeferred('endpoint admission changed before replay dispatch')
        return permit, _route_permit_context.set(permit), owned

    def _leave_route(self, permit, token, owned):
        if token is not None:
            _route_permit_context.reset(token)
        if owned:
            self.release_replay_slot(permit)

    def _ordered_names(self) -> list[str]:
        with self.lock:
            preferred = self.last_success
        return sorted(self.order, key=lambda name: name != preferred)

    def snapshot(self) -> dict[str, object]:
        route = getattr(self, 'replay_endpoint', None)
        route_state = route.snapshot() if route is not None else {}
        observations = getattr(self, 'connection_observations', None)
        connection_state = observations.snapshot() if observations is not None else {}
        with self.condition:
            now = time.monotonic()
            return {
                "backend_waiters": self.backend_waiters,
                "cooling_backends": tuple(name for name, until in self.cooldown_until.items() if until > now),
                "cooldown_seconds": round(max(0.0, max(self.cooldown_until.values(), default=now) - now), 1),
                "recovery_probes": len(self.probe_started),
                "probe_backends": tuple(self.probe_started),
                "oldest_probe_seconds": round(now - min(self.probe_started.values(), default=now), 1),
                "preferred_backend": self.last_success,
                "recovery_interval_seconds": self.BACKEND_RECOVERY_SECONDS,
                "connection_failure_streaks": dict(getattr(self, "connection_failure_streaks", {})),
                "refusal_notices_suppressed_total": getattr(self, "_refusal_suppressed_total", 0),
                "refusal_notices_suppressed_pending": {
                    name: value[1] for name, value in getattr(self, "_refusal_notices", {}).items()
                },
                "replay_recovery_incidents": getattr(self, "replay_recovery_incidents", 0),
                "replay_confirmations_remaining": getattr(self, "replay_confirmations_remaining", 0),
                "replay_probe_delay_seconds": round(max(0.0,
                    getattr(self, 'replay_probe_not_before', 0.0) - now), 3),
                "last_replay_answer_age_seconds": (None if getattr(self, 'last_replay_answer_at', None) is None
                    else round(max(0.0, now - self.last_replay_answer_at), 3)),
                "physical_backend_attempts": getattr(self, 'physical_backend_attempts', 0),
                "physical_request_calls": getattr(self, 'physical_request_calls', 0),
                "response_headers_received": dict(getattr(self, 'response_headers_received', {})),
                "backend_failures": dict(getattr(self, 'backend_failures', {})),
                "interrupted_by_pause": getattr(self, 'interrupted_by_pause', 0),
                "proven_unsent_failures": getattr(self, 'proven_unsent_failures', 0),
                "request_counter_semantics": 'Backend request calls, including redirect hops; '
                                             'not TCP connections or confirmed wire sends.',
                'connection_observations': connection_state,
                **route_state,
            }

    def dispatch_slots(self, slots: int) -> int:
        route = getattr(self, 'replay_endpoint', None)
        if route is not None:
            slots = route.ceiling(slots)
        with self.condition:
            now = time.monotonic()
            if getattr(self, 'replay_confirmations_remaining', 0):
                slots = min(slots, 1)
                if self.recovery_probes or now < getattr(self, 'replay_probe_not_before', 0.0):
                    return 0
            if any(name not in self.cooldown_until for name in self.order):
                return slots
            return min(slots, sum(self.cooldown_until[name] <= now and name not in self.recovery_probes
                                  for name in self.order))

    def _await_backend(self, name: str, stop_event: threading.Event,
                       alternatives: Iterable[str] = (), *, wait: bool = True,
                       permit_checker: Callable[[], bool] | None = None) -> _BackendTurn | None:
        candidates = tuple(dict.fromkeys((name, *alternatives)))
        if not hasattr(self, "condition"):
            self.condition = threading.Condition(self.lock)
            self.recovery_probes = set()
            self.backend_waiters = 0
        if not hasattr(self, "backend_generations"):
            self.backend_generations = {}
            self.probe_started = {}
        if not hasattr(self, 'probe_serials'):
            self.probe_serials = {}
            self.next_probe_serial = 0
        while True:
            if stop_event.is_set():
                raise Stopped
            with self.condition:
                now = time.monotonic()
                incident = (self.replay_recovery_incidents
                            if getattr(self, 'replay_confirmations_remaining', 0) else None)
                # One probe is shared by all libraries during a replay outage.
                # Separate backend permits must not turn it into three probes.
                probe_waiting = (self.recovery_probes
                    or now < getattr(self, 'replay_probe_not_before', 0.0))
                available = () if incident is not None and probe_waiting else candidates
                for route in available:
                    if route not in self.cooldown_until:
                        if incident is not None:
                            self.recovery_probes.add(route)
                            self.probe_started[route] = now
                        return self._make_backend_turn(route, incident is not None, incident)
                for route in available:
                    if self.cooldown_until[route] <= now and route not in self.recovery_probes:
                        self.recovery_probes.add(route)
                        self.probe_started[route] = now
                        return self._make_backend_turn(route, True, incident)
                if not wait:
                    return None
                self.backend_waiters += 1
                try:
                    self.condition.wait(timeout=0.25)
                finally:
                    self.backend_waiters -= 1
            if permit_checker is not None and not permit_checker():
                raise PermitRevoked("host permit expired while waiting for a backend")

    def _make_backend_turn(self, name, probe, incident):
        serial = None
        if probe:
            self.next_probe_serial += 1
            serial = self.next_probe_serial
            self.probe_serials[name] = serial
        return _BackendTurn(name, self.backend_generations.get(name, 0), probe,
                            incident, serial, _route_permit_context.get())

    def _backend_turn_current(self, turn):
        if turn.route_permit is not None and not turn.route_permit.route.valid(turn.route_permit):
            return False
        with self.condition:
            if self.backend_generations.get(turn.name, 0) != turn.generation:
                return False
            owns_probe = (turn.probe and getattr(self, 'probe_serials', {}).get(turn.name) == turn.lease_serial)
            return not ((turn.probe or turn.name in self.recovery_probes) and not owns_probe)

    def _backend_result(self, turn: _BackendTurn, succeeded: bool | None, *, replied=False) -> bool:
        name = turn.name
        if turn.route_permit is not None and not turn.route_permit.route.valid(turn.route_permit):
            # Retire only this obsolete lease; it must never strand a backend
            # or release a replacement lease with the same backend name.
            with self.condition:
                if (turn.probe and self.backend_generations.get(name, 0) == turn.generation
                        and getattr(self, 'probe_serials', {}).get(name) == turn.lease_serial):
                    self.recovery_probes.discard(name)
                    self.probe_started.pop(name, None)
                    self.probe_serials.pop(name, None)
                    self.condition.notify_all()
            return False
        with self.condition:
            if not hasattr(self, 'connection_failure_streaks'):
                self.connection_failure_streaks = {}
            current = self.backend_generations.get(name, 0)
            owns_probe = (turn.probe and getattr(self, 'probe_serials', {}).get(name) == turn.lease_serial)
            if current != turn.generation or ((turn.probe or name in self.recovery_probes) and not owns_probe):
                # Fence *all* scheduling side effects, even when the newer
                # generation has not yet reserved its probe. Physical counters
                # and already-received response bodies remain independently valid.
                return False
            if succeeded is True:
                if replied:
                    self.last_replay_answer_at = time.monotonic()
                changed = self.last_success != name
                self.last_success = name
                if (replied and getattr(self, 'replay_confirmations_remaining', 0)
                        and turn.replay_recovery_incident == self.replay_recovery_incidents
                        and current == turn.generation):
                    self.replay_confirmations_remaining -= 1
                    self.replay_probe_not_before = 0.0
                recovering = name in self.cooldown_until or name in self.recovery_probes
                self.connection_failure_streaks.pop(name, None)
                self.cooldown_until.pop(name, None)
                self.recovery_probes.discard(name)
                self.probe_started.pop(name, None)
                getattr(self, 'probe_serials', {}).pop(name, None)
                if recovering:
                    self.backend_generations[name] = current + 1
                self.condition.notify_all()
                return changed
            if current != turn.generation:
                return False
            if turn.probe:
                self.recovery_probes.discard(name)
                self.probe_started.pop(name, None)
                getattr(self, 'probe_serials', {}).pop(name, None)
            if succeeded is False:
                streak = self.connection_failure_streaks.get(name, 0) + 1
                self.connection_failure_streaks[name] = min(streak, self.CONNECTION_FAILURE_THRESHOLD)
                if turn.probe or streak >= self.CONNECTION_FAILURE_THRESHOLD:
                    self.cooldown_until[name] = time.monotonic() + self.BACKEND_RECOVERY_SECONDS
                    self.backend_generations[name] = current + 1
                if getattr(self, 'replay_route_recovery', False):
                    if self.replay_confirmations_remaining:
                        # A late pre-incident failure must not erase evidence
                        # collected by the current recovery probe.
                        if turn.replay_recovery_incident == self.replay_recovery_incidents:
                            self.replay_confirmations_remaining = self.REPLAY_RECOVERY_CONFIRMATIONS
                            self.replay_probe_not_before = time.monotonic() + self.BACKEND_RECOVERY_SECONDS
                    elif (all(backend in self.cooldown_until for backend in self.order)
                          and (getattr(self, 'last_replay_answer_at', None) is None
                               or time.monotonic() - self.last_replay_answer_at > self.REPLAY_PARTIAL_RESPONSE_WINDOW)):
                        self.replay_recovery_incidents += 1
                        self.replay_confirmations_remaining = self.REPLAY_RECOVERY_CONFIRMATIONS
                        self.replay_probe_not_before = time.monotonic() + self.BACKEND_RECOVERY_SECONDS
            if turn.probe or succeeded is False:
                self.condition.notify_all()
            return False

    def _backend_reachable(self, turn: _BackendTurn) -> None:
        if self._backend_result(turn, True, replied=True) and self.callback:
            self.callback(f"Network backend: {turn.name}")

    def _backend_turns(self, stop_event, permit_checker, *, pinned=None, response_callback=None,
                       response_headers_callback=None):
        attempted = set()
        while len(attempted) < 2:
            names = [name for name in (pinned or self._ordered_names()) if name not in attempted]
            if not names:
                return
            replay = replay_turn.get()
            turn = self._await_backend(names[0], stop_event, names[1:],
                                       wait=not attempted and replay is None, permit_checker=permit_checker)
            if turn is None:
                if not attempted and replay is not None:
                    if replay.physical_request_calls:
                        raise ReplayTurnInterrupted("text replay interrupted by backend recovery; retry scheduled")
                    raise ReplayDispatchDeferred("network backends are waiting for recovery")
                return
            context = self._start_backend(turn, len(attempted), stop_event, permit_checker,
                                           response_callback, response_headers_callback)
            if context is not None:
                attempted.add(turn.name)
                yield turn, context
                if turn.route_permit is not None and turn.route_permit.probe:
                    return  # One physical backend attempt for an endpoint probe.
                if replay is not None and getattr(self, 'replay_confirmations_remaining', 0):
                    return

    def _start_backend(self, turn, attempt_number, stop_event, permit_checker, response_callback=None,
                       response_headers_callback=None):
        pacer = getattr(self, "physical_pacer", None) or getattr(self, "fallback_pacer", None)
        try:
            if pacer is not None and (getattr(self, "physical_pacer", None) is not None or attempt_number):
                pacer.wait(stop_event)
            if permit_checker is not None and not permit_checker():
                raise PermitRevoked("host permit expired before the physical request")
            if stop_event.is_set():
                raise Stopped
            if turn.route_permit is not None and not turn.route_permit.route.valid(turn.route_permit):
                self._route_deferred()
        except BaseException:
            self._backend_result(turn, None)
            raise
        with self.condition:
            if self.backend_generations.get(turn.name, 0) != turn.generation:
                return None
        replay = replay_turn.get()
        if replay is not None:
            try:
                replay.start()
            except (ReplayTurnExpired, ReplayPauseInterrupted):
                self._backend_result(turn, None)
                raise
        permission = [turn]

        def before_request(url):
            if stop_event.is_set():
                raise Stopped
            if permit_checker is not None and not permit_checker():
                raise PermitRevoked('host permit expired immediately before the physical request')
            current = permission[0]
            if not self._backend_turn_current(current):
                self._route_deferred()
            if current.route_permit is not None and not current.route_permit.route.started(current.route_permit):
                self._route_deferred()

        def on_headers():
            current = permission[0]
            was_current = self._backend_turn_current(current)
            self._backend_reachable(current)
            if was_current:
                # A probe's own successful response retires its backend lease.
                # The same logical turn may still follow a permitted redirect;
                # only its own transition grants this continuation generation.
                with self.condition:
                    generation = self.backend_generations.get(current.name, 0)
                    if generation != current.generation and current.name not in self.recovery_probes:
                        permission[0] = _BackendTurn(current.name, generation,
                            route_permit=current.route_permit)

        def received_headers(status):
            self._count_headers(status)
            current = permission[0]
            permit = current.route_permit
            if permit is None:
                return
            if status in {429, 503}:
                # The first-header callback has already persisted the actual
                # host restriction. Controls remain authoritative even when
                # this response belongs to an obsolete scheduling generation.
                if permit_checker is not None and not permit_checker():
                    permit.route.control()
                return
            if self._backend_turn_current(current):
                permit.route.header(permit, status)

        observations = getattr(self, 'connection_observations', None)
        if observations is not None and attempt_number:
            observations.note(turn.name, 'backend_fallbacks_started')
        controls = _BackendControls(pacer, permit_checker, on_headers, response_callback,
                                    capture_diagnostics=getattr(self, 'error_run', None) is not None,
                                    request_callback=self._count_request,
                                    headers_callback=received_headers,
                                    before_request=before_request,
                                    response_headers_callback=response_headers_callback,
                                    connection_callback=(None if observations is None else
                                        lambda event, amount=1: observations.note(turn.name, event, amount)))
        with self.condition:
            self.physical_backend_attempts = getattr(self, 'physical_backend_attempts', 0) + 1
        return _backend_controls.set(controls)

    @staticmethod
    def _route_deferred():
        active = replay_turn.get()
        controls = _backend_controls.get()
        if active is None and _route_permit_context.get() is None:
            # Ordinary CDX/media callers already retry revoked permits; keep
            # the replay owner's parked-claim protocol scoped to replay.
            raise PermitRevoked('backend admission changed before the physical request')
        if ((active is not None and active.physical_request_calls)
                or (controls is not None and controls.request_calls)):
            raise ReplayTurnInterrupted('replay admission changed after an earlier physical request')
        raise ReplayDispatchDeferred('replay admission changed before the physical request')

    def _count_request(self):
        with self.condition:
            self.physical_request_calls = getattr(self, 'physical_request_calls', 0) + 1

    def _count_headers(self, status):
        with self.condition:
            if not hasattr(self, 'response_headers_received'):
                self.response_headers_received = Counter()
            self.response_headers_received[str(status)] += 1

    def _interrupted_failure(self, turn, error):
        active_turn = replay_turn.get()
        if active_turn is None:
            return
        try:
            active_turn.check_pause()
        except ReplayPauseInterrupted as interrupted:
            self._backend_result(turn, None)
            with self.condition:
                self.interrupted_by_pause = getattr(self, 'interrupted_by_pause', 0) + 1
            raise interrupted from error

    def _refusal_notice(self, name, message):
        if not self.callback:
            return
        now = time.monotonic()
        with self.condition:
            notices = getattr(self, '_refusal_notices', None)
            if notices is None:
                notices = self._refusal_notices = {}
            previous, suppressed = notices.get(name, (-float('inf'), 0))
            if now - previous < 30:
                notices[name] = (previous, suppressed + 1)
                self._refusal_suppressed_total = getattr(self, "_refusal_suppressed_total", 0)+1
                return
            notices[name] = (now, 0)
        suffix = f" ({suppressed:,} similar notices suppressed; counts retained in diagnostics.)" if suppressed else ""
        self.callback(message + suffix)

    def _note_failure(self, turn, url, exc, started, *, phase=None, expected_digest=''):
        controls = _backend_controls.get()
        active_turn = replay_turn.get()
        interruption = active_turn.pause_evidence() if active_turn is not None else None
        phase = phase or transport_failure_phase(exc)
        observations = getattr(self, 'connection_observations', None)
        if observations is not None:
            observations.note(turn.name, 'failure_' + phase)
        # Retain only the current endpoint, never its original archived URL.
        # The exception is consumed synchronously after pause classification.
        exc._route_endpoint = endpoint_key(controls.diagnostic_url or url) if controls is not None else None
        proven_unsent = bool(controls and controls.request_calls == 1
                            and not controls.headers_received and _proven_setup_failure(exc))
        exc.proven_no_request_sent = proven_unsent
        if active_turn is not None:
            exc.turn_id = active_turn.turn_id
            if proven_unsent:
                active_turn.proven_unsent_failures += 1
        with self.condition:
            if not hasattr(self, 'backend_failures'):
                self.backend_failures = Counter()
            self.backend_failures[phase] += 1
            if proven_unsent:
                self.proven_unsent_failures = getattr(self, 'proven_unsent_failures', 0) + 1
        run = getattr(self, 'error_run', None)
        if run is None:
            return
        try:
            run.backend_failure(url, controls.diagnostic_url or url, turn.name,
                                phase, exc, time.monotonic() - started,
                                controls.diagnostic_status, probe=turn.probe, expected_digest=expected_digest,
                                dial_target=controls.dial_target, connected_peer=controls.connected_peer,
                                turn_id=active_turn.turn_id if active_turn is not None else None,
                                interruption=interruption)
        except Exception:
            pass

    def _route_failure(self, turn, error):
        """Run only after pause classification; never turn correlation into proof."""
        permit = turn.route_permit
        if permit is None or not self._backend_turn_current(turn):
            return False
        direct = not getattr(self, 'trust_environment', True)
        destination = getattr(error, '_route_endpoint', None)
        if is_transport_connection_refused(error):
            permit.route.refused(permit, direct_endpoint=destination if direct else None)
            return True
        ambiguous_curl = any(isinstance(item, CurlTransportError) and item.curl_code == 7
                             for item in exception_chain(error))
        if (direct and destination is not None and ambiguous_curl
                and not getattr(error, 'response_started', False)
                and permit.route.correlated_direct_refusal(destination)):
            return True
        return False

    def _note_status(self, url, response):
        run = getattr(self, 'error_run', None)
        if run is None or response.status < 400:
            return
        try:
            identity = request_identity(url)
            controls = _backend_controls.get()
            run.record('failures', 'http_response', {**identity, 'backend': response.backend,
                'turn_id': replay_turn.get().turn_id if replay_turn.get() is not None else None,
                'status': response.status, 'backend_seconds': round(response.elapsed, 3),
                'dial_target': controls.dial_target, 'connected_peer': controls.connected_peer,
                'final_url': safe_url(response.final_url), 'headers': {
                    key: run.safe_text(value) for key, value in response_diagnostic(
                        response.status, response.headers, response.final_url)['response_headers'].items()}},
                group=(response.status, identity.get('original_host', '')))
        except Exception:
            pass

    def request(
        self,
        url: str,
        headers: dict[str, str],
        max_bytes: int,
        stop_event: threading.Event,
        redirect_validator: Callable[[str, str], None] | None = None,
        permit_checker: Callable[[], bool] | None = None,
        response_callback: Callable[[int], None] | None = None,
        response_headers_callback: Callable[[int, dict], None] | None = None,
    ) -> TransportResponse:
        permit, token, owned = self._enter_route(url)
        try:
            return self._request(url, headers, max_bytes, stop_event, redirect_validator,
                permit_checker, response_callback, response_headers_callback)
        finally:
            self._leave_route(permit, token, owned)

    def _request(self, url, headers, max_bytes, stop_event, redirect_validator=None,
                 permit_checker=None, response_callback=None, response_headers_callback=None):
        failures: list[tuple[str, BaseException]] = []
        for turn, context in self._backend_turns(stop_event, permit_checker,
                response_callback=response_callback, response_headers_callback=response_headers_callback):
            name = turn.name
            backend = self.backends[name]
            start_count = len(failures)
            started = time.monotonic() if getattr(self, 'error_run', None) else 0.0
            try:
                options = {"redirect_validator": redirect_validator} if redirect_validator is not None else {}
                if (isinstance(backend, (HttpxBackend, Urllib3Backend, CurlBackend))
                        and urllib.parse.urlsplit(url).path.rstrip('/') in
                        {'/cdx/search/cdx', '/web/timemap/json', '/web/timemap/cdx'}):
                    options['deadline'] = time.monotonic() + self.cdx_response_seconds
                response = backend.request(url, headers, max_bytes, stop_event, **options)
                self._note_status(url, response)
                if _backend_controls.get().response_status is None:
                    self._backend_reachable(turn)
                return response
            except RedirectPolicyError as exc:
                self._note_failure(turn, url, exc, started, phase='redirect_policy')
                if _backend_controls.get().on_headers is not None:
                    self._backend_result(turn, True, replied=True)
                raise
            except ReplayPauseInterrupted as exc:
                self._note_failure(turn, url, exc, started, phase='interrupted_by_pause')
                self._backend_result(turn, None)
                with self.condition:
                    self.interrupted_by_pause += 1
                raise
            except ReplayTurnExpired as exc:
                self._note_failure(turn, url, exc, started, phase='replay_deadline')
                self._interrupted_failure(turn, exc)
                self._backend_result(turn, None)
                raise
            except (PermitRevoked, Stopped, ReplayDispatchDeferred, ReplayTurnInterrupted):
                self._backend_result(turn, None)
                raise
            except OSError as exc:
                if exc.errno in {28, 122} or getattr(exc, "winerror", None) in {39, 112}:
                    self._backend_result(turn, None)
                    raise
                failures.append((name, _response_error(exc)))
            except RuntimeError as exc:
                # Size limits and other deterministic local validation failures
                # must not be retried using another backend.
                if str(exc).startswith("response exceeds") or "too many redirects" in str(exc):
                    # Local response-policy refusal means the route answered.
                    # Release an exclusive recovery probe before propagating.
                    self._backend_result(turn, None)
                    raise
                failures.append((name, _response_error(exc)))
            except Exception as exc:
                failures.append((name, _response_error(exc)))
            finally:
                if len(failures) > start_count:
                    self._note_failure(turn, url, failures[-1][1], started)
                had_headers = _backend_controls.get().response_status is not None
                _backend_controls.reset(context)
            last_error = failures[-1][1]
            self._interrupted_failure(turn, last_error)
            # A read/first-byte timeout does not establish a broken backend.
            pool_timeout = is_transport_pool_timeout(last_error)
            route_setup_failure = self._route_failure(turn, last_error)
            self._backend_result(turn, None if route_setup_failure or had_headers or pool_timeout or (is_transport_read_timeout(last_error)
                and not getattr(last_error, "response_started", False)) else not is_transport_connection_failure(last_error))
            if is_transport_connection_refused(last_error) and self.callback:
                self._refusal_notice(name, f"Network backend {name} was refused during connection setup; request requeued for recovery…")
            if (pool_timeout or getattr(last_error, "response_started", False)
                    or isinstance(last_error, IncompleteRepresentationError)
                    or is_transport_connection_refused(last_error) or route_setup_failure):
                break
            if is_transport_read_timeout(last_error) or (
                'deadline' in options and is_transport_timeout(last_error)
                and not is_transport_connection_failure(last_error)
            ):
                # Once a server has accepted the connection and stalled while
                # returning a CDX body, changing Python HTTP stacks normally
                # repeats the same long wait. Let the indexer retry or requeue
                # the page instead of multiplying one timeout by every backend.
                if self.callback:
                    self.callback(f"Network backend {name} reached Wayback but the response timed out; requeueing without repeating the full timeout on every backend…")
                break
            if self.callback:
                stage = ("connection setup" if is_transport_connection_failure(last_error)
                         else "response transfer or TLS handling")
                self.callback(f"Network backend {name} failed during {stage}; checking another connection method…")
        raise TransportExhaustedError(url, failures)


    def download(
        self,
        url: str,
        headers: dict[str, str],
        destination: Path,
        max_bytes: int,
        stop_event: threading.Event,
        *,
        retain_partial: bool = False,
        expected_digest: str = "",
        redirect_validator: Callable[[str, str], None] | None = None,
        permit_checker: Callable[[], bool] | None = None,
        response_callback: Callable[[int], None] | None = None,
        response_headers_callback: Callable[[int, dict], None] | None = None,
    ) -> TransportFileResponse:
        permit, token, owned = self._enter_route(url)
        try:
            return self._download(url, headers, destination, max_bytes, stop_event,
                retain_partial=retain_partial, expected_digest=expected_digest,
                redirect_validator=redirect_validator, permit_checker=permit_checker,
                response_callback=response_callback, response_headers_callback=response_headers_callback)
        finally:
            self._leave_route(permit, token, owned)

    def _download(self, url, headers, destination, max_bytes, stop_event, *,
                  retain_partial=False, expected_digest='', redirect_validator=None,
                  permit_checker=None, response_callback=None, response_headers_callback=None):
        failures: list[tuple[str, BaseException]] = []
        pinned = (["httpx"] if retain_partial and destination.exists()
                  and _partial_metadata_path(destination).is_file() and "httpx" in self.backends else None)
        for turn, context in self._backend_turns(stop_event, permit_checker, pinned=pinned,
                response_callback=response_callback, response_headers_callback=response_headers_callback):
            name = turn.name
            backend = self.backends[name]
            start_count = len(failures)
            started = time.monotonic() if getattr(self, 'error_run', None) else 0.0
            try:
                kwargs = ({"redirect_validator": redirect_validator}
                          if redirect_validator is not None else {})
                if _valid_cdx_digest(expected_digest):
                    kwargs["expected_digest"] = expected_digest
                if name == "httpx" and retain_partial:
                    kwargs.pop("expected_digest", None)
                    response = backend.download(
                        url, headers, destination, max_bytes, stop_event,
                        retain_partial=True, expected_digest=expected_digest, **kwargs,
                    )
                else:
                    response = backend.download(url, headers, destination, max_bytes, stop_event, **kwargs)
                self._note_status(url, response)
                if _backend_controls.get().response_status is None:
                    self._backend_reachable(turn)
                if 200 <= response.status < 300:
                    replay_timeout()
                return response
            except RedirectPolicyError as exc:
                self._note_failure(turn, url, exc, started, phase='redirect_policy', expected_digest=expected_digest)
                if _backend_controls.get().on_headers is not None:
                    self._backend_result(turn, True, replied=True)
                raise
            except ReplayPauseInterrupted as exc:
                self._note_failure(turn, url, exc, started, phase='interrupted_by_pause', expected_digest=expected_digest)
                self._backend_result(turn, None)
                with self.condition:
                    self.interrupted_by_pause += 1
                raise
            except ReplayTurnExpired as exc:
                self._note_failure(turn, url, exc, started, phase='replay_deadline', expected_digest=expected_digest)
                self._interrupted_failure(turn, exc)
                self._backend_result(turn, None)
                raise
            except (PermitRevoked, Stopped, ReplayDispatchDeferred, ReplayTurnInterrupted):
                self._backend_result(turn, None)
                raise
            except OSError as exc:
                if exc.errno in {28, 122} or getattr(exc, "winerror", None) in {39, 112}:
                    self._backend_result(turn, None)
                    raise
                failures.append((name, _response_error(exc)))
            except RuntimeError as exc:
                if str(exc).startswith("response exceeds") or "too many redirects" in str(exc):
                    # Local response-policy refusal means the route answered.
                    # Release an exclusive recovery probe before propagating.
                    self._backend_result(turn, None)
                    raise
                failures.append((name, _response_error(exc)))
            except Exception as exc:
                failures.append((name, _response_error(exc)))
            finally:
                if len(failures) > start_count:
                    self._note_failure(turn, url, failures[-1][1], started, expected_digest=expected_digest)
                had_headers = _backend_controls.get().response_status is not None
                _backend_controls.reset(context)
            partial_ready = bool(retain_partial and _partial_metadata_path(destination).is_file()
                                 and destination.is_file())
            if not partial_ready:
                destination.unlink(missing_ok=True)
            last_error = failures[-1][1]
            self._interrupted_failure(turn, last_error)
            pool_timeout = is_transport_pool_timeout(last_error)
            if replay_turn.get() is not None and is_transport_timeout(last_error):
                try:
                    replay_timeout()
                except ReplayPauseInterrupted as exc:
                    self._backend_result(turn, None)
                    with self.condition:
                        self.interrupted_by_pause += 1
                    raise exc from last_error
                except ReplayTurnExpired as exc:
                    self._backend_result(turn, None)
                    raise exc from last_error
            route_setup_failure = self._route_failure(turn, last_error)
            self._backend_result(turn, None if route_setup_failure or had_headers or partial_ready or pool_timeout or (is_transport_read_timeout(last_error)
                                     and not getattr(last_error, "response_started", False))
                                 else not is_transport_connection_failure(last_error))
            if is_transport_connection_refused(last_error) and self.callback:
                self._refusal_notice(name, f"Network backend {name} was refused during connection setup; capture requeued for recovery…")
            if (partial_ready or pool_timeout or getattr(last_error, "response_started", False)
                    or isinstance(last_error, IncompleteRepresentationError)
                    or is_transport_connection_refused(last_error) or route_setup_failure):
                break
            if is_transport_read_timeout(last_error):
                if self.callback:
                    self.callback(
                        f"Network backend {name} reached Wayback but the response timed out; "
                        "requeueing without repeating the full timeout on every backend…"
                    )
                break
            if self.callback:
                stage = ("connection setup" if is_transport_connection_failure(last_error)
                         else "response transfer or TLS handling")
                self.callback(f"Network backend {name} failed during {stage}; checking another connection method…")
        raise TransportExhaustedError(url, failures)
