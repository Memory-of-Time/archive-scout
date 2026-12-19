from __future__ import annotations

import random
import errno
from contextlib import nullcontext, contextmanager
import gzip
import io
import zlib
import re
import threading
import time
import urllib.parse
from dataclasses import dataclass
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Callable, Iterable, TypeAlias

import httpx
import urllib3

from ..constants import RETRYABLE_STATUS
from ..downloads.rate_limit import FixedRateLimiter, SharedHostGate
from ..events import Stopped
from ..json_codec import JSONDecodeErrors, loads as json_loads
from ..network.replay_turn import (
    ReplayDispatchDeferred, ReplayPauseInterrupted, ReplayTurnExpired, ReplayTurnInterrupted, replay_timeout, replay_turn,
)
from ..network.transports import (
    RedirectPolicyError,
    PermitRevoked,
    ResilientTransport,
    TransportExhaustedError,
    IncompleteRepresentationError,
    normalize_transport_error,
    is_transport_connection_failure,
    is_transport_read_timeout,
    is_transport_timeout,
    exception_chain,
)
from ..runtime import ensure_frozen_bundle_available, frozen_bundle_error_from_exception, is_missing_frozen_bundle_error
from ..utils import clean_space


class TransientRequestError(RuntimeError):
    def __init__(
        self,
        message: str,
        *,
        status: int | None = None,
        timed_out: bool = False,
        read_timed_out: bool = False,
        connection_failed: bool = False,
        splittable: bool = False,
        endpoint: str | None = None,
        response_started: bool = False,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.read_timed_out = bool(read_timed_out)
        self.connection_failed = bool(connection_failed)
        self.timed_out = bool(timed_out or read_timed_out)
        self.splittable = splittable
        self.endpoint = endpoint
        self.response_started = bool(response_started)


class MalformedCDXResponse(TransientRequestError):
    """A successful CDX response whose body cannot be parsed safely."""


class ResponseByteBudgetExceeded(TransientRequestError):
    """A transport rejected a response for exceeding its byte limit."""


class DecodedByteBudgetExceeded(MalformedCDXResponse):
    """A valid compressed stream exceeded its decoded byte limit."""


def summarize_cdx_error(error: BaseException, limit: int = 260) -> str:
    """Keep a bounded underlying reason visible without logging query URLs."""
    chain = list(exception_chain(error))
    leaf = chain[-1] if chain else error
    message = re.sub(r'https?://[^\s<>"\']+', '[URL]', str(leaf))
    return (type(leaf).__name__ + ': ' + clean_space(message))[:limit]


class PermanentRequestError(RuntimeError):
    """A deterministic HTTP rejection that should not enter transient retry loops."""

    def __init__(self, message: str, *, status: int, category: str = "http_client_error") -> None:
        super().__init__(message)
        self.status = int(status)
        self.category = category

    def invalid_index_target(self) -> bool:
        return self.status == 400 and (self.category == "invalid_index_target" or
            (self.category == "http_client_error" and any(term in str(self).casefold()
             for term in ("invalid target", "invalid host", "invalid domain"))))


def _permanent_http_rejection(status, url, headers, preview=b""):
    """Keep streamed and in-memory HTTP outcomes identical and evidence based."""
    runtime_error = str(headers.get('x-archive-wayback-runtime-error')
                        or headers.get('X-Archive-Wayback-Runtime-Error') or '')
    try:
        body_preview = bytes(preview[:4096]).decode('utf-8', 'ignore')
    except Exception:
        body_preview = ''
    combined = (runtime_error + ' ' + body_preview).casefold()
    if status == 403 and 'robots.txt' in combined:
        category = 'robots_blocked'
    elif status == 403 and ('blocked site error' in combined or 'excluded from the wayback machine' in combined):
        category = 'wayback_excluded'
    elif status == 403:
        category = 'wayback_forbidden'
    elif status == 400 and any(word in combined for word in
            ("patternsyntaxexception", "invalid filter", "invalid regex", "unknown field", "invalid parameter")):
        category = 'invalid_index_parameters'
    elif status == 400 and any(word in combined for word in
            ("invalid url", "invalid host", "invalid domain", "invalid target", "malformed url")):
        category = 'invalid_index_target'
    elif status == 404:
        category = 'missing_capture'
    else:
        category = 'http_client_error'
    detail = clean_space(runtime_error)[:300]
    suffix = f" — {detail}" if detail else ''
    return PermanentRequestError(f"HTTP {status}: {url}{suffix}", status=status, category=category)


def _recovery_replay_endpoint(url):
    """Only an actual Wayback replay, never an external redirect target."""
    try:
        parsed = urllib.parse.urlsplit(url)
        return (parsed.scheme == 'https' and parsed.hostname == 'web.archive.org'
                and parsed.port in (None, 443) and parsed.username is None
                and bool(re.match(r'^/web/\d{14}[a-z_]*/https?://', parsed.path, re.I)))
    except (ValueError, TypeError):
        return False


def _qualified_missing_replay(response, rejection):
    # A proxy or external destination can also return a 404.
    fields = {str(k).casefold(): str(v) for k, v in response.headers.items()}
    return (rejection.status == 404 and rejection.category == 'missing_capture'
            and _recovery_replay_endpoint(response.final_url)
            and 'retry-after' not in fields
            and bool('not archived' in fields.get('x-archive-wayback-runtime-error', '').casefold()
                     or (fields.get('x-app-server') and (
                         'x-archive-orig-date' in fields or 'x-archive-src' in fields
                         or 'memento-datetime' in fields))))


class RateLimitDeferred(TransientRequestError):
    """Raised only after an optional server-directed wait budget is exhausted."""

    def __init__(self, message: str, *, status: int = 429, waited: float = 0.0,
                 not_before_epoch: float | None = None) -> None:
        super().__init__(message, status=status, splittable=False)
        self.waited = float(waited)
        self.not_before_epoch = not_before_epoch


CDXRow: TypeAlias = tuple[str, str, str, str, str, str]


@dataclass(slots=True)
class CDXRows:
    """Compact CDX rows in timestamp/original/mimetype/status/digest/length order."""

    rows: list[CDXRow]
    resume_key: str | None = None
    endpoint: str = ""
    empty_text_body: bool = False


def is_timeout_error(exc: BaseException) -> bool:
    if isinstance(exc, TransportExhaustedError):
        return exc.timed_out
    current: BaseException | None = exc
    visited: set[int] = set()
    timeout_types = (
        TimeoutError,
        httpx.TimeoutException,
        urllib3.exceptions.TimeoutError,
        urllib3.exceptions.ReadTimeoutError,
        urllib3.exceptions.ConnectTimeoutError,
    )
    while current is not None and id(current) not in visited:
        visited.add(id(current))
        if isinstance(current, timeout_types) and not isinstance(current, urllib3.exceptions.NewConnectionError):
            return True
        reason = getattr(current, "reason", None)
        if isinstance(reason, BaseException) and reason is not current:
            current = reason
            continue
        current = current.__cause__ or current.__context__
    return False


class HttpClient:
    """Wayback-aware HTTP client with independent connection fallbacks.

    The retry policy, shared 429 circuit, and fixed user-selected pacing remain in
    this class. Actual I/O is delegated to a persistent transport that can switch
    between httpx, urllib3, and the operating system's curl stack after genuine
    connection failures. An HTTP response never causes a backend switch; it is
    handled here so all workers follow the same Wayback policy.
    """

    @property
    def stop_event(self):
        local = getattr(self, '_cancellation_local', None)
        return getattr(local, 'event', None) or self._stop_event

    @stop_event.setter
    def stop_event(self, event):
        self._stop_event = event

    @contextmanager
    def cancellation_scope(self, cancel):
        """Cancel one page pool's waits without setting the user's Stop event."""
        if not hasattr(self, '_cancellation_local'):
            self._cancellation_local = threading.local()
        parent = self.stop_event
        class ScopedStop:
            def is_set(self):
                return parent.is_set() or cancel.is_set()

            def wait(self, timeout=None):
                deadline = None if timeout is None else time.monotonic() + max(0, timeout)
                while not self.is_set():
                    remaining = 0.05 if deadline is None else deadline - time.monotonic()
                    if remaining <= 0:
                        break
                    cancel.wait(min(0.05, remaining))
                return self.is_set()
        previous = getattr(self._cancellation_local, 'event', None)
        self._cancellation_local.event = ScopedStop()
        try:
            yield
        finally:
            self._cancellation_local.event = previous

    def __init__(
        self,
        limiter: FixedRateLimiter,
        retries: int,
        timeout: float,
        user_agent: str,
        stop_event: threading.Event,
        retry_callback: Callable[[int, int, str, float], None] | None = None,
        *,
        connect_timeout: float | None = None,
        read_timeout: float | None = None,
        pool_size: int = 4,
        host_gate: SharedHostGate | None = None,
        rate_limit_attempts: int = 0,
        rate_limit_max_wait: float = 0.0,
        network_backend: str = "auto",
        trust_environment: bool = True,
        network_callback: Callable[[str], None] | None = None,
        transport: ResilientTransport | None = None,
        coordinated_connection_recovery: bool = False,
        connection_failure_threshold: int = 3,
        connection_retry_seconds: float = 3.0,
        response_callback: Callable[[dict], None] | None = None,
    ) -> None:
        self.limiter = limiter
        self.retries = max(1, int(retries))
        self.timeout = max(1.0, float(timeout))
        self.connect_timeout = max(1.0, float(connect_timeout if connect_timeout is not None else timeout))
        self.read_timeout = max(1.0, float(read_timeout if read_timeout is not None else timeout))
        self.user_agent = user_agent
        self.stop_event = stop_event
        self._cancellation_local = threading.local()
        self.retry_callback = retry_callback
        self.response_callback = response_callback
        self.host_gate = host_gate or SharedHostGate()
        self.coordinated_connection_recovery = bool(coordinated_connection_recovery)
        self.service_workers = max(1, int(pool_size))
        self.connection_failure_threshold = max(2, int(connection_failure_threshold))
        self.connection_retry_seconds = max(1.0, float(connection_retry_seconds))
        self.rate_limit_attempts = max(1, int(rate_limit_attempts or 4))
        self.rate_limit_max_wait = max(0.0, float(rate_limit_max_wait))
        self.endpoint_lock = threading.Lock()
        self.endpoint_last_success: str | None = None
        self.endpoint_cooldown_until: dict[str, float] = {}
        self.transport = transport or ResilientTransport(
            pool_size=max(1, int(pool_size)),
            connect_timeout=self.connect_timeout,
            read_timeout=self.read_timeout,
            mode=network_backend,
            trust_env=trust_environment,
            callback=network_callback,
        )
        if isinstance(self.transport, ResilientTransport):
            self.transport.physical_pacer = limiter
            if transport is None:
                self.transport.BACKEND_RECOVERY_SECONDS = self.connection_retry_seconds
                self.transport.CONNECTION_FAILURE_THRESHOLD = self.connection_failure_threshold

    def close(self) -> None:
        self.transport.close()

    def _observe_response(self, response, url, gate_wait, turn_seconds, pause_seconds=0):
        if self.response_callback is not None:
            try:
                self.response_callback({
                    'status': int(response.status), 'url': url, 'backend': response.backend,
                    'retry_after': str(response.headers.get('retry-after', response.headers.get('Retry-After', '')))[:100],
                    'pause_seconds': pause_seconds, 'gate_wait_seconds': gate_wait,
                    'request_turn_seconds': turn_seconds,
                    'backend_elapsed_seconds': float(response.elapsed),
                    'encoding_recovery': response.headers.get('x-archive-scout-encoding-recovery', ''),
                    'decoded_bytes': int(getattr(response, 'bytes_written',
                        len(getattr(response, 'data', b'')))),
                })
            except Exception:
                pass  # Diagnostics cannot alter acquisition or retry outcomes.

    def _observe_rejected_response(self, error, url, backend="") -> bool:
        detail = next((item.transfer_diagnostic for item in exception_chain(error)
                       if hasattr(item, 'transfer_diagnostic')), {})
        if detail.get('response_status') is None:
            return False
        if self.response_callback is not None:
            try:
                self.response_callback({'status': int(detail['response_status']),
                    'url': url, 'backend': backend, 'validation_rejected': True,
                    'decoded_bytes': int(detail.get('decoded_bytes_received', 0))})
            except Exception:
                pass
        return True

    def _received_headers(self, permit, status):
        if isinstance(self.host_gate, SharedHostGate):
            self.host_gate.note_response_headers(permit, status)
        if status in {429, 503} or 300 <= status < 400:
            return
        self.host_gate.finish_request(permit, recovered=status < 500)
        if self.coordinated_connection_recovery:
            self.host_gate.connection_success()

    def _credit_replay_recovery(self, turn, permit, status):
        if (turn is not None and isinstance(self.host_gate, SharedHostGate)
                and permit is not None and not turn.recovery_credited):
            turn.recovery_credited = True
            self.host_gate.note_service_response(permit, status)

    def note_validated_replay(self, response):
        """After exact replay/body validation, not headers or DB save count."""
        turn = replay_turn.get()
        if turn is not None and _recovery_replay_endpoint(response.get('final_url', '')):
            status = int(response['status'])
            if 200 <= status < 300:
                self._credit_replay_recovery(turn, turn.recovery_permit, status)

    def _received_control_headers(self, permit, status, fields, observed, *, url, download=False):
        """Apply a real service restriction at headers, before reading its body.

        The per-call receipt prevents applying the same restriction again on
        return.  It survives truncated bodies and pause classification; neither
        can erase a server control that has already closed the shared gate.
        """
        retry_header = fields.get('retry-after') or fields.get('Retry-After')
        wait_seconds = 0.0
        retry_after = parse_retry_after(retry_header)
        if status == 429 or (status == 503 and retry_after is not None):
            wait_seconds = self.host_gate.pause_for_rate_limit(retry_after, f'HTTP {status}')
        elif status == 503 and isinstance(self.host_gate, SharedHostGate):
            wait_seconds = self.host_gate.replay_service_unavailable(permit, url, self.service_workers)
        else:
            return
        observed.update(status=int(status), wait_seconds=wait_seconds,
                        deadline=time.monotonic()+max(0.0, float(wait_seconds)))

    def _remaining_control_pause(self, observed):
        remaining = getattr(self.host_gate, 'remaining', None)
        if callable(remaining):
            return remaining()
        # Legacy injected gates expose the pause duration, but no live shared
        # deadline. Age the original receipt rather than restart that duration
        # when a delayed response body returns.
        return max(0.0, observed['deadline']-time.monotonic())

    def _restriction_deadline(self):
        # Older injected gates implement only admission/pause/finish. Keep that
        # supported contract; only a gate exposing its remaining restriction can
        # provide an authoritative absolute deadline for the persistent owner.
        remaining = getattr(self.host_gate, 'remaining', None)
        return time.time() + max(0.0, float(remaining())) if callable(remaining) else None

    def _finish_failed_transport_turn(self, exc, url, permit, *, splittable):
        """Persistent owners retry failed turns; do not multiply physical trials."""
        if any(isinstance(normalize_transport_error(error), IncompleteRepresentationError)
               or getattr(error, "response_started", False) for _, error in exc.failures):
            # The server answered. A bad body is not a failed connectivity probe.
            for backend, error in exc.failures:
                self._observe_rejected_response(error, url, backend)
            self.host_gate.finish_request(permit, recovered=True)
            if self.coordinated_connection_recovery:
                self.host_gate.connection_success()
            timed_out = bool(exc.timed_out or exc.read_timed_out or any(
                is_transport_timeout(error) for _, error in exc.failures))
            error_class = TransientRequestError if timed_out or not splittable else MalformedCDXResponse
            failure = error_class(
                f"{'response body timed out' if timed_out else 'representation failure'} for {url}: {exc}",
                timed_out=timed_out, read_timed_out=timed_out,
                splittable=splittable,
            )
            failure.response_started = True
            raise failure from exc
        if exc.connection_failed:
            self.host_gate.finish_request(permit, recovered=False)
            if self.coordinated_connection_recovery:
                self.host_gate.connection_failed(url, self.connection_failure_threshold,
                                                 self.connection_retry_seconds)
            raise TransientRequestError(f"connection turn failed for {url}: {exc}",
                connection_failed=True, timed_out=exc.timed_out,
                read_timed_out=exc.read_timed_out, splittable=splittable) from exc

    def get(self, url: str, max_bytes: int, accept: str = "*/*", *, redirect_validator=None) -> dict:
        headers = {
            "User-Agent": self.user_agent,
            "Accept": accept,
            "Accept-Encoding": "gzip, deflate",
            "Connection": "keep-alive",
            "Accept-Language": "en-US,en;q=0.8",
        }
        ensure_frozen_bundle_available()
        generic_attempt = 0
        rate_attempt = 0
        total_rate_wait = 0.0
        gate_deadline = time.monotonic() + (self.rate_limit_max_wait or 300.0)

        while True:
            ensure_frozen_bundle_available()
            gate_started = time.monotonic()
            permit = (self.host_gate.acquire_request(self.stop_event, deadline=gate_deadline)
                      if isinstance(self.host_gate, SharedHostGate)
                      else self.host_gate.acquire_request(self.stop_event))
            turn_started = time.monotonic()
            header_control = {}
            try:
                with (nullcontext() if isinstance(self.transport, ResilientTransport)
                      else self.limiter.slot(self.stop_event)):
                    if not self.host_gate.permit_is_current(permit):
                        self.host_gate.finish_request(permit, recovered=False)
                        continue
                    options = {"redirect_validator": redirect_validator} if redirect_validator is not None else {}
                    if isinstance(self.transport, ResilientTransport):
                        options["permit_checker"] = lambda: self.host_gate.permit_is_current(permit)
                        options["response_callback"] = lambda status: self._received_headers(permit, status)
                        options["response_headers_callback"] = lambda status, fields: self._received_control_headers(
                            permit, status, fields, header_control, url=url)
                    response = self.transport.request(url, headers, max_bytes, self.stop_event, **options)
                status = int(response.status)

                retry_after_header = response.headers.get("retry-after") or response.headers.get("Retry-After")
                if status in (429, 503) and not header_control:
                    self._received_control_headers(permit, status, response.headers, header_control, url=url)
                if status == 429 or (status == 503 and header_control.get("wait_seconds", 0) > 0):
                    retry_after = parse_retry_after(retry_after_header)
                    rate_attempt += 1
                    wait_seconds = (self._remaining_control_pause(header_control) if header_control.get('status') == status else
                                    self.host_gate.pause_for_rate_limit(retry_after, f"HTTP {status}"))
                    total_rate_wait += wait_seconds
                    if self.retry_callback:
                        self.retry_callback(
                            rate_attempt,
                            self.rate_limit_attempts,
                            f"HTTP {status}; all Wayback requests paused",
                            wait_seconds,
                        )
                    attempts_exhausted = _recovery_replay_endpoint(url) or self.rate_limit_attempts > 0 and rate_attempt >= self.rate_limit_attempts
                    wait_exhausted = self.rate_limit_max_wait > 0 and total_rate_wait > self.rate_limit_max_wait
                    if attempts_exhausted or wait_exhausted:
                        raise RateLimitDeferred(
                            f"Wayback continued returning HTTP {status} after {rate_attempt} coordinated pauses. Progress was saved for resume.",
                            status=status,
                            waited=total_rate_wait,
                            not_before_epoch=self._restriction_deadline(),
                        )
                    continue

                self.host_gate.finish_request(permit, recovered=status < 500)
                if self.coordinated_connection_recovery:
                    self.host_gate.connection_success()

                if status >= 400:
                    if status not in RETRYABLE_STATUS:
                        rejection = _permanent_http_rejection(status, url, response.headers, response.data)
                        if (status == 404 and _recovery_replay_endpoint(url)
                                and not _qualified_missing_replay(response, rejection)):
                            raise TransientRequestError("Unattributed replay 404; retained for retry", status=404)
                        raise rejection
                    generic_attempt += 1
                    if (status == 503 and _recovery_replay_endpoint(url)) or generic_attempt >= self.retries:
                        raise TransientRequestError(
                            f"HTTP {status} after {self.retries} attempts: {url}",
                            status=status,
                            splittable=status in {408, 500, 502, 503, 504},
                        )
                    self.retry_wait(generic_attempt - 1, f"HTTP {status}", parse_retry_after(retry_after_header))
                    continue

                return {
                    "data": response.data,
                    "status": status,
                    "headers": response.headers,
                    "final_url": response.final_url,
                    "backend": response.backend,
                    "elapsed": response.elapsed,
                }
            except RedirectPolicyError:
                # The archive answered; a local destination policy refusal is
                # not an outage and must release a successful recovery probe.
                self.host_gate.finish_request(permit, recovered=True)
                if self.coordinated_connection_recovery:
                    self.host_gate.connection_success()
                raise
            except PermitRevoked:
                self.host_gate.finish_request(permit, recovered=False)
                continue
            except (RateLimitDeferred, Stopped):
                self.host_gate.finish_request(permit, recovered=False)
                raise
            except ReplayPauseInterrupted:
                self.host_gate.finish_request(permit, recovered=False)
                raise
            except RuntimeError as exc:
                if isinstance(exc, TransportExhaustedError):
                    self._finish_failed_transport_turn(exc, url, permit, splittable=True)
                self.host_gate.finish_request(permit, recovered=False)
                if isinstance(exc, TransientRequestError):
                    raise
                if is_missing_frozen_bundle_error(exc):
                    raise frozen_bundle_error_from_exception(exc) from exc
                # TransportExhaustedError subclasses RuntimeError so it must be
                # handled before deterministic local RuntimeError failures.
                if isinstance(exc, TransportExhaustedError):
                    timed_out = is_timeout_error(exc)
                    read_timed_out = bool(getattr(exc, "read_timed_out", False))
                    generic_attempt += 1
                    if generic_attempt >= self.retries:
                        raise TransientRequestError(
                            f"network failure for {url}: {exc}",
                            timed_out=timed_out,
                            read_timed_out=read_timed_out,
                            connection_failed=bool(getattr(exc, "connection_failed", False)),
                            splittable=True,
                        ) from exc
                    self.retry_wait(generic_attempt - 1, "read timeout" if timed_out else str(exc))
                    continue
                if str(exc).startswith("response exceeds"):
                    # A valid CDX query can exceed the current response budget when
                    # historical URLs are unusually long. Treat this as recoverable
                    # pressure so the indexer can halve the page and/or split the
                    # saved date window instead of terminating near a 50k boundary.
                    raise ResponseByteBudgetExceeded(
                        f"CDX response was larger than the safe in-memory budget for {url}: {exc}",
                        splittable=True,
                    ) from exc
                # Malformed URLs and other deterministic local validation errors
                # remain permanent and should not enter the network retry queue.
                raise
            except (httpx.HTTPError, urllib3.exceptions.HTTPError, TimeoutError, OSError) as exc:
                self.host_gate.finish_request(permit, recovered=False)
                if is_missing_frozen_bundle_error(exc):
                    raise frozen_bundle_error_from_exception(exc) from exc
                timed_out = is_timeout_error(exc)
                read_timed_out = is_transport_read_timeout(exc)
                generic_attempt += 1
                if generic_attempt >= self.retries:
                    raise TransientRequestError(
                        f"network failure for {url}: {exc}",
                        timed_out=timed_out,
                        read_timed_out=read_timed_out,
                        connection_failed=is_transport_connection_failure(exc),
                        splittable=True,
                    ) from exc
                self.retry_wait(generic_attempt - 1, "read timeout" if timed_out else str(exc))
            except Exception:
                # Do not leave a recovery probe marked in-flight when a local
                # parser/validation defect escapes the network categories above.
                self.host_gate.finish_request(permit, recovered=False)
                raise

    @staticmethod
    def _discard_untracked_partial(destination: Path) -> None:
        from ..network.transports import _partial_metadata_path
        if destination.exists() and not _partial_metadata_path(destination).is_file():
            destination.unlink(missing_ok=True)

    def download_to_path(
        self,
        url: str,
        destination: Path,
        max_bytes: int,
        accept: str = "*/*",
        *, expected_digest: str = "", redirect_validator=None,
        retain_partial: bool = True, identity_encoding: bool = False,
    ) -> dict:
        """Stream a response to disk; only media may retain validated partials."""
        headers = {
            "User-Agent": self.user_agent,
            "Accept": accept,
            "Accept-Encoding": "identity" if identity_encoding else "gzip, deflate",
            "Connection": "keep-alive",
            "Accept-Language": "en-US,en;q=0.8",
        }
        ensure_frozen_bundle_available()
        generic_attempt = 0
        rate_attempt = 0
        total_rate_wait = 0.0
        gate_deadline = time.monotonic() + (self.rate_limit_max_wait or 300.0)
        destination = Path(destination)
        turn = replay_turn.get()

        while True:
            ensure_frozen_bundle_available()
            from ..network.transports import _partial_metadata_path
            if destination.exists() and not _partial_metadata_path(destination).is_file():
                destination.unlink(missing_ok=True)
            gate_started = time.monotonic()
            if turn is not None and isinstance(self.host_gate, SharedHostGate):
                permit = self.host_gate.acquire_request(self.stop_event, wait=False)
                if permit is None:
                    if turn.physical_request_calls > 0:
                        raise ReplayTurnInterrupted("text replay interrupted by shared admission; retry scheduled")
                    raise ReplayDispatchDeferred("Wayback gate is waiting for recovery")
            else:
                permit = (self.host_gate.acquire_request(self.stop_event, deadline=gate_deadline)
                          if isinstance(self.host_gate, SharedHostGate)
                          else self.host_gate.acquire_request(self.stop_event))
            turn_started = time.monotonic()
            header_control = {}
            try:
                with (nullcontext() if isinstance(self.transport, ResilientTransport)
                      else self.limiter.slot(self.stop_event)):
                    if not self.host_gate.permit_is_current(permit):
                        self.host_gate.finish_request(permit, recovered=False)
                        continue
                    if isinstance(self.transport, ResilientTransport):
                        response = self.transport.download(
                            url, headers, destination, max_bytes, self.stop_event,
                            retain_partial=retain_partial, expected_digest=expected_digest,
                            response_callback=lambda status: self._received_headers(permit, status),
                            response_headers_callback=lambda status, fields: self._received_control_headers(
                                permit, status, fields, header_control, url=url, download=True),
                            **({"redirect_validator": redirect_validator, "permit_checker":
                                lambda: self.host_gate.permit_is_current(permit)}
                               if redirect_validator else {"permit_checker":
                                lambda: self.host_gate.permit_is_current(permit)}),
                        )
                    else:
                        response = self.transport.download(
                            url, headers, destination, max_bytes, self.stop_event,
                            **({"redirect_validator": redirect_validator} if redirect_validator else {}),
                        )
                status = int(response.status)
                retry_after_header = response.headers.get("retry-after") or response.headers.get("Retry-After")
                retry_after = parse_retry_after(retry_after_header)
                if isinstance(self.host_gate, SharedHostGate) and not isinstance(self.transport, ResilientTransport):
                    self.host_gate.note_response_headers(permit, status)
                wait_seconds = 0.0
                if header_control.get('status') == status:
                    wait_seconds = self._remaining_control_pause(header_control) if header_control['wait_seconds'] > 0 else 0.0
                elif status == 429 or (status == 503 and retry_after is not None):
                    wait_seconds = self.host_gate.pause_for_rate_limit(retry_after, f"HTTP {status}")
                elif status == 503 and isinstance(self.host_gate, SharedHostGate):
                    wait_seconds = self.host_gate.replay_service_unavailable(permit, url, self.service_workers)
                if wait_seconds > 0:
                    self._discard_untracked_partial(destination)
                    rate_attempt += 1
                    self._observe_response(response, url, turn_started-gate_started,
                                           time.monotonic()-turn_started, wait_seconds)
                    total_rate_wait += wait_seconds
                    if self.retry_callback:
                        self.retry_callback(
                            rate_attempt, self.rate_limit_attempts,
                            f"HTTP {status}; all Wayback requests paused", wait_seconds,
                        )
                    raise RateLimitDeferred(
                        f"Wayback HTTP {status}; shared deadline recorded, progress retained.",
                        status=status, waited=total_rate_wait,
                        not_before_epoch=self._restriction_deadline(),
                    )

                self._observe_response(response, url, turn_started-gate_started,
                                       time.monotonic()-turn_started)
                self.host_gate.finish_request(permit, recovered=status < 500)
                if self.coordinated_connection_recovery:
                    self.host_gate.connection_success()
                if status >= 400:
                    self._discard_untracked_partial(destination)
                    if status not in RETRYABLE_STATUS:
                        rejection = _permanent_http_rejection(status, url, response.headers, response.preview)
                        if (status == 404 and _recovery_replay_endpoint(url)
                                and not _qualified_missing_replay(response, rejection)):
                            raise TransientRequestError("Unattributed replay 404; retained for retry", status=404)
                        if turn is not None and _qualified_missing_replay(response, rejection):
                            self._credit_replay_recovery(turn, permit, status)
                        raise rejection
                    generic_attempt += 1
                    if status == 503 or generic_attempt >= self.retries:
                        raise TransientRequestError(
                            f"HTTP {status} after {self.retries} attempts: {url}",
                            status=status, splittable=False,
                        )
                    self.retry_wait(generic_attempt - 1, f"HTTP {status}", retry_after)
                    continue

                if turn is not None:
                    turn.recovery_permit = (permit if 200 <= status < 300 and
                        not any(str(k).casefold() == 'retry-after' for k in response.headers)
                        else None)
                return {
                    "path": response.path,
                    "bytes": response.bytes_written,
                    "content_hash": response.content_hash,
                    "candidate_digest": getattr(response, "candidate_digest", ""),
                    "preview": response.preview,
                    "status": status,
                    "headers": response.headers,
                    "final_url": response.final_url,
                    "backend": response.backend,
                    "elapsed": response.elapsed,
                    "encoding_recovery": response.headers.get("x-archive-scout-encoding-recovery", ""),
                }
            except RedirectPolicyError:
                self._discard_untracked_partial(destination)
                self.host_gate.finish_request(permit, recovered=True)
                if self.coordinated_connection_recovery:
                    self.host_gate.connection_success()
                raise
            except PermitRevoked:
                self.host_gate.finish_request(permit, recovered=False)
                if turn is not None:
                    if turn.physical_request_calls > 0:
                        raise ReplayTurnInterrupted("text replay interrupted by shared admission; retry scheduled") from None
                    raise ReplayDispatchDeferred("Wayback gate changed before the physical request") from None
                continue
            except ReplayTurnExpired as exc:
                self._discard_untracked_partial(destination)
                reachable = self._observe_rejected_response(exc, url)
                self.host_gate.finish_request(permit, recovered=reachable)
                if reachable and self.coordinated_connection_recovery:
                    self.host_gate.connection_success()
                raise
            except (RateLimitDeferred, Stopped):
                self._discard_untracked_partial(destination)
                self.host_gate.finish_request(permit, recovered=False)
                raise
            except ReplayPauseInterrupted:
                self._discard_untracked_partial(destination)
                self.host_gate.finish_request(permit, recovered=False)
                raise
            except RuntimeError as exc:
                self._discard_untracked_partial(destination)
                if isinstance(exc, TransportExhaustedError):
                    self._finish_failed_transport_turn(exc, url, permit, splittable=False)
                self.host_gate.finish_request(permit, recovered=False)
                if isinstance(exc, TransientRequestError):
                    raise
                if is_missing_frozen_bundle_error(exc):
                    raise frozen_bundle_error_from_exception(exc) from exc
                if isinstance(exc, TransportExhaustedError):
                    timed_out = is_timeout_error(exc)
                    read_timed_out = bool(getattr(exc, "read_timed_out", False))
                    generic_attempt += 1
                    if generic_attempt >= self.retries:
                        raise TransientRequestError(
                            f"network failure for {url}: {exc}",
                            timed_out=timed_out, read_timed_out=read_timed_out,
                            connection_failed=bool(getattr(exc, "connection_failed", False)),
                            splittable=False,
                        ) from exc
                    self.retry_wait(generic_attempt - 1, "read timeout" if timed_out else str(exc))
                    continue
                raise
            except (httpx.HTTPError, urllib3.exceptions.HTTPError, TimeoutError, OSError) as exc:
                self._discard_untracked_partial(destination)
                self.host_gate.finish_request(permit, recovered=False)
                if isinstance(exc, OSError) and (exc.errno in {errno.ENOSPC, getattr(errno, "EDQUOT", -1)}
                    or getattr(exc, "winerror", None) in {39, 112}):
                    raise  # local storage blockage is not a remote retry
                if is_missing_frozen_bundle_error(exc):
                    raise frozen_bundle_error_from_exception(exc) from exc
                timed_out = is_timeout_error(exc)
                read_timed_out = is_transport_read_timeout(exc)
                generic_attempt += 1
                if generic_attempt >= self.retries:
                    raise TransientRequestError(
                        f"network failure for {url}: {exc}", timed_out=timed_out,
                        read_timed_out=read_timed_out,
                        connection_failed=is_transport_connection_failure(exc),
                        splittable=False,
                    ) from exc
                self.retry_wait(generic_attempt - 1, "read timeout" if timed_out else str(exc))
            except Exception:
                self._discard_untracked_partial(destination)
                self.host_gate.finish_request(permit, recovered=False)
                raise

    def get_json(self, url: str, params: list[tuple[str, str]], max_bytes: int = 64 * 1024 * 1024) -> object:
        return self.get_json_any((url,), params, max_bytes=max_bytes)

    def _ordered_endpoints(self, urls: Iterable[str]) -> list[str]:
        endpoints = list(dict.fromkeys(str(url) for url in urls if str(url).strip()))
        now = time.monotonic()
        with self.endpoint_lock:
            preferred = self.endpoint_last_success
            active = [url for url in endpoints if self.endpoint_cooldown_until.get(url, 0.0) <= now]
        if not active:
            active = endpoints
        if preferred in active:
            active.remove(preferred)
            active.insert(0, preferred)
        return active

    def _remember_endpoint_success(self, endpoint: str) -> None:
        with self.endpoint_lock:
            self.endpoint_last_success = endpoint
            self.endpoint_cooldown_until.pop(endpoint, None)

    def _remember_endpoint_failure(self, endpoint: str) -> None:
        with self.endpoint_lock:
            self.endpoint_cooldown_until[endpoint] = time.monotonic() + 20.0

    def _report_cdx_endpoint_failure(
        self, endpoint: str, failure: BaseException, next_endpoint: str | None, elapsed: float
    ) -> None:
        if not self.retry_callback:
            return
        status = getattr(failure, "status", None)
        reason = f"HTTP {status}" if status else type(failure).__name__
        detail = summarize_cdx_error(failure)
        next_step = f"trying {next_endpoint}" if next_endpoint else "all configured services exhausted"
        self.retry_callback(1, 1, (
            f"CDX endpoint attempt failed: {endpoint}; {reason}: {detail}; "
            f"elapsed {elapsed:.1f}s; {next_step} (indexing checkpoint retained)"
        ), 0.0)

    @staticmethod
    def _cdx_format_attempts(endpoint: str, prefer_text: bool) -> tuple[str, str]:
        """Choose the native Timemap representation before trying an alternative.

        Timemap /json endpoints may ignore output=txt. Do not resend a
        successful inventory solely because its endpoint returned native JSON.
        """
        path = urllib.parse.urlsplit(endpoint).path.rstrip("/").casefold()
        if path.endswith("/web/timemap/json"):
            return ("json", "text")
        if path.endswith("/web/timemap/cdx"):
            return ("text", "json")
        return ("text", "json") if prefer_text else ("json", "text")

    @staticmethod
    def _cdx_json_body(data: bytes) -> bool:
        """Recognize a JSON body on a text-preferred endpoint without a re-GET."""
        if bytes(data[:2]) == b"\x1f\x8b":
            data = decode_cdx_encoded_body(data)
        if bytes(data[:2]) in (b"\xff\xfe", b"\xfe\xff"):
            # Text-preferred CDX endpoints sometimes return UTF-16 JSON.
            # Classify before routing into the line-oriented text parser.
            try:
                return data.decode("utf-16").lstrip("\ufeff \r\n\t").startswith(("[", "{"))
            except UnicodeError:
                return False
        prefix = bytes(data[:128]).removeprefix(b"\xef\xbb\xbf").lstrip(b" \r\n\t")
        return prefix.startswith((b"[", b"{"))

    def get_cdx_any(
        self,
        urls: Iterable[str],
        params: list[tuple[str, str]],
        max_bytes: int = 64 * 1024 * 1024,
        *,
        prefer_text: bool = False,
    ) -> object:
        endpoints = self._ordered_endpoints(urls)
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        failures: list[tuple[str, TransientRequestError]] = []
        text_params = cdx_text_fallback_params(params)

        for endpoint_index, endpoint in enumerate(endpoints):
            endpoint_started = time.monotonic()
            attempts = self._cdx_format_attempts(endpoint, prefer_text)
            first_error: BaseException | None = None
            for format_name in attempts:
                request_params = text_params if format_name == "text" else params
                full_url = endpoint + "?" + urllib.parse.urlencode(request_params, doseq=True)
                response_received = False
                try:
                    accept = "text/plain,*/*" if format_name == "text" else "application/json,text/plain,*/*"
                    response = self.get(full_url, max_bytes, accept)
                    response_received = True
                    if format_name == "text":
                        payload = (
                            parse_json_response(response["data"], endpoint)
                            if self._cdx_json_body(response["data"])
                            else parse_cdx_text_response(response["data"], endpoint, request_params)
                        )
                    else:
                        payload = parse_json_response(response["data"], endpoint)
                    self._remember_endpoint_success(endpoint)
                    return payload
                except MemoryError as exc:
                    raise TransientRequestError(
                        f"CDX parsing exceeded available memory at {endpoint}; retrying with smaller saved work",
                        splittable=True,
                        endpoint=endpoint,
                    ) from exc
                except MalformedCDXResponse as exc:
                    if any(isinstance(normalize_transport_error(error), IncompleteRepresentationError)
                           or getattr(error, 'response_started', False) for error in exception_chain(exc)):
                        self._remember_endpoint_failure(endpoint)
                        exc.endpoint = endpoint
                        raise
                    if response_received:
                        exc.response_started = True
                    first_error = first_error or exc
                    description = str(exc).casefold()
                    if any(token in description for token in
                           ("error page", "<!doctype", "<html", "bad gateway", "temporarily unavailable")):
                        # This is a service HTML/error response, not a choice
                        # of JSON vs text serialization. Try the next endpoint
                        # without issuing an identical query in the other format.
                        break
                    if self.retry_callback:
                        other = "JSON" if format_name == "text" else "line-oriented text"
                        self.retry_callback(1, 1, f"CDX {format_name} response invalid ({str(exc)[:130]}); retrying as {other}", 0.0)
                    continue
                except RateLimitDeferred:
                    # 429/503 is a shared Wayback-host condition, not an
                    # endpoint-specific response format problem. Do not retry
                    # multiple CDX URLs on the same blocked host.
                    self._remember_endpoint_failure(endpoint)
                    raise
                except TransientRequestError as exc:
                    first_error = first_error or exc
                    # Every configured CDX endpoint uses the same Wayback host.
                    # Once every independent transport fails during connection
                    # setup, trying two more paths on that host only multiplies a
                    # DNS/proxy/TLS failure. Return control to the saved operation
                    # queue immediately so it can retry briefly and pause cleanly.
                    if exc.connection_failed or "safe in-memory budget" in str(exc):
                        self._remember_endpoint_failure(endpoint)
                        exc.endpoint = endpoint
                        raise
                    # A read timeout means Wayback accepted the request but did
                    # not finish the body. Repeating the same expensive query
                    # against every endpoint multiplies the stall; let the page
                    # queue requeue or subdivide it immediately instead.
                    if exc.read_timed_out or exc.timed_out or (
                        exc.status in {502, 503, 504} and all(
                            urllib.parse.urlsplit(url).hostname == urllib.parse.urlsplit(endpoint).hostname
                            for url in endpoints
                        )
                    ):
                        self._remember_endpoint_failure(endpoint)
                        exc.endpoint = endpoint
                        raise
                    # Other transient failures may be endpoint-specific, so try
                    # the next service without reissuing another representation.
                    break
                except Stopped:
                    raise
                except RuntimeError as exc:
                    if str(exc).startswith("HTTP ") or str(exc).startswith("response exceeds"):
                        raise
                    first_error = first_error or exc
                    continue

            self._remember_endpoint_failure(endpoint)
            if isinstance(first_error, TransientRequestError):
                failure = first_error
            else:
                failure = MalformedCDXResponse(
                    f"CDX response was unusable at {endpoint}: {first_error}",
                    splittable=True,
                    endpoint=endpoint,
                )
            failure.endpoint = endpoint
            if response_received:
                failure.response_started = True
            failures.append((endpoint, failure))
            self._report_cdx_endpoint_failure(
                endpoint, failure, endpoints[endpoint_index + 1] if endpoint_index + 1 < len(endpoints) else None,
                time.monotonic() - endpoint_started,
            )

        timed_out = any(exc.timed_out for _, exc in failures)
        splittable = any(exc.splittable for _, exc in failures)
        summary = "; ".join(f"{endpoint}: {exc}" for endpoint, exc in failures)
        raise TransientRequestError(
            f"all CDX endpoints failed: {summary}",
            status=next((error.status for _, error in failures if error.status is not None), None),
            timed_out=timed_out,
            read_timed_out=any(exc.read_timed_out for _, exc in failures),
            connection_failed=bool(failures) and all(exc.connection_failed for _, exc in failures),
            response_started=any(exc.response_started for _, exc in failures),
            splittable=splittable or timed_out,
        ) from (failures[-1][1] if failures else None)

    def get_cdx_rows_any(
        self,
        urls: Iterable[str],
        params: list[tuple[str, str]],
        max_bytes: int = 64 * 1024 * 1024,
        *,
        prefer_text: bool = True,
    ) -> CDXRows:
        """Fetch CDX rows without constructing a second list of per-row dicts.

        Large 50,000-row responses previously existed simultaneously as raw
        bytes, one decoded string, a list-of-lists, and a list-of-dicts. That
        multiplication was the main source of the platform-dependent crashes
        near the first large page. This path parses directly into compact tuples.
        """
        # Keep compatibility with callers and tests that replace the public
        # get_cdx_any method. Production uses the compact direct parser below;
        # an overridden legacy method is converted once into compact rows.
        legacy_getter = getattr(type(self), "get_cdx_any")
        if (
            getattr(legacy_getter, "__module__", "") != __name__
            or getattr(legacy_getter, "__name__", "") != "get_cdx_any"
        ):
            payload = self.get_cdx_any(
                urls, params, max_bytes=max_bytes, prefer_text=prefer_text
            )
            return parse_cdx_rows_payload(payload)

        endpoints = self._ordered_endpoints(urls)
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        failures: list[tuple[str, TransientRequestError]] = []
        text_params = cdx_text_fallback_params(params)

        for endpoint_index, endpoint in enumerate(endpoints):
            endpoint_started = time.monotonic()
            attempts = self._cdx_format_attempts(endpoint, prefer_text)
            first_error: BaseException | None = None
            for format_name in attempts:
                request_params = text_params if format_name == "text" else params
                full_url = endpoint + "?" + urllib.parse.urlencode(request_params, doseq=True)
                response_received = False
                try:
                    accept = "text/plain,*/*" if format_name == "text" else "application/json,text/plain,*/*"
                    response = self.get(full_url, max_bytes, accept)
                    response_received = True
                    if format_name == "text":
                        result = (
                            parse_cdx_rows_payload(parse_json_response(response["data"], endpoint))
                            if self._cdx_json_body(response["data"])
                            else parse_cdx_text_rows(response["data"], endpoint, request_params)
                        )
                    else:
                        result = parse_cdx_rows_payload(parse_json_response(response["data"], endpoint))
                    result.endpoint = endpoint
                    self._remember_endpoint_success(endpoint)
                    return result
                except MemoryError as exc:
                    raise TransientRequestError(
                        f"CDX parsing exceeded available memory at {endpoint}; retrying with smaller saved work",
                        splittable=True,
                        endpoint=endpoint,
                    ) from exc
                except MalformedCDXResponse as exc:
                    if any(isinstance(normalize_transport_error(error), IncompleteRepresentationError)
                           or getattr(error, 'response_started', False) for error in exception_chain(exc)):
                        self._remember_endpoint_failure(endpoint)
                        exc.endpoint = endpoint
                        raise
                    if response_received:
                        exc.response_started = True
                    first_error = first_error or exc
                    description = str(exc).casefold()
                    if any(token in description for token in
                           ("error page", "<!doctype", "<html", "bad gateway", "temporarily unavailable")):
                        # This is a service HTML/error response, not a choice
                        # of JSON vs text serialization. Try the next endpoint
                        # without issuing an identical query in the other format.
                        break
                    if self.retry_callback:
                        other = "JSON" if format_name == "text" else "line-oriented text"
                        self.retry_callback(1, 1, f"CDX {format_name} response invalid ({str(exc)[:130]}); retrying as {other}", 0.0)
                    continue
                except RateLimitDeferred:
                    # 429/503 is a shared Wayback-host condition, not an
                    # endpoint-specific response format problem. Do not retry
                    # multiple CDX URLs on the same blocked host.
                    self._remember_endpoint_failure(endpoint)
                    raise
                except TransientRequestError as exc:
                    first_error = first_error or exc
                    if (
                        exc.connection_failed
                        or exc.read_timed_out
                        or exc.timed_out
                        or (exc.status in {502, 503, 504} and all(
                            urllib.parse.urlsplit(url).hostname == urllib.parse.urlsplit(endpoint).hostname
                            for url in endpoints
                        ))
                        or "safe in-memory budget" in str(exc)
                    ):
                        self._remember_endpoint_failure(endpoint)
                        exc.endpoint = endpoint
                        raise
                    break
                except Stopped:
                    raise
                except RuntimeError as exc:
                    if str(exc).startswith("HTTP ") or str(exc).startswith("response exceeds"):
                        raise
                    first_error = first_error or exc
                    continue

            self._remember_endpoint_failure(endpoint)
            failure = first_error if isinstance(first_error, TransientRequestError) else MalformedCDXResponse(
                f"CDX response was unusable at {endpoint}: {first_error}",
                splittable=True,
                endpoint=endpoint,
            )
            failure.endpoint = endpoint
            if response_received:
                failure.response_started = True
            failures.append((endpoint, failure))
            self._report_cdx_endpoint_failure(
                endpoint, failure, endpoints[endpoint_index + 1] if endpoint_index + 1 < len(endpoints) else None,
                time.monotonic() - endpoint_started,
            )

        timed_out = any(exc.timed_out for _, exc in failures)
        summary = "; ".join(f"{endpoint}: {exc}" for endpoint, exc in failures)
        raise TransientRequestError(
            f"all CDX endpoints failed: {summary}",
            status=next((error.status for _, error in failures if error.status is not None), None),
            timed_out=timed_out,
            read_timed_out=any(exc.read_timed_out for _, exc in failures),
            connection_failed=bool(failures) and all(exc.connection_failed for _, exc in failures),
            response_started=any(exc.response_started for _, exc in failures),
            splittable=timed_out or any(exc.splittable for _, exc in failures),
        ) from (failures[-1][1] if failures else None)

    def get_json_any(
        self,
        urls: Iterable[str],
        params: list[tuple[str, str]],
        max_bytes: int = 64 * 1024 * 1024,
    ) -> object:
        return self.get_cdx_any(urls, params, max_bytes=max_bytes, prefer_text=False)

    def retry_wait(self, attempt: int, reason: str, retry_after: float | None = None) -> None:
        wait_seconds = max(float(retry_after or 0), min(2.0, 0.25 * (attempt + 1)))
        if self.retry_callback:
            self.retry_callback(attempt + 2, self.retries, reason, wait_seconds)
        self.stop_event.wait(replay_timeout(wait_seconds))
        if self.stop_event.is_set():
            raise Stopped
        replay_timeout()

    def get_cdx_json_any(
        self,
        urls: Iterable[str],
        params: list[tuple[str, str]],
        max_bytes: int = 64 * 1024 * 1024,
    ) -> object:
        """Fetch one native JSON representation per endpoint.

        Numbered Timemap paging is a JSON protocol.  It must not turn one bad
        page into a second text request for the same page; the page scheduler
        owns retries and durable failed-page state.
        """
        return self._get_cdx_native_json(urls, params, max_bytes, compact=False)

    def get_cdx_json_rows_any(
        self,
        urls: Iterable[str],
        params: list[tuple[str, str]],
        max_bytes: int = 64 * 1024 * 1024,
    ) -> CDXRows:
        """Compact-row native JSON fetch used by numbered Timemap pages."""
        result = self._get_cdx_native_json(urls, params, max_bytes, compact=True)
        if not isinstance(result, CDXRows):
            raise RuntimeError("native CDX JSON row parser returned an unexpected result")
        return result

    def _get_cdx_native_json(
        self,
        urls: Iterable[str],
        params: list[tuple[str, str]],
        max_bytes: int,
        *,
        compact: bool,
    ) -> object | CDXRows:
        endpoints = self._ordered_endpoints(urls)
        if not endpoints:
            raise ValueError("at least one endpoint is required")
        failures: list[tuple[str, TransientRequestError]] = []
        for endpoint_index, endpoint in enumerate(endpoints):
            endpoint_started = time.monotonic()
            full_url = endpoint + "?" + urllib.parse.urlencode(params, doseq=True)
            response_received = False
            try:
                response = self.get(full_url, max_bytes, "application/json,*/*")
                response_received = True
                payload = parse_json_response(response["data"], endpoint)
                result = parse_cdx_rows_payload(payload) if compact else payload
                if compact:
                    result.endpoint = endpoint
                self._remember_endpoint_success(endpoint)
                return result
            except MemoryError as exc:
                raise TransientRequestError(
                    f"CDX JSON parsing exceeded available memory at {endpoint}",
                    splittable=True,
                    endpoint=endpoint,
                ) from exc
            except MalformedCDXResponse as exc:
                if any(isinstance(error, IncompleteRepresentationError) for error in exception_chain(exc)):
                    self._remember_endpoint_failure(endpoint)
                    exc.endpoint = endpoint
                    raise
                exc.endpoint = endpoint
                failure = exc
            except RateLimitDeferred:
                raise
            except TransientRequestError as exc:
                exc.endpoint = endpoint
                if (
                    exc.connection_failed
                    or exc.read_timed_out
                    or exc.timed_out
                    or (exc.status in {502, 503, 504} and all(
                        urllib.parse.urlsplit(url).hostname == urllib.parse.urlsplit(endpoint).hostname
                        for url in endpoints
                    ))
                    or "safe in-memory budget" in str(exc)
                ):
                    self._remember_endpoint_failure(endpoint)
                    raise
                failure = exc
            except Stopped:
                raise
            except RuntimeError as exc:
                if str(exc).startswith("HTTP ") or str(exc).startswith("response exceeds"):
                    raise
                failure = MalformedCDXResponse(
                    f"CDX JSON response was unusable at {endpoint}: {exc}",
                    splittable=True,
                    endpoint=endpoint,
                )
            if response_received:
                failure.response_started = True
            self._remember_endpoint_failure(endpoint)
            failures.append((endpoint, failure))
            self._report_cdx_endpoint_failure(
                endpoint, failure, endpoints[endpoint_index + 1] if endpoint_index + 1 < len(endpoints) else None,
                time.monotonic() - endpoint_started,
            )

        summary = "; ".join(f"{endpoint}: {exc}" for endpoint, exc in failures)
        raise TransientRequestError(
            f"all native JSON CDX endpoints failed: {summary}",
            status=next((error.status for _, error in failures if error.status is not None), None),
            timed_out=any(exc.timed_out for _, exc in failures),
            read_timed_out=any(exc.read_timed_out for _, exc in failures),
            connection_failed=bool(failures) and all(exc.connection_failed for _, exc in failures),
            response_started=any(exc.response_started for _, exc in failures),
            splittable=any(exc.splittable for _, exc in failures),
        ) from (failures[-1][1] if failures else None)



def request_cdx_rows(
    client: object,
    urls: Iterable[str],
    params: list[tuple[str, str]],
    max_bytes: int = 64 * 1024 * 1024,
    *,
    prefer_text: bool = True,
) -> CDXRows:
    """Use the compact row API while retaining compatibility with clients.

    Third-party integrations and the long-standing test/mocking surface may
    implement only ``get_cdx_any``. Converting that legacy payload here keeps
    those clients working while the built-in HttpClient takes the low-memory
    direct parsing path.
    """
    compact_getter = getattr(client, "get_cdx_rows_any", None)
    if callable(compact_getter):
        return compact_getter(
            urls, params, max_bytes=max_bytes, prefer_text=prefer_text
        )
    legacy_getter = getattr(client, "get_cdx_any")
    payload = legacy_getter(
        urls, params, max_bytes=max_bytes, prefer_text=prefer_text
    )
    return parse_cdx_rows_payload(payload)

def decode_cdx_encoded_body(data: bytes | bytearray, max_bytes: int = 256 * 1024 * 1024) -> bytes | bytearray:
    """Handle servers/proxies that return a still-gzipped CDX representation.

    The normal path is a two-byte prefix check and returns the original buffer.
    Fully decoded JSON/text responses aren't copied. Decode errors must never
    be interpreted as an empty CDX inventory.
    """
    if bytes(data[:2]) != b"\x1f\x8b":
        return data
    try:
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
            decoded = stream.read(max_bytes + 1)
            if len(decoded) > max_bytes or stream.read(1):
                raise DecodedByteBudgetExceeded("CDX gzip body exceeds the safe byte budget", splittable=False)
        return decoded
    except (EOFError, OSError, ValueError, zlib.error) as exc:
        raise MalformedCDXResponse(
            f"CDX gzip body is incomplete/invalid or exceeds the safe byte budget: {exc}",
            splittable=False,
        ) from exc


def parse_json_response(data: bytes, endpoint: str = "") -> object:
    data = decode_cdx_encoded_body(data)
    if bytes(data[:2]) in (b"\xff\xfe", b"\xfe\xff"):
        try:
            raw = data.decode("utf-16").lstrip("\ufeff").strip()
        except UnicodeError as exc:
            raise MalformedCDXResponse(f"Invalid UTF-16 CDX JSON: {exc}", splittable=False) from exc
    else:
        raw = data.decode("utf-8", "replace").lstrip("\ufeff").strip()
    if not raw:
        raise MalformedCDXResponse(
            f"empty JSON body from {endpoint}; cannot prove the inventory is empty",
            splittable=True, endpoint=endpoint,
        )
    try:
        return json_loads(raw)
    except JSONDecodeErrors as exc:
        around = raw[max(0, exc.pos - 160): exc.pos + 160]
        preview = clean_space(around or raw[:320])
        raise MalformedCDXResponse(
            f"CDX returned malformed JSON from {endpoint} at line {exc.lineno}, "
            f"column {exc.colno}: {preview}",
            splittable=True,
            endpoint=endpoint,
        ) from exc


def _decode_field(value: bytes | bytearray | memoryview) -> str:
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", "replace")
    return value.tobytes().decode("utf-8", "replace")


def _iter_binary_lines(data: bytes | bytearray):
    """Yield lines using the C-level delimiter search, without a full copy."""
    start = 0
    length = len(data)
    while start < length:
        end = data.find(b"\n", start)
        if end < 0:
            yield data[start:]
            return
        yield data[start:end]
        start = end + 1


def parse_cdx_rows_payload(payload: object) -> CDXRows:
    """Convert JSON-style CDX data directly to compact tuples."""
    if isinstance(payload, CDXRows):
        return payload
    if payload == []:
        return CDXRows([])
    if isinstance(payload, dict):
        message = str(payload.get("message") or payload.get("error") or payload)
        # Error objects are never authoritative evidence of zero captures.
        # Empty inventories are represented by a successful []/header-only list.
        raise MalformedCDXResponse(
            f"CDX returned an error object from the service: {message[:320]}",
            splittable=False,
        )
    if not isinstance(payload, list):
        raise MalformedCDXResponse("CDX JSON must be a row-array, not a scalar or null", splittable=False)
    header = payload[0]
    if not isinstance(header, list):
        raise RuntimeError("unexpected CDX response header")
    positions = {str(name): index for index, name in enumerate(header)}
    required = ("timestamp", "original")
    if any(name not in positions for name in required):
        raise RuntimeError("CDX response did not include timestamp and original")
    body = payload[1:]
    resume_key: str | None = None
    if len(body) >= 2 and body[-2] == [] and isinstance(body[-1], list) and len(body[-1]) == 1:
        resume_key = str(body[-1][0])
        body = body[:-2]

    def value(item: list, name: str) -> str:
        index = positions.get(name)
        if index is None or index >= len(item):
            return ""
        return str(item[index] if item[index] is not None else "")

    if len(positions) != len(header):
        raise MalformedCDXResponse("CDX response contains duplicate header fields", splittable=True)
    rows: list[CDXRow] = []
    for item in body:
        if not isinstance(item, list) or len(item) != len(header):
            raise MalformedCDXResponse("incomplete CDX JSON row; page not accepted", splittable=True)
        timestamp = value(item, "timestamp")
        original = value(item, "original")
        if not timestamp or not original:
            raise MalformedCDXResponse("CDX row has no timestamp/original; page not accepted", splittable=True)
        rows.append((
            timestamp, original, value(item, "mimetype"),
            value(item, "statuscode"), value(item, "digest"), value(item, "length"),
        ))
    return CDXRows(rows, resume_key)


def parse_cdx_text_rows(
    data: bytes | bytearray,
    endpoint: str = "",
    params: list[tuple[str, str]] | None = None,
) -> CDXRows:
    """Parse line-oriented CDX output in one pass with bounded duplication.

    Preserve an empty text result for parser compatibility, but mark its
    ambiguous wire representation. The inventory owner confirms it with strict
    JSON before treating it as terminal zero-row coverage.
    """
    if not data:
        return CDXRows([], empty_text_body=True)
    data = decode_cdx_encoded_body(data)
    # A gzip wrapper can hide a native JSON body even when the endpoint was
    # requested in its efficient line-oriented representation.
    json_prefix = bytes(data[:128]).lstrip(b"\xef\xbb\xbf \r\n\t")
    if json_prefix.startswith((b"[", b"{")):
        return parse_cdx_rows_payload(parse_json_response(data, endpoint))
    prefix = bytes(data[:1000]).lstrip(b"\xef\xbb\xbf").lower()
    if any(marker in prefix for marker in (b"<!doctype", b"<html", b"bad gateway", b"temporarily unavailable", b"too many requests")):
        preview = clean_space(bytes(data[:320]).decode("utf-8", "replace"))
        raise MalformedCDXResponse(
            f"CDX plain-text response returned an error page from {endpoint}: {preview}",
            splittable=True,
            endpoint=endpoint,
        )
    params = params or []
    if any(key.casefold() == "shownumpages" and value.casefold() == "true" for key, value in params):
        for raw_line in _iter_binary_lines(data):
            token = raw_line.strip().lstrip(b"\xef\xbb\xbf")
            if not token:
                continue
            if token.isdigit():
                return CDXRows([(token.decode("ascii"), "", "", "", "", "")])
            break
        raise MalformedCDXResponse(
            f"CDX page-count fallback was not numeric at {endpoint}: {clean_space(bytes(data[:320]).decode('utf-8', 'replace'))}",
            splittable=True,
            endpoint=endpoint,
        )

    rows: list[CDXRow] = []
    malformed_count = 0
    malformed_preview = ""
    after_blank = False
    resume_candidate: bytes | None = None
    first_nonempty = True
    fl_value = next((value for key, value in params if key.casefold() == "fl"), "")
    has_urlkey = fl_value.lstrip().casefold().startswith("urlkey,")
    field_offset = 1 if has_urlkey else 0
    expected_parts = 7 if has_urlkey else 6
    maxsplit = expected_parts - 1
    header_token = b"urlkey" if has_urlkey else b"timestamp"
    for raw_line in _iter_binary_lines(data):
        line = raw_line.strip()
        if first_nonempty:
            line = line.lstrip(b"\xef\xbb\xbf")
        if not line:
            after_blank = True
            continue
        first_nonempty = False
        if resume_candidate is not None:
            malformed_count += 1
            if not malformed_preview:
                malformed_preview = _decode_field(resume_candidate)[:320]
            resume_candidate = None
        parts = line.split(None, maxsplit)
        if after_blank and len(parts) == 1:
            resume_candidate = parts[0]
            after_blank = False
            continue
        after_blank = False
        offset = field_offset
        # Some compatible servers omit urlkey despite the requested fl. Accept
        # their established six-column layout only when it starts with a full
        # timestamp. A truncated seven-column row still fails validation.
        if has_urlkey and len(parts[0]) == 14 and parts[0].isdigit():
            parts = line.split(None, 5)
            offset = 0
            row_parts = 6
        else:
            row_parts = expected_parts
        if len(parts) != row_parts:
            malformed_count += 1
            if not malformed_preview:
                malformed_preview = _decode_field(line)[:320]
            continue
        timestamp = parts[offset]
        if not timestamp.isdigit():
            # Header rows are rare. Test for them only after the numeric fast
            # path fails rather than lower-casing the first field of every row.
            if parts[0].lower() == header_token:
                continue
            malformed_count += 1
            if not malformed_preview:
                malformed_preview = _decode_field(line)[:320]
            continue
        mimetype = parts[offset + 1]
        statuscode = parts[offset + 2]
        digest = parts[offset + 3]
        length = parts[offset + 4]
        original = parts[offset + 5]
        rows.append((
            _decode_field(timestamp), _decode_field(original), _decode_field(mimetype),
            _decode_field(statuscode), _decode_field(digest), _decode_field(length),
        ))
    if malformed_count:
        raise MalformedCDXResponse(
            f"CDX plain-text response contained {malformed_count} malformed row(s) at {endpoint}: "
            f"{clean_space(malformed_preview)}",
            splittable=True,
            endpoint=endpoint,
        )
    resume_key = _decode_field(resume_candidate) if resume_candidate else None
    return CDXRows(rows, resume_key, empty_text_body=first_nonempty)


def cdx_text_fallback_params(params: list[tuple[str, str]]) -> list[tuple[str, str]]:
    """Reissue a CDX query in a line-oriented format that survives bad JSON rows."""
    cleaned = [
        (key, value)
        for key, value in params
        if key.casefold() not in {"output", "fl", "gzip"}
    ]
    cleaned.append(("output", "txt"))
    cleaned.append(("gzip", "false"))
    if not any(key.casefold() == "shownumpages" and value.casefold() == "true" for key, value in params):
        # Keeping original last makes split(maxsplit=5) safe even for malformed
        # historical URLs containing literal spaces.
        # urlkey is intentionally retained for robust resumeKey traversal. The
        # Wayback CDX resume token is based on index ordering, and omitting the
        # sort key has historically produced incorrect continuation behavior on
        # some server versions. The parser discards it after continuation is safe.
        cleaned.append(("fl", "urlkey,timestamp,mimetype,statuscode,digest,length,original"))
    return cleaned


def parse_cdx_text_response(
    data: bytes,
    endpoint: str = "",
    params: list[tuple[str, str]] | None = None,
) -> object:
    # Keep the legacy object API and compact acquisition parser on exactly
    # the same field layout, compression, header and continuation rules.
    # The old six-column fallback could not read the seven columns it requested
    # (urlkey first), causing valid text responses to be retried forever.
    result = parse_cdx_text_rows(data, endpoint, params)
    if any(key.casefold() == "shownumpages" and value.casefold() == "true"
           for key, value in (params or [])):
        if not result.rows:
            raise MalformedCDXResponse("CDX page-count fallback returned an empty body", splittable=True)
        return int(result.rows[0][0])
    fields = ["timestamp", "mimetype", "statuscode", "digest", "length", "original"]
    payload: list[object] = [fields]
    payload.extend([[timestamp, mime, status, digest, length, original]
                    for timestamp, original, mime, status, digest, length in result.rows])
    if result.resume_key:
        payload.extend([[], [result.resume_key]])
    return payload


def parse_retry_after(value: str | None) -> float | None:
    if not value:
        return None
    value = value.strip()
    if value.isdigit():
        return float(value)
    try:
        parsed = parsedate_to_datetime(value)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return max(0.0, (parsed - datetime.now(timezone.utc)).total_seconds())
    except Exception:
        return None

def _uses_builtin_cdx_getter(client: object) -> bool:
    getter = getattr(type(client), "get_cdx_any", None)
    return (
        getattr(getter, "__module__", "") == __name__
        and getattr(getter, "__name__", "") == "get_cdx_any"
    )

def request_cdx_json_payload(
    client: object,
    urls: Iterable[str],
    params: list[tuple[str, str]],
    max_bytes: int = 64 * 1024 * 1024,
) -> object:
    """Use native JSON in production while retaining the established mock API."""
    strict_getter = getattr(client, "get_cdx_json_any", None)
    if callable(strict_getter) and _uses_builtin_cdx_getter(client):
        return strict_getter(urls, params, max_bytes=max_bytes)
    return client.get_cdx_any(urls, params, max_bytes=max_bytes, prefer_text=False)

def request_cdx_json_rows(
    client: object,
    urls: Iterable[str],
    params: list[tuple[str, str]],
    max_bytes: int = 64 * 1024 * 1024,
) -> CDXRows:
    """Fetch a numbered page as native JSON without representation fallback."""
    strict_getter = getattr(client, "get_cdx_json_rows_any", None)
    if callable(strict_getter) and _uses_builtin_cdx_getter(client):
        return strict_getter(urls, params, max_bytes=max_bytes)
    payload = client.get_cdx_any(urls, params, max_bytes=max_bytes, prefer_text=False)
    return parse_cdx_rows_payload(payload)
