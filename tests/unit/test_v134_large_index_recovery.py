"""v1.3.4 CDX recovery and durable continuation invariants; no live service."""
from __future__ import annotations

import json
import sqlite3
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from archive_scout.cdx.client import CDXRows, HttpClient, MalformedCDXResponse, TransientRequestError
from archive_scout.cdx.count_capability import CountCapabilityCache
from archive_scout.cdx.endpoint_health import EndpointHealth, EndpointAdmissionDeferred
from archive_scout.cdx.scheduler import TargetQueue
from archive_scout.cdx.indexer import (
    IndexPlan, PendingWindow, _client_for_config, _request_resume, decode_plan,
    encode_plan, index_archive, save_coverage_state,
)
from archive_scout.cdx.parameters import cdx_query_signature
from archive_scout.config import NetworkConfig, ProjectConfig
from archive_scout.constants import CDX_URL, CDX_TIMEMAP_JSON_URL
from archive_scout.database.connection import open_database
from archive_scout.database.repositories import get_or_create_target, upsert_captures
from archive_scout.downloads.rate_limit import FixedRateLimiter
from archive_scout.events import Stopped
from archive_scout.network.transports import IncompleteRepresentationError, TransportExhaustedError, TransportResponse


def capture(host, n=0):
    return ("20020101000000", f"http://{host}/{n}", "text/html", "200", "DIGEST", "4")


class EndpointHealthTests(unittest.TestCase):
    def setUp(self):
        self.now = 0.0
        self.health = EndpointHealth(CDX_URL, threshold=3, retry_seconds=3, clock=lambda: self.now)

    def fail(self, ticket=None):
        ticket = ticket or self.health.begin()
        self.health.finish(ticket, TransientRequestError("refused", connection_failed=True))

    def test_partial_refusal_does_not_open_or_delay_healthy_work(self):
        for n in range(30):
            ticket = self.health.begin()
            self.assertIsNotNone(ticket)
            self.now += 1
            if n % 3 == 2:
                self.fail(ticket)
            else:
                self.health.finish(ticket)
        self.assertFalse(self.health.open)
        self.assertEqual(self.health.incidents, 0)

    def test_complete_setup_outage_owns_one_probe_with_capped_backoff(self):
        for _ in range(3):
            self.fail()
        self.assertTrue(self.health.open)
        self.assertIsNone(self.health.begin())
        self.now = 3
        probe = self.health.begin()
        self.assertTrue(probe.probe)
        self.assertIsNone(self.health.begin())
        self.fail(probe)
        self.assertEqual(self.health.wait_seconds(), 6)
        self.now += 6
        probe = self.health.begin()
        self.health.finish(probe, TransientRequestError("HTTP 504", status=504))
        self.assertFalse(self.health.open)
        self.assertTrue(self.health.can_admit())

    def test_late_failure_cannot_revoke_newer_http_recovery(self):
        old = self.health.begin()
        self.now = 1
        answered = self.health.begin()
        self.health.finish(answered)
        self.now = 2
        self.fail(old)
        self.assertEqual(self.health.streak, 0)
        self.assertEqual(self.health.setup_failures, 1)

    def test_cached_count_result_is_not_new_connectivity_evidence(self):
        for _ in range(3):
            self.fail()
        self.now = 3
        probe = self.health.begin()
        failure = MalformedCDXResponse("cached")
        failure.cached = True
        self.health.finish(probe, failure)
        self.assertTrue(self.health.open)
        self.assertFalse(self.health.probe_active)

    def test_local_validation_is_not_reachability_evidence(self):
        for _ in range(3):
            self.fail()
        self.now = 3
        probe = self.health.begin()
        self.health.finish(probe, MalformedCDXResponse("saved issuer invalid before network"))
        self.assertTrue(self.health.open)
        self.assertFalse(self.health.probe_active)


class CountCapabilityTests(unittest.TestCase):
    def test_exact_filters_endpoint_and_expiry_bound_cache(self):
        now = [0.0]
        cache = CountCapabilityCache(clock=lambda: now[0])
        params = [("url", "*.a.example/*"), ("filter", "mimetype:video/.*"), ("collapse", "urlkey"),
                  ("from", "2001"), ("to", "2003"), ("output", "json"), ("fl", "a,b")]
        payload = [["a", "b"], [None, None]]
        self.assertTrue(cache.remember(CDX_TIMEMAP_JSON_URL, params, payload))
        same = [(k, "*.b.example/*" if k == "url" else v) for k, v in params]
        self.assertTrue(cache.unavailable(CDX_TIMEMAP_JSON_URL, same))
        self.assertFalse(cache.unavailable(CDX_URL, same))
        self.assertFalse(cache.unavailable(CDX_TIMEMAP_JSON_URL, same + [("filter", "statuscode:200")]))
        restored = CountCapabilityCache(json.loads(cache.serialized()), clock=lambda: now[0])
        self.assertTrue(restored.unavailable(CDX_TIMEMAP_JSON_URL, same))
        now[0] = CountCapabilityCache.TTL_SECONDS + 1
        self.assertFalse(restored.unavailable(CDX_TIMEMAP_JSON_URL, same))
        self.assertFalse(cache.remember(CDX_URL, params, {"error": "temporary"}))


class IndexRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.cfg = ProjectConfig(self.root, ["a.example/*"], [], from_date="2001", to_date="2003",
            page_size=10000, cdx_delay=0, cdx_collapses=["urlkey"], max_attempts=2,
            network=NetworkConfig(index_strategy="resume", trust_environment=False)).normalized()
        self.db = open_database(self.root)
        self.addCleanup(self.db.close)

    def test_400_targets_shared_outage_does_not_grow_target_retry_history(self):
        cfg = replace(self.cfg, targets=[f"h{n}.example/*" for n in range(400)])
        calls = []
        health = EndpointHealth(CDX_URL, threshold=3, retry_seconds=0.05)
        def fetch(_client, endpoints, params, **kwargs):
            host = dict(params)["url"].split("/")[0]
            calls.append(host)
            if len(calls) <= 6:
                raise TransientRequestError("fixture refused", connection_failed=True)
            return CDXRows([capture(host)])
        with patch("archive_scout.cdx.indexer.EndpointHealth", return_value=health), patch.object(HttpClient, "get_cdx_any", fetch):
            self.assertFalse(index_archive(cfg, self.db, threading.Event()))
        self.assertLessEqual(len(set(calls[:6])), 4)
        self.assertEqual(health.incidents, 1)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM captures").fetchone()[0], 400)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM errors").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT SUM(complete) FROM index_coverage").fetchone()[0], 400)

    def test_stop_during_endpoint_wait_retains_unfailed_windows(self):
        cfg = replace(self.cfg, targets=[f"h{n}.example/*" for n in range(400)])
        stop = threading.Event()
        health = EndpointHealth(CDX_URL, threshold=3, retry_seconds=3)
        calls = []
        def fetch(_client, endpoints, params, **kwargs):
            calls.append(dict(params)["url"])
            raise TransientRequestError("fixture refused", connection_failed=True)
        def progress(event):
            if health.open:
                stop.set()
        start = time.monotonic()
        with patch("archive_scout.cdx.indexer.EndpointHealth", return_value=health), patch.object(HttpClient, "get_cdx_any", fetch):
            with self.assertRaises(Stopped):
                index_archive(cfg, self.db, stop, progress)
        self.assertLess(time.monotonic() - start, 1)
        self.assertLessEqual(len(set(calls)), 4)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM errors").fetchone()[0], 0)
        for row in self.db.execute("SELECT complete,plan_json FROM index_coverage"):
            self.assertFalse(row[0])
            self.assertEqual(decode_plan(row[1], []).pending[0].failures, 0)

    def test_denied_synchronous_admission_does_not_invoke_request(self):
        health = EndpointHealth(CDX_URL, threshold=2)
        for _ in range(2):
            health.finish(health.begin(), TransientRequestError("refused", connection_failed=True))
        queue = TargetQueue(self.db, self.cfg, [], 1, threading.Event(), lambda seconds: None, health)
        self.addCleanup(queue.close)
        called = []
        with self.assertRaises(EndpointAdmissionDeferred):
            queue.request((), None, lambda *args: called.append(1), None)
        self.assertEqual(called, [])

    def test_numbered_setup_outage_keeps_page_failures_uncharged(self):
        cfg = replace(self.cfg, network=replace(self.cfg.network, index_strategy="paged"))
        stop = threading.Event()
        health = EndpointHealth(CDX_URL, threshold=3, retry_seconds=3)
        calls = []
        def fetch(_client, endpoints, params, **kwargs):
            q = dict(params)
            if "showNumPages" in q:
                return 20
            calls.append(q["page"])
            raise TransientRequestError("refused", connection_failed=True)
        def progress(event):
            if health.open:
                stop.set()
        with patch("archive_scout.cdx.indexer.EndpointHealth", return_value=health), patch.object(HttpClient, "get_cdx_any", fetch):
            with self.assertRaises(Stopped):
                index_archive(cfg, self.db, stop, progress)
        self.assertLessEqual(len(calls), 6)
        saved = decode_plan(self.db.execute("SELECT plan_json FROM index_coverage").fetchone()[0], []).pending[0]
        self.assertEqual(saved.page_failures, {})
        self.assertEqual(saved.failures, 0)
        self.assertTrue(saved.retry_pages)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM errors").fetchone()[0], 0)

    def test_successful_count_does_not_reset_repeated_page_stall_rounds(self):
        cfg = replace(self.cfg, network=replace(self.cfg.network, index_strategy="paged"))
        counts = []
        pages = []
        def fetch(_client, endpoints, params, **kwargs):
            q = dict(params)
            if "showNumPages" in q:
                counts.append(1)
                return 1
            pages.append(q["page"])
            raise TransientRequestError("body stalled", read_timed_out=True)
        with patch.object(HttpClient, "get_cdx_any", fetch), \
             patch("archive_scout.cdx.indexer.transient_backoff", return_value=0), \
             patch("archive_scout.cdx.indexer._server_stall_revisit_delay", return_value=0):
            self.assertTrue(index_archive(cfg, self.db, threading.Event()))
        self.assertEqual(len(counts), 1)
        self.assertEqual(len(pages), cfg.max_attempts * 4)
        self.assertEqual(self.db.execute("SELECT complete FROM index_coverage").fetchone()[0], 0)

    def test_cursor_issuer_is_atomic_and_not_rotated_on_cooldown(self):
        calls = []
        def fetch(client, endpoints, params, **kwargs):
            q = dict(params)
            calls.append((tuple(endpoints), q.get("resumeKey")))
            if q.get("resumeKey") is None:
                client._remember_endpoint_failure(CDX_URL)
                return CDXRows([capture("a.example")], "next")
            return CDXRows([capture("a.example", 1)])
        def fail_second(db, rows, target, signature):
            changed = upsert_captures(db, rows, target, signature)
            if rows[0][1].endswith("/1"):
                raise sqlite3.OperationalError("fault between upsert and checkpoint")
            return changed
        with patch.object(HttpClient, "get_cdx_any", fetch):
            with patch("archive_scout.cdx.indexer.upsert_captures", fail_second), self.assertRaises(sqlite3.OperationalError):
                index_archive(self.cfg, self.db, threading.Event())
            plan = decode_plan(self.db.execute("SELECT plan_json FROM index_coverage").fetchone()[0], [])
            self.assertEqual(plan.pending[0].resume_endpoint, CDX_URL)
            self.assertEqual(plan.pending[0].resume_key, "next")
            self.assertEqual(self.db.execute("SELECT COUNT(*) FROM captures").fetchone()[0], 1)
            self.assertFalse(index_archive(self.cfg, self.db, threading.Event()))
        self.assertEqual(calls, [((CDX_URL,), None), ((CDX_URL,), "next"), ((CDX_URL,), "next")])

    def test_unknown_legacy_issuer_restarts_only_saved_window_and_keeps_evidence(self):
        target = get_or_create_target(self.db, self.cfg.targets[0])
        signature = cdx_query_signature(self.cfg)
        legacy = IndexPlan([PendingWindow("20020101000000", self.cfg.to_date, "opaque-old")], 0, 1)
        with self.db:
            upsert_captures(self.db, [capture("a.example")], target, signature)
            save_coverage_state(self.db, target, signature, self.cfg.from_date, self.cfg.to_date,
                encode_plan(legacy), False, 1, None)
        def fail(_client, endpoints, params, **kwargs):
            q = dict(params)
            self.assertNotIn("resumeKey", q)
            self.assertEqual(q["from"], "20020101000000")
            raise Stopped
        with patch.object(HttpClient, "get_cdx_any", fail), self.assertRaises(Stopped):
            index_archive(self.cfg, self.db, threading.Event())
        saved = decode_plan(self.db.execute("SELECT plan_json FROM index_coverage").fetchone()[0], []).pending[0]
        self.assertEqual(saved.unattributed_resume_key, "opaque-old")
        self.assertIsNone(saved.resume_key)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM captures").fetchone()[0], 1)

    def test_page_count_capability_survives_restart_and_preserves_filters(self):
        cfg = replace(self.cfg, network=replace(self.cfg.network, index_strategy="auto"))
        calls = []
        first = set()
        def fetch(_client, endpoints, params, **kwargs):
            q = dict(params)
            host = q["url"].split("/")[0]
            calls.append((host, q))
            if "showNumPages" in q:
                return [["timestamp", "original"], [None, None]]
            if host not in first:
                first.add(host)
                raise TransientRequestError("gateway", status=504)
            return CDXRows([capture(host)])
        with patch.object(HttpClient, "get_cdx_any", fetch):
            self.assertFalse(index_archive(cfg, self.db, threading.Event()))
            self.assertFalse(index_archive(replace(cfg, targets=["b.example/*"]), self.db, threading.Event()))
        self.assertEqual(sum("showNumPages" in q for _, q in calls), 1)
        for _, q in calls:
            self.assertEqual(q["collapse"], "urlkey")
            self.assertEqual((q["from"], q["to"]), (cfg.from_date, cfg.to_date))
        self.assertEqual({row[0] for row in self.db.execute("SELECT terminal_method FROM index_coverage")}, {"resume_after_invalid_count"})

    def test_body_stall_revisits_are_automatic_bounded_and_never_complete(self):
        calls = []
        events = []
        def fetch(_client, endpoints, params, **kwargs):
            calls.append(dict(params))
            failure = TransientRequestError("body timeout", read_timed_out=True)
            failure.response_started = True
            raise failure
        with patch.object(HttpClient, "get_cdx_any", fetch), \
             patch("archive_scout.cdx.indexer.transient_backoff", return_value=0), \
             patch("archive_scout.cdx.indexer._server_stall_revisit_delay", return_value=0), \
             patch("archive_scout.cdx.scheduler._request_clock",
                   side_effect=(value for n in range(self.cfg.max_attempts * 4)
                                for value in (float(n), n + 0.125))):
            self.assertTrue(index_archive(self.cfg, self.db, threading.Event(), events.append))
        self.assertEqual(len(calls), self.cfg.max_attempts * 4)
        self.assertEqual(self.db.execute("SELECT SUM(complete) FROM index_coverage").fetchone()[0], 0)
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM captures").fetchone()[0], 0)
        final = next(event.detail for event in events if event.stage == "index_deferred")
        self.assertEqual(final["server_stall_revisits"], 3)
        self.assertEqual(final["request_wall_seconds"], 0.125 * len(calls))
        self.assertLess(final["owner_seconds"], final["request_wall_seconds"] + 0.1)

    def test_queue_counters_partition_queued_work_and_preserve_target_totals(self):
        cfg = replace(self.cfg, targets=[f"h{n}.example/*" for n in range(5)])
        events = []
        with patch.object(HttpClient, "get_cdx_any", return_value=CDXRows([])):
            self.assertFalse(index_archive(cfg, self.db, threading.Event(), events.append))
        for event in events:
            detail = event.detail or {}
            if "verified_complete_targets" in detail:
                self.assertEqual(detail["verified_complete_targets"] + detail["unfinished_targets"], len(cfg.targets))
                self.assertLessEqual(detail["in_flight"], 4)
                self.assertGreaterEqual(detail["queued_due_now"], 0)

    def test_empty_text_requires_explicit_json_membership_on_same_issuer(self):
        class SequenceTransport:
            def __init__(self, body):
                self.bodies = [b" \r\n", body]
                self.urls = []
            def request(self, url, headers, max_bytes, stop):
                self.urls.append(url)
                return TransportResponse(200, {}, url, self.bodies.pop(0), "fixture", 0.01)
            def close(self):
                pass
        for body in (b"[]", b'[["timestamp","original"]]', b"", b"<html>error</html>"):
            with self.subTest(body=body):
                transport = SequenceTransport(body)
                client = HttpClient(FixedRateLimiter(0), 1, 30, "fixture", threading.Event(), transport=transport)
                try:
                    window = PendingWindow(self.cfg.from_date, self.cfg.to_date)
                    if body in (b"", b"<html>error</html>"):
                        with self.assertRaises(TransientRequestError):
                            _request_resume(client, self.cfg, self.cfg.targets[0], window)
                    else:
                        self.assertEqual(_request_resume(client, self.cfg, self.cfg.targets[0], window), ([], True, None))
                    self.assertEqual(len(transport.urls), 2)
                    self.assertTrue(all(url.startswith(CDX_URL + "?") for url in transport.urls))
                    self.assertIn("output=json", transport.urls[1])
                    self.assertIsNone(window.resume_key)
                finally:
                    client.close()

    def test_empty_nonterminal_page_preserves_cursor_and_completed_rerun_is_silent(self):
        calls = []
        expected = {capture("a.example", n)[1] for n in (0, 1)}
        def fetch(_client, endpoints, params, **kwargs):
            q = dict(params)
            calls.append(q.get("resumeKey"))
            self.assertEqual((q["from"], q["to"], q["collapse"]),
                             (self.cfg.from_date, self.cfg.to_date, "urlkey"))
            if q.get("resumeKey") is None:
                return CDXRows([capture("a.example")], "cursor-1")
            if q["resumeKey"] == "cursor-1":
                return CDXRows([], "cursor-2")
            return CDXRows([capture("a.example", 1)])
        with patch.object(HttpClient, "get_cdx_any", fetch):
            self.assertFalse(index_archive(self.cfg, self.db, threading.Event()))
            self.assertFalse(index_archive(self.cfg, self.db, threading.Event()))
        self.assertEqual(calls, [None, "cursor-1", "cursor-2"])
        self.assertEqual({row[0] for row in self.db.execute("SELECT original_url FROM captures")}, expected)

    def test_incompatible_saved_issuer_never_sends_opaque_token(self):
        target = get_or_create_target(self.db, self.cfg.targets[0])
        signature = cdx_query_signature(self.cfg)
        saved = IndexPlan([PendingWindow(self.cfg.from_date, self.cfg.to_date, "opaque",
            resume_endpoint="https://invalid.example/unrecognized")], 0, 1)
        with self.db:
            save_coverage_state(self.db, target, signature, self.cfg.from_date, self.cfg.to_date,
                encode_plan(saved), False, 0, None)
        with patch.object(HttpClient, "get_cdx_any", side_effect=AssertionError("must not send")) as sent, \
             patch("archive_scout.cdx.indexer.transient_backoff", return_value=0):
            self.assertTrue(index_archive(self.cfg, self.db, threading.Event()))
        self.assertEqual(sent.call_count, 0)
        state = self.db.execute("SELECT complete,plan_json FROM index_coverage").fetchone()
        self.assertFalse(state[0])
        self.assertEqual(decode_plan(state[1], []).pending[0].resume_key, "opaque")

    def test_same_virtual_125_second_body_obeys_120_and_180_deadlines(self):
        from archive_scout.downloads.rate_limit import SharedHostGate
        from archive_scout.network.transports import HttpxBackend, _backend_attempted, _backend_received_headers, _deadline_remaining
        for seconds in (120, 180):
            with self.subTest(seconds=seconds):
                now = [1000.0]
                cfg = replace(self.cfg, read_timeout=seconds, network=replace(self.cfg.network, backend="httpx"))
                def body(backend, url, headers, max_bytes, stop_event, **options):
                    _backend_attempted(url)
                    _backend_received_headers(200)
                    now[0] += 125
                    _deadline_remaining(options["deadline"])
                    return TransportResponse(200, {}, url, b"[]", "httpx", 125)
                # This virtual clock must neither inherit nor publish process-wide
                # pacing/embargo deadlines from tests running on the real clock.
                # Keep the real limiter and gate behavior, with private instances.
                with patch("archive_scout.network.transports.time.monotonic", side_effect=lambda: now[0]), \
                     patch("archive_scout.cdx.indexer.SharedFixedRateLimiter", FixedRateLimiter), \
                     patch("archive_scout.cdx.indexer.shared_host_gate", SharedHostGate), \
                     patch.object(HttpxBackend, "request", body):
                    client = _client_for_config(cfg, threading.Event(), None)
                    try:
                        window = PendingWindow(cfg.from_date, cfg.to_date)
                        if seconds == 120:
                            with self.assertRaises(TransientRequestError) as caught:
                                _request_resume(client, cfg, cfg.targets[0], window)
                            self.assertTrue(caught.exception.read_timed_out)
                        else:
                            self.assertEqual(_request_resume(client, cfg, cfg.targets[0], window), ([], True, None))
                        self.assertEqual(client.transport.snapshot()["physical_request_calls"], 1)
                    finally:
                        client.close()

    def test_configured_timeout_and_recovery_settings_reach_client(self):
        cfg = replace(self.cfg, read_timeout=180, network=replace(self.cfg.network,
            coordinated_connection_recovery=True, connection_failure_pause_threshold=7, connection_retry_seconds=9))
        client = _client_for_config(cfg, threading.Event(), None)
        self.addCleanup(client.close)
        self.assertEqual(client.read_timeout, 180)
        self.assertTrue(client.coordinated_connection_recovery)
        self.assertEqual(client.connection_failure_threshold, 7)
        self.assertEqual(client.connection_retry_seconds, 9)
        smaller = _client_for_config(replace(cfg, read_timeout=120), threading.Event(), None)
        self.addCleanup(smaller.close)
        self.assertEqual(smaller.read_timeout, 120)


class BodyFailureClassificationTests(unittest.TestCase):
    def client(self):
        client = HttpClient(FixedRateLimiter(0), 1, 180, "fixture", threading.Event(), trust_environment=False)
        self.addCleanup(client.close)
        return client

    def test_timeout_after_headers_is_server_stall_not_malformed_body(self):
        client = self.client()
        error = TimeoutError("fixture body did not finish")
        error.response_started = True
        exhausted = TransportExhaustedError(CDX_URL, [("fixture", error)])
        permit = client.host_gate.acquire_request(client.stop_event)
        with self.assertRaises(TransientRequestError) as caught:
            client._finish_failed_transport_turn(exhausted, CDX_URL, permit, splittable=True)
        self.assertNotIsInstance(caught.exception, MalformedCDXResponse)
        self.assertTrue(caught.exception.timed_out)
        self.assertTrue(caught.exception.read_timed_out)
        self.assertFalse(caught.exception.connection_failed)
        self.assertTrue(caught.exception.response_started)

    def test_truncated_representation_remains_unusable_not_timeout(self):
        client = self.client()
        error = IncompleteRepresentationError("fixture truncated chunk")
        error.response_started = True
        exhausted = TransportExhaustedError(CDX_URL, [("fixture", error)])
        permit = client.host_gate.acquire_request(client.stop_event)
        with self.assertRaises(MalformedCDXResponse) as caught:
            client._finish_failed_transport_turn(exhausted, CDX_URL, permit, splittable=True)
        self.assertFalse(caught.exception.timed_out)
        self.assertFalse(caught.exception.connection_failed)


if __name__ == "__main__":
    unittest.main()
