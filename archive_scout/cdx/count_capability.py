"""Bounded evidence cache for unusable CDX page-count response shapes."""
from __future__ import annotations

import hashlib
import json
import threading
import time
from urllib.parse import urlsplit


class CountCapabilityCache:
    META_KEY = "cdx_count_capabilities_v1"
    TTL_SECONDS = 24 * 60 * 60
    MAX_ENTRIES = 256

    def __init__(self, entries=None, *, clock=None):
        self.clock = clock or time.time
        self.lock = threading.Lock()
        self.entries = {}
        now = self.clock()
        for key, value in list((entries or {}).items())[-self.MAX_ENTRIES:]:
            if (isinstance(value, dict) and isinstance(value.get("expires"), (int, float))
                    and now < value["expires"] <= now + self.TTL_SECONDS):
                self.entries[str(key)] = value

    @staticmethod
    def key(endpoint, params):
        parsed = urlsplit(endpoint)
        target = next((value for name, value in params if name == "url"), "")
        # Keep actual filters, collapse values, dates, serialization and layout.
        # Domain identity is excluded, but literal vs prefix vs wildcard is not.
        shape = "wildcard" if "*" in target else "literal"
        body = [parsed.scheme, parsed.netloc, parsed.path, shape,
                sorted((str(k), str(v)) for k, v in params if k != "url")]
        return hashlib.sha256(json.dumps(body, separators=(",", ":")).encode()).hexdigest()

    def unavailable(self, endpoint, params):
        key = self.key(endpoint, params)
        with self.lock:
            value = self.entries.get(key)
            if value and value["expires"] > self.clock():
                return True
            self.entries.pop(key, None)
        return False

    def remember(self, endpoint, params, payload):
        # Cache only the observed null-row protocol failure. Other malformed
        # bodies may be a one-off proxy/error response, not a capability signal.
        if not (isinstance(payload, list) and len(payload) == 2
                and isinstance(payload[0], list) and isinstance(payload[1], list)
                and len(payload[0]) > 1 and len(payload[0]) == len(payload[1])
                and all(value is None for value in payload[1])):
            return False
        evidence = hashlib.sha256(json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        with self.lock:
            now = self.clock()
            self.entries = {key: value for key, value in self.entries.items() if value["expires"] > now}
            self.entries[self.key(endpoint, params)] = {"expires": now + self.TTL_SECONDS,
                                                       "response_sha256": evidence}
            while len(self.entries) > self.MAX_ENTRIES:
                self.entries.pop(next(iter(self.entries)))
        return True

    def serialized(self):
        with self.lock:
            now = self.clock()
            return json.dumps({key: value for key, value in self.entries.items()
                               if value["expires"] > now}, sort_keys=True, separators=(",", ":"))
