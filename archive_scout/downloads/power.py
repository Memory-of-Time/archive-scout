"""Optional Windows idle-sleep inhibition scoped to active text acquisition.

This does not keep the display on or prevent an explicit user sleep. Windows
execution-state requests belong to the calling thread, so nested requests on
that thread share one saved state and restore it when the last request closes.
"""
from __future__ import annotations

import sys
import threading


ES_CONTINUOUS = 0x80000000
ES_SYSTEM_REQUIRED = 0x00000001
_requests = threading.local()


def _execution_state_api():
    import ctypes
    from ctypes import wintypes

    function = ctypes.windll.kernel32.SetThreadExecutionState
    function.argtypes = [wintypes.UINT]
    function.restype = wintypes.UINT
    return function


class SystemAwakeRequest:
    def __init__(self, enabled: bool = False):
        self.enabled = bool(enabled)
        self.active = False
        self.owner = None
        self.error = None

    def start(self):
        if self.active or not self.enabled or sys.platform != "win32":
            return self
        self.owner = threading.get_ident()
        depth = getattr(_requests, "depth", 0)
        if depth:
            _requests.depth = depth + 1
            self.active = True
            return self
        try:
            function = _execution_state_api()
            previous = int(function(ES_CONTINUOUS | ES_SYSTEM_REQUIRED))
            if not previous:
                raise OSError("Windows rejected the idle-sleep inhibition request")
            combined = previous | ES_CONTINUOUS | ES_SYSTEM_REQUIRED
            if combined != (ES_CONTINUOUS | ES_SYSTEM_REQUIRED) and not function(combined):
                function(previous | ES_CONTINUOUS)
                raise OSError("Windows could not preserve an existing thread execution state")
        except (OSError, AttributeError, TypeError, ValueError):
            self.error = "idle-sleep inhibition unavailable"
            return self
        _requests.function = function
        _requests.previous = previous
        _requests.depth = 1
        self.active = True
        return self

    def close(self):
        if not self.active:
            return
        if self.owner != threading.get_ident():
            raise RuntimeError("idle-sleep inhibition must close on its owning thread")
        self.active = False
        _requests.depth -= 1
        if _requests.depth:
            return
        try:
            # Preserve any earlier execution-state request on this thread.
            previous = _requests.previous
            if not _requests.function(previous | ES_CONTINUOUS):
                self.error = "idle-sleep inhibition could not restore the previous thread state"
        except (OSError, AttributeError, TypeError, ValueError):
            self.error = "idle-sleep inhibition could not restore the previous thread state"
        finally:
            for name in ("function", "previous", "depth"):
                if hasattr(_requests, name):
                    delattr(_requests, name)

    def snapshot(self):
        return {"requested": self.enabled, "supported": sys.platform == "win32",
                "active": self.active, "error": self.error}

    def __enter__(self):
        return self.start()

    def __exit__(self, *_exc):
        self.close()
