from __future__ import annotations

import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass, field

from .pause import PauseMonitor


class ReplayTurnExpired(RuntimeError):
    """A text replay exceeded its active budget and remains retryable."""


class ReplayTurnInterrupted(RuntimeError):
    """A shared pause interrupted an already started replay."""


class ReplayDispatchDeferred(RuntimeError):
    """No request reached the network because shared admission is closed."""


class ReplayPauseInterrupted(ReplayTurnInterrupted):
    """An overdue turn overlapped a recorded gap in process observations."""

    def __init__(self, pause, turn_id):
        self.pause = dict(pause)
        self.turn_id = turn_id
        super().__init__('text replay interrupted by a process observation gap; capture remains pending')


@dataclass(slots=True)
class ReplayTurn:
    seconds: float
    deadline: float | None = None
    pause_monitor: PauseMonitor | None = None
    turn_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    started_at: float | None = None
    physical_request_calls: int = 0
    response_headers_received: int = 0
    proven_unsent_failures: int = 0
    route_permit: object | None = None
    recovery_permit: object | None = None
    recovery_credited: bool = False

    def start(self) -> None:
        if self.pause_monitor is not None:
            self.pause_monitor.observe()
        if self.deadline is None:
            self.started_at = time.monotonic()
            self.deadline = self.started_at + self.seconds
        elif self.started_at is None:
            self.started_at = self.deadline - self.seconds
        self.remaining()

    def pause_evidence(self):
        if self.pause_monitor is None or self.deadline is None:
            return None
        now = time.monotonic()
        started = self.started_at if self.started_at is not None else self.deadline - self.seconds
        # A delayed heartbeat alone cannot forgive an ordinary request timeout.
        if now - started <= self.seconds + self.pause_monitor.threshold:
            self.pause_monitor.observe()
            return None
        return self.pause_monitor.overlapping(started, now)

    def check_pause(self):
        pause = self.pause_evidence()
        if pause is not None:
            raise ReplayPauseInterrupted(pause, self.turn_id)

    @property
    def proven_no_request_sent(self):
        return (self.physical_request_calls > 0 and self.response_headers_received == 0
                and self.physical_request_calls == self.proven_unsent_failures)

    def remaining(self, timeout: float | None = None) -> float | None:
        self.check_pause()
        if self.deadline is None:
            return timeout
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise ReplayTurnExpired("text replay exceeded its active deadline; capture remains retryable")
        return remaining if timeout is None else min(remaining, timeout)


replay_turn: ContextVar[ReplayTurn | None] = ContextVar("text_replay_turn", default=None)


def replay_timeout(timeout: float | None = None) -> float | None:
    turn = replay_turn.get()
    return turn.remaining(timeout) if turn is not None else timeout
