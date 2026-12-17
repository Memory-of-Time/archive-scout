"""Committed text-acquisition progress. Bounded, wall-clock rates; no SQL."""
from collections import Counter, deque
import time

from ..events import ProgressEvent


class TextProgress:
    def __init__(self, clock=None):
        self.clock = clock or time.monotonic
        self.started = self.clock()
        self.counts = Counter()
        self.buckets = deque(maxlen=901)
        self.last_work = None
        self.validated_saves = 0
        self.last_emit = float('-inf')
        self.last_state = None
        self.last_event = None

    def record(self, outcome, count=1):
        if not count:
            return
        self.counts[outcome] += count
        delta = -count if outcome == 'reopened' else count
        second = int(self.clock())
        if self.buckets and self.buckets[-1][0] == second:
            self.buckets[-1][1] += delta
        else:
            self.buckets.append([second, delta])
        if delta > 0:
            self.last_work = self.clock()

    def transition(self, was_terminal, outcome):
        if not was_terminal and outcome:
            self.record(outcome)
        elif was_terminal and not outcome:
            self.record('reopened')

    def metrics(self):
        now = self.clock()
        elapsed = max(.001, now-self.started)
        while self.buckets and self.buckets[0][0] <= now-901:
            self.buckets.popleft()
        def rate(window):
            return max(0., sum(n for second, n in self.buckets if second > int(now-window))
                       / min(window, elapsed))
        net = sum(self.counts.values()) - 2*self.counts['reopened']
        newly_terminal = net + self.counts['reopened']
        return {'operation_processed': net, 'processed_outcomes': dict(self.counts),
                'rolling_processed_rate_30s': rate(30),
                'rolling_processed_rate_900s': rate(900),
                'operation_processed_rate': net/elapsed,
                'acquisition_elapsed_seconds': elapsed,
                'archival_yield': self.counts['saved']/newly_terminal if newly_terminal else None,
                'validated_saves_this_operation':self.validated_saves,
                'seconds_since_progress': now-(self.last_work if self.last_work is not None else self.started)}

    def event(self, retained, excluded, unavailable, total, *, state='Acquiring',
              selected=False, force=False, detail=None):
        now = self.clock()
        if not force and state == self.last_state and now-self.last_emit < 5:
            return None
        self.last_emit, self.last_state = now, state
        metrics = self.metrics()
        current = max(0, min(total, retained+excluded+unavailable))
        remaining = total-current
        speed = metrics['rolling_processed_rate_30s']
        average = metrics['operation_processed_rate']
        eta_rate = metrics['rolling_processed_rate_900s']
        # Do not extrapolate a short warm-up or a stalled run.
        eta = (remaining/eta_rate if eta_rate > 0 and
               metrics['acquisition_elapsed_seconds'] >= 60 and
               metrics['seconds_since_progress'] < 60 and not selected else None)
        if not remaining:
            eta = 0.
        prefix = 'Retry batch (selected text)' if selected else 'Text acquisition'
        pct = 100*current/total if total else 100.
        saved_rate = (detail or {}).get('rolling_save_rate_30s', 0.)
        message = (f'{prefix} | {state} | {current:,}/{total:,} ({pct:.2f}%) | '
                   f'{remaining:,} remaining | {speed:.1f} processed/s | '
                   f'Avg {average:.1f}/s | {metrics["operation_processed"]:+,} processed this run | '
                   f'{saved_rate:.1f} saved/s')
        if eta is not None and eta > 0:
            message += f' | ETA ~{eta/3600:.1f}h' if eta >= 3600 else f' | ETA ~{max(1,round(eta/60))}m'
        payload = {**(detail or {}), **metrics, 'rate': speed,
                   'acquisition_state': state, 'captures_satisfied': current,
                   'captures_retained': retained, 'captures_excluded_or_routed': excluded,
                   'captures_unavailable': unavailable, 'capture_total': total,
                   'remaining_captures': remaining, 'retry_batch': selected,
                   'eta_seconds': eta, 'attempt_outcomes': (detail or {}).get('attempt_outcomes', 0)}
        self.last_event = ProgressEvent('download', message, current, total, payload)
        return self.last_event

    def close(self):
        pass
