"""Event-time window aggregation, the way stream processors (Flink, Beam, Spark Structured Streaming) do it.

Vocabulary
  event time       when the thing happened (a field on the record).
  arrival order    when we see it; networks and retries make it differ from event-time order.
  watermark        our claim "no event older than W will arrive any more":  W = max(event_time seen) - out_of_orderness.
  window fires     the first time the watermark passes the window end: we emit the result (``on_time``).
  allowed lateness an event for an already-fired window is still merged for ``allowed_lateness`` seconds past the end;
                   each merge emits a corrected result (``update``).
  side output      events later than that are not silently lost: they are collected in ``late_events``.

The two knobs trade completeness against latency; ``python -m event_windows.demo`` measures that trade-off.
"""
from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass
from typing import Iterable, Iterator, Optional


@dataclass(frozen=True)
class Event:
    event_id: int
    key: str
    event_time: int           # epoch-like seconds
    value: float = 1.0


@dataclass(frozen=True)
class Emission:
    kind: str                 # on_time | update
    key: str
    start: int
    end: int
    count: int
    total: float
    watermark: int            # watermark at the moment of emission (emission lag = watermark - end)


def tumbling_windows(t: int, size: int) -> list[tuple[int, int]]:
    s = t - t % size
    return [(s, s + size)]


def sliding_windows(t: int, size: int, slide: int) -> list[tuple[int, int]]:
    last = t - t % slide
    return [(s, s + size) for s in range(last, t - size, -slide) if s <= t < s + size][::-1]


class WindowOperator:
    """Tumbling (slide == size) or sliding windows, per key."""

    def __init__(self, size: int, slide: Optional[int] = None, out_of_orderness: int = 0, allowed_lateness: int = 0):
        if size <= 0 or (slide is not None and slide <= 0):
            raise ValueError("size and slide must be positive")
        if out_of_orderness < 0 or allowed_lateness < 0:
            raise ValueError("out_of_orderness and allowed_lateness must be >= 0")
        self.size, self.slide = size, slide or size
        self.ooo, self.lateness = out_of_orderness, allowed_lateness
        self.watermark = -(10 ** 18)
        self.max_event_time = -(10 ** 18)
        self.state: dict[tuple[str, int, int], list] = {}      # (key, start, end) -> [count, total]
        self.fired: set[tuple[str, int, int]] = set()
        self.late_events: list[Event] = []                      # the side output

    def _windows_for(self, t: int) -> list[tuple[int, int]]:
        return tumbling_windows(t, self.size) if self.slide == self.size else sliding_windows(t, self.size, self.slide)

    def process(self, ev: Event) -> list[Emission]:
        out: list[Emission] = []
        accepted = False
        for start, end in self._windows_for(ev.event_time):
            wid = (ev.key, start, end)
            if self.watermark >= end + self.lateness:
                continue                                        # this window is closed for good
            cell = self.state.setdefault(wid, [0, 0.0])
            cell[0] += 1
            cell[1] += ev.value
            accepted = True
            if wid in self.fired:                               # late but allowed: emit a correction
                out.append(Emission("update", ev.key, start, end, cell[0], round(cell[1], 6), self.watermark))
        if not accepted:
            self.late_events.append(ev)
        self.max_event_time = max(self.max_event_time, ev.event_time)
        self.watermark = max(self.watermark, self.max_event_time - self.ooo)
        out.extend(self._fire())
        self._evict()
        return out

    def _fire(self) -> list[Emission]:
        ready = sorted((w for w in self.state if w not in self.fired and w[2] <= self.watermark), key=lambda w: (w[2], w[0], w[1]))
        out = []
        for w in ready:
            self.fired.add(w)
            c, s = self.state[w]
            out.append(Emission("on_time", w[0], w[1], w[2], c, round(s, 6), self.watermark))
        return out

    def _evict(self) -> None:
        dead = [w for w in self.fired if w[2] + self.lateness <= self.watermark]
        for w in dead:                                          # bounded state: closed windows are dropped
            self.fired.discard(w)
            self.state.pop(w, None)

    def close(self) -> list[Emission]:
        """End of stream: the watermark jumps to +infinity, every remaining window fires."""
        self.watermark = 10 ** 18
        out = self._fire()
        self.state.clear()
        self.fired.clear()
        return out


class SessionOperator:
    """Session windows: a session ends after ``gap`` seconds without an event for that key. Sessions merge when a
    (late) event bridges two of them. Allowed lateness is not supported here: an event that cannot extend or join
    an open session goes to the side output."""

    def __init__(self, gap: int, out_of_orderness: int = 0):
        self.gap, self.ooo = gap, out_of_orderness
        self.watermark = -(10 ** 18)
        self.max_event_time = -(10 ** 18)
        self.sessions: dict[str, list[list]] = defaultdict(list)   # key -> [[start, end(=last+gap), count, total], ...]
        self.late_events: list[Event] = []

    def process(self, ev: Event) -> list[Emission]:
        if ev.event_time + self.gap <= self.watermark:
            self.late_events.append(ev)
        else:
            new = [ev.event_time, ev.event_time + self.gap, 1, ev.value]
            keep = []
            for s in self.sessions[ev.key]:
                if s[0] <= new[1] and new[0] <= s[1]:           # overlaps: merge
                    new = [min(s[0], new[0]), max(s[1], new[1]), s[2] + new[2], s[3] + new[3]]
                else:
                    keep.append(s)
            keep.append(new)
            self.sessions[ev.key] = keep
        self.max_event_time = max(self.max_event_time, ev.event_time)
        self.watermark = max(self.watermark, self.max_event_time - self.ooo)
        return self._fire()

    def _fire(self) -> list[Emission]:
        out = []
        for key, lst in self.sessions.items():
            still = []
            for s in lst:
                if s[1] <= self.watermark:
                    out.append(Emission("on_time", key, s[0], s[1], s[2], round(s[3], 6), self.watermark))
                else:
                    still.append(s)
            self.sessions[key] = still
        return sorted(out, key=lambda e: (e.end, e.key))

    def close(self) -> list[Emission]:
        self.watermark = 10 ** 18
        return self._fire()


def run_stream(op, events: Iterable[Event]) -> tuple[list[Emission], list[Event]]:
    emissions: list[Emission] = []
    for ev in events:
        emissions.extend(op.process(ev))
    emissions.extend(op.close())
    return emissions, op.late_events


def final_results(emissions: Iterable[Emission]) -> dict[tuple[str, int, int], tuple[int, float]]:
    """Last emission per window wins (updates supersede the on-time result)."""
    final: dict[tuple[str, int, int], tuple[int, float]] = {}
    for e in emissions:
        final[(e.key, e.start, e.end)] = (e.count, e.total)
    return final


def batch_truth(events: Iterable[Event], size: int, slide: Optional[int] = None) -> dict[tuple[str, int, int], tuple[int, float]]:
    """What a batch job over the complete data would compute: the ground truth for every streaming setting."""
    slide = slide or size
    agg: dict[tuple[str, int, int], list] = {}
    for ev in events:
        wins = tumbling_windows(ev.event_time, size) if slide == size else sliding_windows(ev.event_time, size, slide)
        for s, e in wins:
            cell = agg.setdefault((ev.key, s, e), [0, 0.0])
            cell[0] += 1
            cell[1] += ev.value
    return {k: (v[0], round(v[1], 6)) for k, v in agg.items()}


def generate_stream(n: int = 20_000, duration: int = 3_600, keys: int = 5, seed: int = 11) -> list[Event]:
    """Events in ARRIVAL order. Network delay: 85% 0-3 s, 12% ~exp(mean 20 s), 3% uniform 60-180 s."""
    import numpy as np
    rng = np.random.default_rng(seed)
    t = np.sort(rng.integers(0, duration, n))
    r = rng.random(n)
    delay = np.where(r < 0.85, rng.uniform(0, 3, n), np.where(r < 0.97, rng.exponential(20, n), rng.uniform(60, 180, n)))
    order = np.argsort(t + delay, kind="stable")
    return [Event(int(i), f"sensor-{int(i) % keys}", int(t[i]), 1.0) for i in order]
