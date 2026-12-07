"""模拟时钟：默认冻结，只随 /control/advance 推进（模拟秒）。"""
from __future__ import annotations

import threading


class SimClock:
    def __init__(self, start: int = 1_000_000):
        self._now = start
        self._lock = threading.Lock()

    def now(self) -> int:
        with self._lock:
            return self._now

    def advance(self, seconds: int) -> int:
        if seconds < 0:
            raise ValueError("不能回拨时钟")
        with self._lock:
            self._now += seconds
            return self._now
