"""Shared deterministic virtual clock and asyncio sleeper for zero-wall-time async tests."""

from __future__ import annotations

import asyncio
import heapq
import time
from collections.abc import Callable

DEFAULT_IDLE_TIMEOUT_SEC = 5.0


class VirtualClock:
    """Deterministic virtual clock and asyncio sleeper for zero-wall-time tests."""

    def __init__(self, start_mono: float = 1000.0, start_wall: float = 1_700_000_000.0) -> None:
        self.now_mono = start_mono
        self.now_wall = start_wall
        self._seq = 0
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []
        self.sleep_calls: list[float] = []

    def monotonic(self) -> float:
        return self.now_mono

    def wall_time(self) -> float:
        return self.now_wall

    async def sleep(self, delay: float) -> None:
        self.sleep_calls.append(delay)
        if delay <= 0:
            await asyncio.sleep(0)
            return
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[None] = loop.create_future()
        self._seq += 1
        heapq.heappush(self._sleepers, (self.now_mono + delay, self._seq, fut))
        try:
            await fut
        except asyncio.CancelledError:
            if not fut.done():
                fut.cancel()
            raise

    async def flush(self, *, settle_sec: float = 0.015) -> None:
        """Yield to the event loop and let aiosqlite background-thread completions settle."""
        for _ in range(4):
            await asyncio.sleep(0)
        if settle_sec > 0:
            await asyncio.sleep(settle_sec)
        for _ in range(4):
            await asyncio.sleep(0)

    def _peek_next_wake(self) -> float | None:
        while self._sleepers:
            wake_at, _, fut = self._sleepers[0]
            if fut.done():
                heapq.heappop(self._sleepers)
                continue
            return wake_at
        return None

    async def advance(self, delta: float) -> None:
        """Advance virtual time by delta seconds, firing every sleeper in exact chronological order."""
        target = self.now_mono + max(0.0, delta)
        await self.flush()
        while True:
            wake_at = self._peek_next_wake()
            if wake_at is None or wake_at > target + 1e-12:
                break
            _, _, fut = heapq.heappop(self._sleepers)
            step = max(0.0, wake_at - self.now_mono)
            self.now_mono = wake_at
            self.now_wall += step
            if not fut.done():
                fut.set_result(None)
            await self.flush()
        remaining = max(0.0, target - self.now_mono)
        self.now_mono = target
        self.now_wall += remaining
        await self.flush()

    async def advance_until(
        self,
        predicate: Callable[[], bool],
        *,
        max_time: float = 120.0,
        idle_timeout_sec: float = DEFAULT_IDLE_TIMEOUT_SEC,
    ) -> None:
        """Step through scheduled wakeups until predicate() is True or max_time elapses."""
        deadline = self.now_mono + max_time
        await self.flush()
        while not predicate():
            next_wake = self._peek_next_wake()
            if next_wake is None:
                # Allow in-flight aiosqlite worker-thread commits/queries to finish under CI I/O latency.
                idle_deadline = time.monotonic() + idle_timeout_sec
                while time.monotonic() < idle_deadline:
                    await asyncio.sleep(0.005)
                    if predicate():
                        return
                    next_wake = self._peek_next_wake()
                    if next_wake is not None:
                        break
            if next_wake is None or next_wake > deadline:
                raise AssertionError(
                    f"Condition not met within {max_time}s virtual time "
                    f"(now={self.now_mono:.3f}, next_wake={next_wake})"
                )
            step = max(0.0, next_wake - self.now_mono)
            await self.advance(step)
