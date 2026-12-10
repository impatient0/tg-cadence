"""Shared deterministic virtual clock and asyncio sleeper for zero-wall-time async tests."""

from __future__ import annotations

import asyncio
import functools
import heapq
import time
import weakref
from collections.abc import Callable
from typing import Any

import aiosqlite

DEFAULT_IDLE_TIMEOUT_SEC = 5.0
_EVENT_LOOP_DRAIN_TURNS = 12


class _LoopDbState:
    """Per-event-loop counter, sequence stamp, and idle signal for aiosqlite worker operations."""

    __slots__ = ("in_flight", "op_seq", "idle_event")

    def __init__(self) -> None:
        self.in_flight = 0
        self.op_seq = 0
        self.idle_event = asyncio.Event()
        self.idle_event.set()


_LOOP_DB_STATES: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, _LoopDbState] = (
    weakref.WeakKeyDictionary()
)


def _get_loop_db_state(loop: asyncio.AbstractEventLoop) -> _LoopDbState:
    state = _LOOP_DB_STATES.get(loop)
    if state is None:
        state = _LoopDbState()
        _LOOP_DB_STATES[loop] = state
    return state


def _install_aiosqlite_quiescence_hooks() -> None:
    """Wrap aiosqlite worker-thread entrypoints once so VirtualClock.flush awaits DB quiescence."""
    if getattr(aiosqlite.Connection, "_virtual_clock_hooked", False):
        return

    orig_connect = aiosqlite.Connection._connect
    orig_execute = aiosqlite.Connection._execute

    @functools.wraps(orig_connect)
    async def _tracked_connect(self: aiosqlite.Connection) -> aiosqlite.Connection:
        if self._connection is not None:
            return await orig_connect(self)
        state = _get_loop_db_state(asyncio.get_running_loop())
        state.op_seq += 1
        state.in_flight += 1
        state.idle_event.clear()
        try:
            return await orig_connect(self)
        finally:
            state.op_seq += 1
            state.in_flight -= 1
            if state.in_flight <= 0:
                state.in_flight = 0
                state.idle_event.set()

    @functools.wraps(orig_execute)
    async def _tracked_execute(
        self: aiosqlite.Connection,
        fn: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        state = _get_loop_db_state(asyncio.get_running_loop())
        state.op_seq += 1
        state.in_flight += 1
        state.idle_event.clear()
        try:
            return await orig_execute(self, fn, *args, **kwargs)
        finally:
            state.op_seq += 1
            state.in_flight -= 1
            if state.in_flight <= 0:
                state.in_flight = 0
                state.idle_event.set()

    aiosqlite.Connection._connect = _tracked_connect  # type: ignore[method-assign]
    aiosqlite.Connection._execute = _tracked_execute  # type: ignore[method-assign]
    aiosqlite.Connection._virtual_clock_hooked = True  # type: ignore[attr-defined]


_install_aiosqlite_quiescence_hooks()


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

    async def _drain_until_quiescent(self, deadline: float, idle_timeout_sec: float) -> None:
        db_state = _get_loop_db_state(asyncio.get_running_loop())
        while True:
            if db_state.in_flight > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Timed out after {idle_timeout_sec:.2f}s waiting for "
                        f"{db_state.in_flight} in-flight aiosqlite operation(s) to settle"
                    )
                await asyncio.wait_for(db_state.idle_event.wait(), timeout=remaining)
                continue

            # Require a full undisturbed drain pass with zero DB starts or completions so any
            # post-DB asyncio.create_task(...) continuations register their sleepers before return.
            observed_seq = db_state.op_seq
            quiescent = True
            for _ in range(_EVENT_LOOP_DRAIN_TURNS):
                await asyncio.sleep(0)
                if db_state.in_flight > 0 or db_state.op_seq != observed_seq:
                    quiescent = False
                    break
            if quiescent:
                return

    async def flush(
        self,
        *,
        settle_sec: float = 0.0,
        idle_timeout_sec: float = DEFAULT_IDLE_TIMEOUT_SEC,
    ) -> None:
        """Drain ready event-loop turns and in-flight aiosqlite worker-thread operations to quiescence."""
        deadline = time.monotonic() + idle_timeout_sec
        await self._drain_until_quiescent(deadline, idle_timeout_sec)
        if settle_sec > 0:
            await asyncio.sleep(settle_sec)
            await self._drain_until_quiescent(deadline, idle_timeout_sec)

    def _peek_next_wake(self) -> float | None:
        while self._sleepers:
            wake_at, _, fut = self._sleepers[0]
            if fut.done():
                heapq.heappop(self._sleepers)
                continue
            return wake_at
        return None

    async def advance(
        self,
        delta: float,
        *,
        idle_timeout_sec: float = DEFAULT_IDLE_TIMEOUT_SEC,
    ) -> None:
        """Advance virtual time by delta seconds, firing every sleeper in exact chronological order."""
        target = self.now_mono + max(0.0, delta)
        await self.flush(idle_timeout_sec=idle_timeout_sec)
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
            await self.flush(idle_timeout_sec=idle_timeout_sec)
        remaining = max(0.0, target - self.now_mono)
        self.now_mono = target
        self.now_wall += remaining
        await self.flush(idle_timeout_sec=idle_timeout_sec)

    async def advance_until(
        self,
        predicate: Callable[[], bool],
        *,
        max_time: float = 120.0,
        idle_timeout_sec: float = DEFAULT_IDLE_TIMEOUT_SEC,
    ) -> None:
        """Step through scheduled wakeups until predicate() is True or max_time elapses."""
        deadline = self.now_mono + max_time
        await self.flush(idle_timeout_sec=idle_timeout_sec)
        while not predicate():
            next_wake = self._peek_next_wake()
            if next_wake is None:
                # Allow any non-aiosqlite background coroutine I/O to finish and schedule a sleeper.
                idle_deadline = time.monotonic() + idle_timeout_sec
                while time.monotonic() < idle_deadline:
                    await asyncio.sleep(0.005)
                    await self.flush(idle_timeout_sec=max(0.05, idle_deadline - time.monotonic()))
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
            await self.advance(step, idle_timeout_sec=idle_timeout_sec)
