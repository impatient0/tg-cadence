"""Unit tests for the shared deterministic VirtualClock helper."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path

import aiosqlite
import pytest

from _clock import VirtualClock


async def test_virtual_clock_advance_until_waits_for_slow_async_io_with_no_sleepers() -> None:
    """advance_until must tolerate >125ms background I/O stalls when next_wake is None."""
    clock = VirtualClock(start_mono=1000.0)
    done = False

    async def slow_io() -> None:
        nonlocal done
        await asyncio.sleep(0.20)
        done = True

    task = asyncio.create_task(slow_io())
    try:
        await clock.advance_until(lambda: done, idle_timeout_sec=2.0)
        assert done is True
        assert clock.now_mono == 1000.0
    finally:
        await task


async def test_virtual_clock_advance_until_raises_after_idle_timeout() -> None:
    clock = VirtualClock(start_mono=1000.0)
    with pytest.raises(AssertionError, match="next_wake=None"):
        await clock.advance_until(lambda: False, idle_timeout_sec=0.05)


async def test_virtual_clock_advance_waits_for_slow_aiosqlite_chain_before_warping_time(
    tmp_path: Path,
) -> None:
    """advance() must drain multi-step >15ms aiosqlite worker-thread chains before advancing now_mono."""
    clock = VirtualClock(start_mono=1000.0)
    events: list[str] = []

    def _slow_io(ms: int) -> int:
        time.sleep(ms / 1000.0)
        return ms

    async with aiosqlite.connect(tmp_path / "slow.db") as conn:
        await conn.create_function("slow_io", 1, _slow_io)

        async def _job_then_delayed_typing() -> None:
            # Simulate sequential SQLite commits taking 200ms total before registering a 1.5s sleeper.
            async with conn.execute("SELECT slow_io(100);") as cur:
                await cur.fetchone()
            async with conn.execute("SELECT slow_io(100);") as cur:
                await cur.fetchone()
            await clock.sleep(1.5)
            events.append("typed")

        task = asyncio.create_task(_job_then_delayed_typing())
        try:
            await clock.advance(1.0)
            assert clock.now_mono == pytest.approx(1001.0)
            assert events == []

            await clock.advance(0.6)
            assert clock.now_mono == pytest.approx(1001.6)
            assert events == ["typed"]
        finally:
            await task


async def test_virtual_clock_advance_waits_for_mid_step_slow_aiosqlite_between_sleepers(
    tmp_path: Path,
) -> None:
    """advance() must not skip a second sleeper scheduled after a slow mid-advance aiosqlite query."""
    clock = VirtualClock(start_mono=1000.0)
    events: list[tuple[str, float]] = []

    def _slow_io(ms: int) -> int:
        time.sleep(ms / 1000.0)
        return ms

    async with aiosqlite.connect(tmp_path / "slow_mid.db") as conn:
        await conn.create_function("slow_io", 1, _slow_io)

        async def _two_phase_worker() -> None:
            await clock.sleep(1.0)
            events.append(("phase1", clock.monotonic()))
            async with conn.execute("SELECT slow_io(120);") as cur:
                await cur.fetchone()
            await clock.sleep(1.0)
            events.append(("phase2", clock.monotonic()))

        task = asyncio.create_task(_two_phase_worker())
        try:
            await clock.advance(2.5)
            assert clock.now_mono == pytest.approx(1002.5)
            assert events == [("phase1", 1001.0), ("phase2", 1002.0)]
        finally:
            await task


async def test_virtual_clock_drains_post_db_create_task_continuations(
    tmp_path: Path,
) -> None:
    """flush/advance must run full post-DB drain turns so create_task(clock.sleep(...)) registers."""
    async with aiosqlite.connect(tmp_path / "fast.db") as conn:
        for pre_yields in range(0, 11):
            clock = VirtualClock(start_mono=1000.0)
            events: list[str] = []
            spawned: list[asyncio.Task[None]] = []

            async def _delayed_emit() -> None:
                await clock.sleep(0.5)
                events.append("fired")

            async def _fast_db_then_spawn(hops: int) -> None:
                for _ in range(hops):
                    await asyncio.sleep(0)
                async with conn.execute("SELECT 1;") as cur:
                    await cur.fetchone()
                spawned.append(asyncio.create_task(_delayed_emit()))

            task = asyncio.create_task(_fast_db_then_spawn(pre_yields))
            try:
                await clock.advance(1.0)
                assert events == ["fired"], f"Missed post-DB spawned sleeper for pre_yields={pre_yields}"
            finally:
                for pending in (task, *spawned):
                    if not pending.done():
                        pending.cancel()
                await asyncio.gather(task, *spawned, return_exceptions=True)
