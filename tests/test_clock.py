"""Unit tests for the shared deterministic VirtualClock helper."""

from __future__ import annotations

import asyncio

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
