"""Comprehensive tests for Cadence Protocol v1.7 mechanical per-dialog StyleProfile."""

from __future__ import annotations

import asyncio
import contextlib
import heapq
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx
import httpx2
import pytest
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from telethon.tl import types

from tg_cadence.auth import mint_dialog_token, mint_token
from tg_cadence.config import Settings
from tg_cadence.db import _STYLE_SCAN_LIMIT, DenylistedChatError, SqliteStore
from tg_cadence.mcp_server import create_asgi_app
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    MediaMetadata,
    MessageOrigin,
    MessageReaction,
    MessageRecord,
    OutboundBubble,
    OutboundJobRecord,
    StickerRecord,
)
from tg_cadence.tg_client import TelegramAdapter
from tg_cadence.webhook import WebhookDispatcher

OWNER_ID = 999_001
CHAT_ID = 100_101
OTHER_CHAT_ID = 200_202
MCP_SECRET = "m" * 32
WEBHOOK_SECRET = "whsec-style-profile-test-secret"
WEBHOOK_URL = "https://agent.example.com/hooks/tg-cadence"
NOW = 1_800_000_000
DAY = 86400


def _msg(
    chat_id: int,
    msg_id: int,
    *,
    is_outgoing: bool,
    origin: MessageOrigin,
    text: str | None = "ok",
    ts: int = NOW - 100,
    media_type: str | None = None,
    media_meta: MediaMetadata | None = None,
    reply_to_msg_id: int | None = None,
    reactions: list[MessageReaction] | None = None,
) -> MessageRecord:
    return MessageRecord(
        chat_id=chat_id,
        msg_id=msg_id,
        sender_id=OWNER_ID if is_outgoing else chat_id,
        is_outgoing=is_outgoing,
        origin=origin,
        text=text,
        media_type=media_type,
        media_meta=media_meta,
        reply_to_msg_id=reply_to_msg_id,
        reactions=reactions or [],
        timestamp=ts,
        ingested_at=ts,
    )


def _owner_texts(snippet: Any) -> list[str]:
    return [m.text for m in snippet.messages if m.role == "owner" and m.text is not None]


def _peer_texts(snippet: Any) -> list[str]:
    return [m.text for m in snippet.messages if m.role == "peer" and m.text is not None]


class _FakeClock:
    def __init__(self, start_mono: float = 1000.0, start_wall: float = 1_795_392_600.0) -> None:
        self.now_mono = start_mono
        self.now_wall = start_wall
        self._seq = 0
        self._sleepers: list[tuple[float, int, asyncio.Future[None]]] = []

    def monotonic(self) -> float:
        return self.now_mono

    def wall_time(self) -> float:
        return self.now_wall

    async def sleep(self, delay: float) -> None:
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

    async def advance(self, seconds: float) -> None:
        target = self.now_mono + max(0.0, seconds)
        await asyncio.sleep(0.01)
        while self._sleepers and self._sleepers[0][0] <= target + 1e-12:
            wake_at, _, fut = heapq.heappop(self._sleepers)
            if fut.done():
                continue
            delta = max(0.0, wake_at - self.now_mono)
            self.now_mono = wake_at
            self.now_wall += delta
            fut.set_result(None)
            await asyncio.sleep(0.01)
        if target > self.now_mono:
            delta = target - self.now_mono
            self.now_mono = target
            self.now_wall += delta
        await asyncio.sleep(0.01)


class _StubTelethonClient:
    def __init__(self, *, owner_id: int = OWNER_ID) -> None:
        self.owner_id = owner_id
        self.handlers: list[tuple[Any, Any]] = []

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def is_user_authorized(self) -> bool:
        return True

    async def get_me(self) -> types.User:
        return types.User(id=self.owner_id, first_name="Owner", username="owner")

    async def get_dialogs(self, limit: int = 50) -> list[Any]:
        del limit
        return []

    def add_event_handler(self, cb: Any, builder: Any) -> None:
        self.handlers.append((cb, builder))

    def remove_event_handler(self, cb: Any, builder: Any) -> None:
        self.handlers = [(c, b) for c, b in self.handlers if c is not cb or b is not builder]


@contextlib.asynccontextmanager
async def _open_mcp_session(
    app: Any,
    surface_path: str,
    token: str,
) -> AsyncIterator[ClientSession]:
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url="http://testserver",
        headers={"Authorization": f"Bearer {token}"},
    ) as client:
        async with streamable_http_client(f"http://testserver{surface_path}", http_client=client) as (
            read_stream,
            write_stream,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                yield session


async def test_style_profile_denylist_scoping_and_anti_collapse(tmp_path: Path) -> None:
    db_path = tmp_path / "style.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        for blocked_id in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID):
            with pytest.raises(DenylistedChatError):
                await store.get_style_profile(blocked_id, now=NOW)

        # Unknown non-denylisted chat returns None (cold start).
        assert await store.get_style_profile(CHAT_ID, now=NOW) is None

        # Populate another chat with rich authentic messages; must never leak into CHAT_ID.
        await store.upsert_messages(
            [
                _msg(OTHER_CHAT_ID, i, is_outgoing=True, origin="human", text=f"other chat {i} 🎉🎉", ts=NOW - 500 + i * 100)
                for i in range(1, 7)
            ]
        )
        assert await store.get_style_profile(CHAT_ID, now=NOW) is None

        # In CHAT_ID: insert daemon messages + backfilled 'unknown' messages recorded in outbound_jobs,
        # plus only 2 authentic human/unknown turns -> must still be cold start (< 3).
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=True, origin="daemon", text="Daemon reply one.", ts=NOW - 1000),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="daemon", text="Daemon reply two.", ts=NOW - 900),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="unknown", text="Backfilled daemon msg.", ts=NOW - 800),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="authentic one", ts=NOW - 700),
                _msg(CHAT_ID, 5, is_outgoing=True, origin="unknown", text="authentic two", ts=NOW - 500),
            ]
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="job-daemon-backfill",
                chat_id=CHAT_ID,
                job_type="send_message",
                bubbles=[OutboundBubble(text="Backfilled daemon msg.")],
                status="sent",
                sent_msg_ids=[3],
                created_at=NOW - 800,
                updated_at=NOW - 800,
            )
        )
        assert await store.get_style_profile(CHAT_ID, now=NOW) is None

        # Add a 3rd authentic turn -> profile activates, excluding daemon msg 1, 2, 3.
        await store.upsert_message(
            _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="authentic three", ts=NOW - 300)
        )
        profile = await store.get_style_profile(CHAT_ID, now=NOW)
        assert profile is not None
        assert profile.sample_size_turns == 3
        assert profile.latest_owner_msg_id == 6
        sampled_texts = [t for c in profile.candidates for t in _owner_texts(c)]
        assert sampled_texts == ["authentic one", "authentic two", "authentic three"]
        assert profile.top_emojis == []


async def test_style_profile_excludes_soft_deleted_messages_when_column_exists(tmp_path: Path) -> None:
    db_path = tmp_path / "deleted.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=False, origin="peer", text="deleted peer", ts=NOW - 410),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="kept one", ts=NOW - 400),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="deleted two", ts=NOW - 300),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="kept three", ts=NOW - 200),
                _msg(CHAT_ID, 5, is_outgoing=True, origin="human", text="kept four", ts=NOW - 100),
            ]
        )
        await store.connection.execute(
            "UPDATE messages SET deleted_at = ? WHERE chat_id = ? AND msg_id IN (1, 3)",
            (NOW - 50, CHAT_ID),
        )
        await store.connection.commit()

        profile = await store.get_style_profile(CHAT_ID, now=NOW)
        assert profile is not None
        assert profile.sample_size_turns == 3
        assert profile.latest_owner_msg_id == 5
        sampled_texts = [t for c in profile.candidates for t in _owner_texts(c)]
        assert "deleted two" not in sampled_texts
        assert sampled_texts == ["kept one", "kept three", "kept four"]
        assert all(_peer_texts(c) == [] for c in profile.candidates)


async def test_style_profile_lookback_dormant_fallback_365_ceiling_and_scan_cap(tmp_path: Path) -> None:
    db_path = tmp_path / "lookback.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        # 2 turns at 200 days ago (outside 180d, inside 365d) + 3 turns at 400 days ago (>365d).
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=True, origin="human", text="ancient 1", ts=NOW - 400 * DAY),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="ancient 2", ts=NOW - 399 * DAY),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="ancient 3", ts=NOW - 398 * DAY),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="dormant 1", ts=NOW - 250 * DAY),
                _msg(CHAT_ID, 5, is_outgoing=True, origin="human", text="dormant 2", ts=NOW - 200 * DAY),
            ]
        )
        # Only 2 turns within 365d (ancient turns >365d must never be sampled) -> None.
        assert await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW) is None

        # Add 1 turn inside 180d -> primary window still has <3 turns, so dormant fallback
        # activates up to 365d and finds 3 turns (never ancient 400d turns).
        await store.upsert_message(
            _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="recent 1", ts=NOW - 10 * DAY)
        )
        dormant_profile = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW)
        assert dormant_profile is not None
        assert dormant_profile.sample_size_turns == 3
        assert dormant_profile.latest_owner_msg_id == 6
        dormant_texts = [t for c in dormant_profile.candidates for t in _owner_texts(c)]
        assert dormant_texts == ["dormant 1", "dormant 2", "recent 1"]

        # Add 2 more turns inside 180d -> primary 180d window now has 3 turns, so dormant 200d+ turns are NOT sampled.
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 7, is_outgoing=True, origin="human", text="recent 2", ts=NOW - 5 * DAY),
                _msg(CHAT_ID, 8, is_outgoing=True, origin="human", text="recent 3", ts=NOW - 2 * DAY),
            ]
        )
        primary_profile = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW)
        assert primary_profile is not None
        assert primary_profile.sample_size_turns == 3
        assert primary_profile.latest_owner_msg_id == 8
        primary_texts = [t for c in primary_profile.candidates for t in _owner_texts(c)]
        assert primary_texts == ["recent 1", "recent 2", "recent 3"]

    # Verify the old 300-message bottleneck is lifted and the raised _STYLE_SCAN_LIMIT caps huge histories.
    assert _STYLE_SCAN_LIMIT >= 2500
    db_path2 = tmp_path / "scan_cap.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        msgs_350 = [
            _msg(
                CHAT_ID,
                i,
                is_outgoing=True,
                origin="human",
                text=f"turn {i}",
                ts=NOW - 400_000 + i * 120,
            )
            for i in range(1, 351)
        ]
        await store.upsert_messages(msgs_350)
        uncapped = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW)
        assert uncapped is not None
        assert uncapped.sample_size_turns == 350
        assert uncapped.latest_owner_msg_id == 350
        assert len(uncapped.candidates) == 40

        extra_msgs = [
            _msg(
                CHAT_ID,
                i,
                is_outgoing=True,
                origin="human",
                text=f"turn {i}",
                ts=NOW - 400_000 + i * 120,
            )
            for i in range(351, _STYLE_SCAN_LIMIT + 51)
        ]
        await store.upsert_messages(extra_msgs)
        capped = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW)
        assert capped is not None
        assert capped.sample_size_turns == _STYLE_SCAN_LIMIT
        assert capped.latest_owner_msg_id == _STYLE_SCAN_LIMIT + 50
        assert len(capped.candidates) == 40
        sampled_texts = [t for c in capped.candidates for t in _owner_texts(c)]
        assert all(int(text.split()[1]) >= 51 for text in sampled_texts)


async def test_style_profile_gap_bounded_peer_bursts_quote_replies_and_stratification(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "turns.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        long_prompt = (
            "Hey, I wanted to double check whether Thursday afternoon works for our design review session"
        )
        assert len(long_prompt) > 80

        await store.upsert_messages(
            [
                # Turn 1 (first owner turn in window) preceded by a 2-message peer burst within gap
                _msg(CHAT_ID, 1, is_outgoing=False, origin="peer", text="yo", ts=NOW - 10_030),
                _msg(CHAT_ID, 2, is_outgoing=False, origin="peer", text="you around?", ts=NOW - 10_015),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="yeah", ts=NOW - 10_000),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="quick sec", ts=NOW - 9_960),
                # Non-text peer photo followed by Turn 2 -> media metadata preserved verbatim
                _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text=None, media_type="photo", ts=NOW - 8_500),
                _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="looks clean", ts=NOW - 8_450),
                # Full multi-message peer burst with full long_prompt preserved (no 80-char truncation)
                _msg(CHAT_ID, 7, is_outgoing=False, origin="peer", text=long_prompt, ts=NOW - 8_420),
                _msg(
                    CHAT_ID,
                    8,
                    is_outgoing=False,
                    origin="peer",
                    text=None,
                    media_type="sticker",
                    media_meta=MediaMetadata(sticker_emoji="🙏"),
                    ts=NOW - 8_410,
                ),
                _msg(
                    CHAT_ID,
                    9,
                    is_outgoing=True,
                    origin="human",
                    text="yep works for me",
                    reply_to_msg_id=7,
                    ts=NOW - 8_400,
                ),
                # Multi-hour silence (> 1800s default max_prompt_gap_sec) -> Turn 4 must NOT attach old peer msg
                _msg(CHAT_ID, 10, is_outgoing=False, origin="peer", text="goodnight!", ts=NOW - 7_200),
                _msg(CHAT_ID, 11, is_outgoing=True, origin="human", text="morning, also check email", ts=NOW - 1_000),
                # Daemon reply breaks pending peer burst so Turn 5 does NOT attach pre-daemon peer message
                _msg(CHAT_ID, 12, is_outgoing=False, origin="peer", text="before daemon", ts=NOW - 500),
                _msg(CHAT_ID, 13, is_outgoing=True, origin="daemon", text="daemon reply", ts=NOW - 490),
                _msg(CHAT_ID, 14, is_outgoing=True, origin="human", text="human follow-up", ts=NOW - 400),
            ]
        )
        profile_single = await store.get_style_profile(CHAT_ID, now=NOW, max_exchange_turns=1)
        assert profile_single is not None
        assert profile_single.sample_size_turns == 5
        assert len(profile_single.candidates) == 5

        s1, s2, s3, s4, s5 = profile_single.candidates
        assert [c.snippet_id for c in profile_single.candidates] == ["s1", "s2", "s3", "s4", "s5"]

        # s1: leading multi-message peer burst attached + multi-bubble owner reply
        assert s1.kind == "reply"
        assert [(m.role, m.text) for m in s1.messages] == [
            ("peer", "yo"),
            ("peer", "you around?"),
            ("owner", "yeah"),
            ("owner", "quick sec"),
        ]

        # s2: peer photo preserved cleanly
        assert s2.kind == "reaction_or_short"
        assert [(m.role, m.media_type, m.text) for m in s2.messages] == [
            ("peer", "photo", None),
            ("owner", None, "looks clean"),
        ]

        # s3: full long peer prompt + sticker_emoji + owner quote_reply
        assert s3.kind == "quote_reply"
        assert s3.messages[0].text == long_prompt
        assert s3.messages[1].media_type == "sticker"
        assert s3.messages[1].sticker_emoji == "🙏"
        assert s3.messages[2].text == "yep works for me"
        assert s3.messages[2].reply_to_msg_id == 7

        # s4: multi-hour silence detaches "goodnight!" -> owner_initiated
        assert s4.kind == "owner_initiated"
        assert [(m.role, m.text) for m in s4.messages] == [
            ("owner", "morning, also check email"),
        ]

        # s5: daemon intervention excluded & clears pending peer burst
        assert s5.kind == "owner_initiated"
        assert [(m.role, m.text) for m in s5.messages] == [
            ("owner", "human follow-up"),
        ]

        # Default v1.8 max_exchange_turns=6 widens contiguous turns 1..3 without overlapping owner turns
        widened_profile = await store.get_style_profile(CHAT_ID, now=NOW)
        assert widened_profile is not None
        assert widened_profile.sample_size_turns == 5
        assert len(widened_profile.candidates) == 3
        w1, w2, w3 = widened_profile.candidates
        assert w1.kind == "quote_reply"
        assert [m.msg_id for m in w1.messages] == [1, 2, 3, 4, 5, 6, 7, 8, 9]
        assert [m.msg_id for m in w2.messages] == [11]
        assert [m.msg_id for m in w3.messages] == [14]

    # Recency-weighted stratified sampling (max_candidates=8) + trivial single-bubble dedup
    db_path2 = tmp_path / "stratified.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        turns_data = [
            "ок", "sounds good", "ок", "let me check", "ок", "tomorrow morning",
            "ок", "send the link", "ок", "on my way", "ок", "see you at five",
            "ок", "grabbing coffee first", "looks great", "just pushed the fix",
            "almost ready", "done!",
        ]
        batch = []
        for idx, text in enumerate(turns_data, start=1):
            ts = NOW - (len(turns_data) - idx + 1) * 300
            batch.append(_msg(CHAT_ID, idx * 2 - 1, is_outgoing=False, origin="peer", text=f"ping {idx}", ts=ts - 10))
            batch.append(_msg(CHAT_ID, idx * 2, is_outgoing=True, origin="human", text=text, ts=ts))
        await store.upsert_messages(batch)

        profile = await store.get_style_profile(CHAT_ID, now=NOW, max_candidates=8, max_exchange_turns=1)
        assert profile is not None
        assert profile.sample_size_turns == 18
        assert len(profile.candidates) == 8
        sampled_bubbles = [t for c in profile.candidates for t in _owner_texts(c)]
        assert sampled_bubbles.count("ок") <= 1
        recent_texts = set(turns_data[-6:])
        recent_sampled_count = sum(1 for text in sampled_bubbles if text in recent_texts)
        assert recent_sampled_count == 3

        widened_strat = await store.get_style_profile(CHAT_ID, now=NOW, max_candidates=8)
        assert widened_strat is not None
        assert widened_strat.sample_size_turns == 18
        assert len(widened_strat.candidates) == 6
        assert all(len(c.messages) == 6 for c in widened_strat.candidates)


async def test_style_profile_metrics_emojis_stickers_and_reaction_hygiene(
    tmp_path: Path,
) -> None:
    # Profile A: bursty (3 bubbles/turn), brief, lowercase, 0 periods, frequent emojis + stickers, NO reactions_json
    db_a = tmp_path / "style_a.db"
    async with SqliteStore(db_a, owner_user_id=OWNER_ID) as store:
        msgs: list[MessageRecord] = []
        mid = 1
        for turn_idx in range(6):
            base_ts = NOW - (6 - turn_idx) * 3600
            msgs.append(_msg(CHAT_ID, mid, is_outgoing=False, origin="peer", text=f"hey {turn_idx}", ts=base_ts - 10))
            mid += 1
            msgs.append(_msg(CHAT_ID, mid, is_outgoing=True, origin="human", text="хаха 😂", ts=base_ts))
            mid += 1
            msgs.append(_msg(CHAT_ID, mid, is_outgoing=True, origin="human", text="огонь 🔥", ts=base_ts + 5))
            mid += 1
            msgs.append(_msg(CHAT_ID, mid, is_outgoing=True, origin="human", text="❤️", ts=base_ts + 10))
            mid += 1
        # Add 5 owner stickers out of 23 authentic owner messages -> sticker_share = 5/23
        for s_idx in range(5):
            msgs.append(
                _msg(
                    CHAT_ID,
                    mid,
                    is_outgoing=True,
                    origin="human",
                    text=None,
                    media_type="sticker",
                    media_meta=MediaMetadata(sticker_emoji="🐸"),
                    ts=NOW - 500 + s_idx * 10,
                )
            )
            mid += 1
        await store.upsert_messages(msgs)

        prof_a = await store.get_style_profile(CHAT_ID, now=NOW)
        assert prof_a is not None
        assert prof_a.metrics.mean_bubbles == 3.0
        assert prof_a.metrics.median_bubble_chars == 6
        assert prof_a.metrics.lowercase_frac == 1.0
        assert prof_a.metrics.trailing_period_frac == 0.0
        assert prof_a.metrics.emoji_rate == 1.0
        assert prof_a.metrics.sticker_share == pytest.approx(5 / 23, abs=1e-4)
        assert prof_a.metrics.reaction_rate == 0.0
        assert "🐸" not in prof_a.top_emojis
        assert set(prof_a.top_emojis) == {"😂", "🔥", "❤️"}
        assert prof_a.top_reactions == []

    # Profile B: single-message, detailed, standard capitalization, periods, rare emojis,
    # no stickers, WITH reactions_json + completed daemon send_reaction exclusion.
    db_b = tmp_path / "style_b.db"
    async with SqliteStore(db_b, owner_user_id=OWNER_ID) as store:
        long_reply = (
            "I reviewed the full architecture proposal this morning and everything looks well aligned with our timeline."
        )
        assert len(long_reply) > 90
        msgs_b: list[MessageRecord] = []
        for idx in range(1, 7):
            ts = NOW - (7 - idx) * 3600
            msgs_b.append(
                _msg(CHAT_ID, idx * 2 - 1, is_outgoing=False, origin="peer", text=f"Update {idx}?", ts=ts - 20)
            )
            msgs_b.append(
                _msg(CHAT_ID, idx * 2, is_outgoing=True, origin="human", text=long_reply, ts=ts)
            )
        await store.upsert_messages(msgs_b)

        # msg 1, 3, 5: authentic chosen=True 👍 (3 + 1 from cancelled job 9 -> 4/6)
        # msg 7: chosen=True 🔥 from completed daemon send_reaction job (must be excluded from metrics & candidates!)
        # msg 9: chosen=True 🔥 from cancelled daemon job (NOT completed -> counts as authentic, count=1 < 2)
        # msg 11: chosen=False 🎉 (peer reaction, NOT owner -> ignored in reaction_rate/top_reactions)
        reaction_updates = {
            1: [{"emoji": "👍", "count": 1, "chosen": True}],
            3: [{"emoji": "👍", "count": 1, "chosen": True}],
            5: [{"emoji": "👍", "count": 1, "chosen": True}],
            7: [{"emoji": "🔥", "count": 1, "chosen": True}],
            9: [{"emoji": "🔥", "count": 1, "chosen": True}],
            11: [{"emoji": "🎉", "count": 1, "chosen": False}],
        }
        for target_mid, entries in reaction_updates.items():
            await store.connection.execute(
                "UPDATE messages SET reactions_json = ? WHERE chat_id = ? AND msg_id = ?",
                (json.dumps(entries), CHAT_ID, target_mid),
            )
        await store.connection.commit()

        await store.connection.executemany(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, payload_json, status, sent_msg_ids_json, created_at, updated_at
            ) VALUES (?, ?, 'send_reaction', ?, ?, '[]', ?, ?)
            """,
            [
                ("rxn-completed", CHAT_ID, json.dumps({"msg_id": 7, "emoji": "🔥"}), "completed", NOW - 100, NOW - 100),
                ("rxn-cancelled", CHAT_ID, json.dumps({"msg_id": 9, "emoji": "🔥"}), "cancelled", NOW - 90, NOW - 90),
            ],
        )
        await store.connection.commit()

        prof_b = await store.get_style_profile(CHAT_ID, now=NOW)
        assert prof_b is not None
        assert prof_b.metrics.mean_bubbles == 1.0
        assert prof_b.metrics.median_bubble_chars == len(long_reply)
        assert prof_b.metrics.lowercase_frac == 0.0
        assert prof_b.metrics.trailing_period_frac == 1.0
        assert prof_b.metrics.emoji_rate == 0.0
        assert prof_b.metrics.sticker_share == 0.0
        assert prof_b.metrics.reaction_rate == pytest.approx(4 / 6, abs=1e-4)
        assert prof_b.top_reactions == ["👍"]
        assert "🔥" not in prof_b.top_reactions
        assert "🎉" not in prof_b.top_reactions
        # Completed daemon reaction on peer msg 7 must be stripped from candidate reactions
        msg7 = next(m for c in prof_b.candidates for m in c.messages if m.msg_id == 7)
        assert msg7.reactions == []
        # Cancelled daemon reaction on peer msg 9 remains authentic
        msg9 = next(m for c in prof_b.candidates for m in c.messages if m.msg_id == 9)
        assert [r.emoji for r in msg9.reactions] == ["🔥"]


async def test_style_profile_intermediate_metrics_and_non_alpha_edge_cases(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "mid_bands.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        bubbles_per_turn = [
            ["Sounds good, let us check the calendar...", "sounds fine by me © 2026."],
            ["I will send the updated draft shortly..."],
            ["let me know what you think about it", "thanks so much 👍🏽👍🏽"],
            ["Checking the deployment logs right now."],
            ["everything looks solid on staging today", "ready whenever you are"],
            ["Awesome, let us ship it this evening 👨‍💻👨‍💻"],
        ]
        msgs: list[MessageRecord] = []
        mid = 1
        for idx, b_list in enumerate(bubbles_per_turn, start=1):
            base_ts = NOW - (10 - idx) * 3600
            msgs.append(
                _msg(CHAT_ID, mid, is_outgoing=False, origin="peer", text=f"peer question {idx}", ts=base_ts - 20)
            )
            mid += 1
            for offset, text in enumerate(b_list):
                msgs.append(
                    _msg(CHAT_ID, mid, is_outgoing=True, origin="human", text=text, ts=base_ts + offset * 5)
                )
                mid += 1
        for extra in range(4):
            msgs.append(
                _msg(CHAT_ID, mid, is_outgoing=False, origin="peer", text=f"extra {extra}", ts=NOW - 1000 + extra * 10)
            )
            mid += 1
        msgs.append(
            _msg(CHAT_ID, mid, is_outgoing=True, origin="human", text=None, media_type="sticker", ts=NOW - 500)
        )
        await store.upsert_messages(msgs)

        # Before setting any reactions_json (all NULL): reaction_rate == 0.0
        prof_null_rxn = await store.get_style_profile(CHAT_ID, now=NOW)
        assert prof_null_rxn is not None
        assert prof_null_rxn.metrics.reaction_rate == 0.0

        await store.connection.execute(
            "UPDATE messages SET reactions_json = ? WHERE chat_id = ? AND msg_id = 1",
            (json.dumps([{"emoji": "❤️", "count": 1, "chosen": True}]), CHAT_ID),
        )
        await store.connection.execute(
            "UPDATE messages SET reactions_json = '[]' WHERE chat_id = ? AND msg_id = 4",
            (CHAT_ID,),
        )
        await store.connection.commit()

        prof_mid = await store.get_style_profile(CHAT_ID, now=NOW)
        assert prof_mid is not None
        assert prof_mid.metrics.mean_bubbles == 1.5
        assert prof_mid.metrics.lowercase_frac == pytest.approx(5 / 9, abs=1e-4)
        assert prof_mid.metrics.trailing_period_frac == pytest.approx(2 / 9, abs=1e-4)
        assert prof_mid.metrics.emoji_rate == pytest.approx(2 / 9, abs=1e-4)
        assert prof_mid.metrics.sticker_share == 0.1
        assert prof_mid.metrics.reaction_rate == 0.1
        assert set(prof_mid.top_emojis) == {"👍🏽", "👨‍💻"}
        assert prof_mid.top_reactions == []

    # Non-alphabetic bubbles default lowercase_frac to 0.0
    db_path2 = tmp_path / "non_alpha.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                _msg(CHAT_ID, i, is_outgoing=True, origin="human", text="12345", ts=NOW - 2000 + i * 120)
                for i in range(1, 11)
            ]
        )
        prof_num = await store.get_style_profile(CHAT_ID, now=NOW, max_candidates=8)
        assert prof_num is not None
        assert prof_num.sample_size_turns == 10
        assert len(prof_num.candidates) == 8
        assert prof_num.metrics.lowercase_frac == 0.0


async def test_mcp_get_style_profile_surfaces_auth_and_read_chat_omission(tmp_path: Path) -> None:
    settings = Settings(
        _env_file=None,
        db_path=tmp_path / "mcp_style.db",
        session_path=tmp_path / "telegram.session",
        owner_user_id=OWNER_ID,
        mcp_secret=MCP_SECRET,
        style_lookback_days=180,
    )
    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(CHAT_ID, display_name="Alice")
        await store.upsert_contact(OTHER_CHAT_ID, display_name="Bob")

        now_ts = int(__import__("time").time())
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=False, origin="peer", text="hi", ts=now_ts - 400),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="hey there", ts=now_ts - 350),
                _msg(CHAT_ID, 3, is_outgoing=False, origin="peer", text="free later?", ts=now_ts - 300),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="yeah after 5", ts=now_ts - 250),
                _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text="cool", ts=now_ts - 200),
                _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="see ya", ts=now_ts - 150),
            ]
        )

        app = create_asgi_app(settings, store)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        scoped_ro = mint_token(MCP_SECRET, [CHAT_ID], "ro")
        dialog_rw = mint_dialog_token(MCP_SECRET, CHAT_ID, mode="rw")

        async with app.router.lifespan_context(app):
            for surface in ("/mcp", "/mcp/ro"):
                async with _open_mcp_session(app, surface, wild_ro) as sess:
                    res = await sess.call_tool("get_style_profile", {"chat_id": CHAT_ID})
                    assert not res.is_error
                    assert res.structured_content is not None
                    result = res.structured_content["result"]
                    assert result["sample_size_turns"] == 3
                    assert result["latest_owner_msg_id"] == 6
                    assert len(result["candidates"]) == 1
                    assert len(result["candidates"][0]["messages"]) == 6
                    assert "descriptors" not in result
                    assert "sample_turns" not in result

                    res_single = await sess.call_tool(
                        "get_style_profile",
                        {"chat_id": CHAT_ID, "max_exchange_turns": 1},
                    )
                    assert not res_single.is_error
                    assert len(res_single.structured_content["result"]["candidates"]) == 3

                    # Cold-start unknown non-denylisted chat returns null cleanly
                    res_unknown = await sess.call_tool("get_style_profile", {"chat_id": 555_555})
                    assert not res_unknown.is_error
                    assert res_unknown.structured_content == {"result": None}

                    # Denylisted chat is rejected
                    for blocked in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID):
                        err = await sess.call_tool("get_style_profile", {"chat_id": blocked})
                        assert err.is_error

                    # read_chat must NOT expose style_profile
                    read_res = await sess.call_tool("read_chat", {"chat_id": CHAT_ID})
                    assert not read_res.is_error
                    assert "style_profile" not in read_res.structured_content

            # Scoped token cannot query unauthorized chat_id
            async with _open_mcp_session(app, "/mcp/ro", scoped_ro) as sess_scoped:
                denied = await sess_scoped.call_tool("get_style_profile", {"chat_id": OTHER_CHAT_ID})
                assert denied.is_error

            # /mcp/dialog must NOT register get_style_profile and read_chat omits style_profile
            async with _open_mcp_session(app, "/mcp/dialog", dialog_rw) as sess_dlg:
                dlg_tools = {t.name for t in (await sess_dlg.list_tools()).tools}
                assert "get_style_profile" not in dlg_tools
                read_dlg = await sess_dlg.call_tool("read_chat", {})
                assert not read_dlg.is_error
                assert "style_profile" not in read_dlg.structured_content


async def test_webhook_peer_message_omits_style_profile_and_does_not_query_store(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = _FakeClock()
    now_wall = int(clock.wall_time())
    client = _StubTelethonClient(owner_id=OWNER_ID)
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def _mock_handler(request: httpx.Request) -> httpx.Response:
        raw_body = request.content
        captured.append((request, raw_body, json.loads(raw_body.decode("utf-8"))))
        return httpx.Response(200)

    http_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_handler))
    settings = Settings(
        _env_file=None,
        tg_api_id=123456,
        tg_api_hash="h" * 32,
        owner_user_id=OWNER_ID,
        session_path=tmp_path / "telegram.session",
        db_path=tmp_path / "webhook_style.db",
        mcp_secret=MCP_SECRET,
        webhook_url=WEBHOOK_URL,
        webhook_secret=WEBHOOK_SECRET,
        style_lookback_days=30,
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(CHAT_ID, display_name="Alice")
        await store.upsert_contact(OTHER_CHAT_ID, display_name="Bob")

        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=False, origin="peer", text="q1", ts=now_wall - 600),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="a1", ts=now_wall - 590),
                _msg(CHAT_ID, 3, is_outgoing=False, origin="peer", text="q2", ts=now_wall - 400),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="a2", ts=now_wall - 390),
                _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text="q3", ts=now_wall - 200),
                _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="a3", ts=now_wall - 190),
                _msg(OTHER_CHAT_ID, 1, is_outgoing=True, origin="human", text="only one recent", ts=now_wall - 100),
            ]
        )

        async def _forbid_get_style_profile(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("WebhookDispatcher must not call store.get_style_profile (ADR 0005 §1)")

        monkeypatch.setattr(store, "get_style_profile", _forbid_get_style_profile)

        adapter = TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        )
        await adapter.connect()
        try:
            async with WebhookDispatcher(
                settings,
                store,
                adapter,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as dispatcher:
                await dispatcher.on_peer_message(
                    CHAT_ID,
                    _msg(CHAT_ID, 10, is_outgoing=False, origin="peer", text="new msg", ts=now_wall),
                )
                await dispatcher.on_peer_message(
                    OTHER_CHAT_ID,
                    _msg(OTHER_CHAT_ID, 10, is_outgoing=False, origin="peer", text="cold msg", ts=now_wall),
                )
                await dispatcher.wait_for_idle()

                by_chat = {body["chat_id"]: body for _, _, body in captured}
                assert set(by_chat) == {CHAT_ID, OTHER_CHAT_ID}
                assert by_chat[CHAT_ID]["event"] == "peer_message"
                assert "style_profile" not in by_chat[CHAT_ID]
                assert by_chat[OTHER_CHAT_ID]["event"] == "peer_message"
                assert "style_profile" not in by_chat[OTHER_CHAT_ID]
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_style_profile_quote_reply_resolves_consumed_and_older_peer_targets(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "quote_reply_resolve.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_500",
                document_id=500,
                access_hash=12345,
                file_reference=b"\x01\x02",
                sticker_set_id=77,
                sticker_set_name="CatsPack",
                sticker_emoji="😸",
                mime_type="application/x-tgsticker",
                animated=True,
                source_chat_id=CHAT_ID,
                source_msg_id=1,
                updated_at=NOW - 200 * DAY,
            )
        )
        # Peer sticker predates the 180d lookback window and leading_rows_desc cap;
        # its sticker_set_name/animated metadata must still resolve via _load_sticker_meta_map.
        await store.upsert_messages(
            [
                _msg(
                    CHAT_ID,
                    1,
                    is_outgoing=False,
                    origin="peer",
                    text=None,
                    media_type="sticker",
                    media_meta=MediaMetadata(sticker_id="tg_doc_500"),
                    ts=NOW - 200 * DAY,
                ),
                # Turn 1 consumes peer msg 2.
                _msg(CHAT_ID, 2, is_outgoing=False, origin="peer", text="first question?", ts=NOW - 3_000),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="short answer", ts=NOW - 2_990),
                # Turn 2 has zero pending peer burst (consumed by Turn 1), but quote-replies to msg 2.
                _msg(
                    CHAT_ID,
                    4,
                    is_outgoing=True,
                    origin="human",
                    text="actually adding one more detail",
                    reply_to_msg_id=2,
                    ts=NOW - 2_800,
                ),
                # Turn 3 has a new peer burst (msg 5) and owner quote-replies to msg 2 (consumed earlier)
                # and to msg 1 (older sticker outside the 180d lookback window).
                _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text="got it, thanks!", ts=NOW - 2_700),
                _msg(
                    CHAT_ID,
                    6,
                    is_outgoing=True,
                    origin="human",
                    text="re: first question again",
                    reply_to_msg_id=2,
                    ts=NOW - 2_690,
                ),
                _msg(
                    CHAT_ID,
                    7,
                    is_outgoing=True,
                    origin="human",
                    text="haha that sticker",
                    reply_to_msg_id=1,
                    ts=NOW - 2_680,
                ),
            ]
        )

        # Single-turn mode: each turn resolves missing peer reply targets in chronological order.
        single = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW, max_exchange_turns=1)
        assert single is not None
        assert single.sample_size_turns == 3
        s1, s2, s3 = single.candidates

        assert s1.kind == "reaction_or_short"
        assert [m.msg_id for m in s1.messages] == [2, 3]

        assert s2.kind == "quote_reply"
        assert [(m.msg_id, m.role, m.text) for m in s2.messages] == [
            (2, "peer", "first question?"),
            (4, "owner", "actually adding one more detail"),
        ]

        assert s3.kind == "quote_reply"
        assert [m.msg_id for m in s3.messages] == [1, 2, 5, 6, 7]
        assert s3.messages[0].role == "peer"
        assert s3.messages[0].media_type == "sticker"
        assert s3.messages[0].sticker_id == "tg_doc_500"
        assert s3.messages[0].sticker_set_name == "CatsPack"
        assert s3.messages[0].sticker_emoji == "😸"
        assert s3.messages[0].sticker_animated is True

        # Widened mode: Turn 2 and Turn 3 widen into one candidate; msg 2 is NOT duplicated.
        widened = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW, max_exchange_turns=6)
        assert widened is not None
        assert len(widened.candidates) == 2
        w1, w2 = widened.candidates
        assert [m.msg_id for m in w1.messages] == [2, 3]
        assert w2.kind == "quote_reply"
        assert [m.msg_id for m in w2.messages] == [1, 2, 4, 5, 6, 7]

        # Enforce 30-message per-candidate cap when resolving an older peer target on a full turn.
        db_cap = tmp_path / "quote_reply_cap.db"
        async with SqliteStore(db_cap, owner_user_id=OWNER_ID) as cap_store:
            batch: list[MessageRecord] = [
                _msg(CHAT_ID, 1, is_outgoing=False, origin="peer", text="ancient peer target", ts=NOW - 50_000),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="turn 1", ts=NOW - 49_990),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="turn 2", ts=NOW - 40_000),
            ]
            # Turn 3 has 25 peer messages + 6 owner messages (31 > 30) and quote-replies to msg 1.
            for idx in range(25):
                batch.append(
                    _msg(CHAT_ID, 10 + idx, is_outgoing=False, origin="peer", text=f"p{idx}", ts=NOW - 1000 + idx)
                )
            for idx in range(6):
                batch.append(
                    _msg(
                        CHAT_ID,
                        50 + idx,
                        is_outgoing=True,
                        origin="human",
                        text=f"o{idx}",
                        reply_to_msg_id=1 if idx == 0 else None,
                        ts=NOW - 500 + idx * 5,
                    )
                )
            await cap_store.upsert_messages(batch)
            capped = await cap_store.get_style_profile(CHAT_ID, now=NOW, max_exchange_turns=1)
            assert capped is not None
            last_cand = capped.candidates[-1]
            assert last_cand.kind == "quote_reply"
            assert len(last_cand.messages) == 30
            assert len({m.msg_id for m in last_cand.messages}) == 30
            assert last_cand.messages[0].msg_id == 1
            assert [m.msg_id for m in last_cand.messages if m.role == "owner"] == [50, 51, 52, 53, 54, 55]


async def test_style_profile_dangling_peerless_reply_not_classified_as_quote_reply(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "dangling_quote.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                # Same msg_id=999 exists in OTHER_CHAT_ID (must never leak across chats).
                _msg(OTHER_CHAT_ID, 999, is_outgoing=False, origin="peer", text="wrong chat peer", ts=NOW - 6_000),
                # Soft-deleted peer msg_id=10 in CHAT_ID (must not resolve).
                _msg(CHAT_ID, 10, is_outgoing=False, origin="peer", text="deleted peer", ts=NOW - 5_500),
                # Peerless owner reply to deleted msg 10 -> must fall back to owner_initiated.
                _msg(
                    CHAT_ID,
                    11,
                    is_outgoing=True,
                    origin="human",
                    text="replying to deleted msg",
                    reply_to_msg_id=10,
                    ts=NOW - 5_000,
                ),
                # Peerless owner reply to unmirrored / cross-chat msg 999 -> must fall back to owner_initiated.
                _msg(
                    CHAT_ID,
                    12,
                    is_outgoing=True,
                    origin="human",
                    text="replying to unmirrored msg",
                    reply_to_msg_id=999,
                    ts=NOW - 4_000,
                ),
                # Valid reply turn to satisfy min turns and add regular turns so max_candidates=3 tests stratification.
                _msg(CHAT_ID, 13, is_outgoing=False, origin="peer", text="ping one", ts=NOW - 3_010),
                _msg(CHAT_ID, 14, is_outgoing=True, origin="human", text="pong one with details", ts=NOW - 3_000),
                _msg(CHAT_ID, 15, is_outgoing=False, origin="peer", text="ping two", ts=NOW - 2_010),
                _msg(CHAT_ID, 16, is_outgoing=True, origin="human", text="pong two with details", ts=NOW - 2_000),
                _msg(CHAT_ID, 17, is_outgoing=False, origin="peer", text="ping three", ts=NOW - 1_010),
                _msg(CHAT_ID, 18, is_outgoing=True, origin="human", text="pong three with details", ts=NOW - 1_000),
            ]
        )
        await store.connection.execute(
            "UPDATE messages SET deleted_at = ? WHERE chat_id = ? AND msg_id = 10",
            (NOW - 5_400, CHAT_ID),
        )
        await store.connection.commit()

        profile = await store.get_style_profile(CHAT_ID, now=NOW, max_exchange_turns=1)
        assert profile is not None
        assert profile.sample_size_turns == 5
        assert all(c.kind != "quote_reply" for c in profile.candidates)

        by_owner_id = {m.msg_id: c for c in profile.candidates for m in c.messages if m.role == "owner"}
        assert by_owner_id[11].kind == "owner_initiated"
        assert [m.msg_id for m in by_owner_id[11].messages] == [11]
        assert by_owner_id[12].kind == "owner_initiated"
        assert [m.msg_id for m in by_owner_id[12].messages] == [12]

        # Even under tight max_candidates=2 stratification, neither dangling reply is promoted as quote_reply.
        stratified = await store.get_style_profile(
            CHAT_ID, now=NOW, max_candidates=2, max_exchange_turns=1
        )
        assert stratified is not None
        assert all(c.kind != "quote_reply" for c in stratified.candidates)


async def test_style_profile_owner_self_reply_does_not_duplicate_owner_msgs_or_emit_peerless_quote_reply(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "self_reply.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                # Turn 1: owner-initiated message msg 1.
                _msg(CHAT_ID, 1, is_outgoing=True, origin="human", text="initial thought", ts=NOW - 5_000),
                # Turn 2: cross-turn owner self-reply to msg 1 without any peer context.
                _msg(
                    CHAT_ID,
                    2,
                    is_outgoing=True,
                    origin="human",
                    text="following up on my thought",
                    reply_to_msg_id=1,
                    ts=NOW - 4_000,
                ),
                # Turn 3: intra-turn owner self-reply (msg 4 -> msg 3) without any peer context.
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="second idea", ts=NOW - 3_000),
                _msg(
                    CHAT_ID,
                    4,
                    is_outgoing=True,
                    origin="human",
                    text="clarifying second idea",
                    reply_to_msg_id=3,
                    ts=NOW - 2_980,
                ),
                # Turn 4: peer burst + owner reply that quote-replies to older owner msg 1.
                _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text="what did you mean?", ts=NOW - 1_010),
                _msg(
                    CHAT_ID,
                    6,
                    is_outgoing=True,
                    origin="human",
                    text="meant this part",
                    reply_to_msg_id=1,
                    ts=NOW - 1_000,
                ),
            ]
        )

        profile = await store.get_style_profile(CHAT_ID, now=NOW, max_exchange_turns=1)
        assert profile is not None
        assert profile.sample_size_turns == 4
        c1, c2, c3, c4 = profile.candidates

        assert c1.kind == "owner_initiated"
        assert [m.msg_id for m in c1.messages] == [1]

        # Cross-turn owner self-reply without peer context: NOT quote_reply, and msg 1 NOT duplicated.
        assert c2.kind == "owner_initiated"
        assert [m.msg_id for m in c2.messages] == [2]

        # Intra-turn owner self-reply without peer context: NOT quote_reply.
        assert c3.kind == "owner_initiated"
        assert [m.msg_id for m in c3.messages] == [3, 4]

        # Even when Turn 4 has peer context (msg 5), older owner msg 1 is NOT pulled into Turn 4.
        assert [m.msg_id for m in c4.messages] == [5, 6]

        # Global non-overlapping owner msg_id invariant across all candidates.
        all_owner_ids = [m.msg_id for c in profile.candidates for m in c.messages if m.role == "owner"]
        assert all_owner_ids == [1, 2, 3, 4, 6]
        assert len(all_owner_ids) == len(set(all_owner_ids))


async def test_style_profile_high_volume_multi_week_spreads_without_final_evening_domination(
    tmp_path: Path,
) -> None:
    """High-volume multi-week chats (>600 authentic owner messages + dense final evening) must retain older weeks and stay <=50% on final day."""
    db_path = tmp_path / "multiweek.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        msgs: list[MessageRecord] = []
        mid = 1

        # Older weeks: 12 active days spread across weeks 1..4 (days 27, 25, 23, 19, 17, 15, 12, 10, 8, 5, 3, 2 ago),
        # with 28 distinct authentic owner turns per day = 336 owner messages.
        older_days_ago = [27, 25, 23, 19, 17, 15, 12, 10, 8, 5, 3, 2]
        for day_idx, days_ago in enumerate(older_days_ago):
            day_base = NOW - days_ago * DAY - 3600
            for turn_i in range(28):
                ts = day_base + turn_i * 120
                peer_id = mid
                msgs.append(
                    _msg(
                        CHAT_ID,
                        peer_id,
                        is_outgoing=False,
                        origin="peer",
                        text=f"week prompt d{days_ago} t{turn_i}",
                        ts=ts - 15,
                    )
                )
                mid += 1
                reply_to = peer_id if turn_i % 9 == 0 else None
                msgs.append(
                    _msg(
                        CHAT_ID,
                        mid,
                        is_outgoing=True,
                        origin="human" if turn_i % 2 == 0 else "unknown",
                        text=f"older d{days_ago} reply {turn_i}",
                        reply_to_msg_id=reply_to,
                        ts=ts,
                    )
                )
                mid += 1

        # Dense final evening within the last 10 hours: 450 authentic owner messages split across
        # two evening bursts (plus a daemon message and a soft-deleted owner message to verify v1.8 hygiene).
        final_evening_start = NOW - 10 * 3600
        burst1_end = final_evening_start + 149 * 65
        for idx in range(450):
            if idx < 150:
                ts = final_evening_start + idx * 65
            else:
                ts = burst1_end + 3700 + (idx - 150) * 65
            msgs.append(
                _msg(
                    CHAT_ID,
                    mid,
                    is_outgoing=False,
                    origin="peer",
                    text=f"evening ping {idx}",
                    ts=ts - 10,
                )
            )
            mid += 1
            msgs.append(
                _msg(
                    CHAT_ID,
                    mid,
                    is_outgoing=True,
                    origin="human",
                    text=f"evening reply {idx}",
                    ts=ts,
                )
            )
            mid += 1

        daemon_msg_id = mid
        msgs.append(
            _msg(
                CHAT_ID,
                daemon_msg_id,
                is_outgoing=True,
                origin="daemon",
                text="daemon evening leak",
                ts=NOW - 30,
            )
        )
        mid += 1
        deleted_msg_id = mid
        msgs.append(
            _msg(
                CHAT_ID,
                deleted_msg_id,
                is_outgoing=True,
                origin="human",
                text="deleted evening leak",
                ts=NOW - 20,
            )
        )
        await store.upsert_messages(msgs)
        await store.connection.execute(
            "UPDATE messages SET deleted_at = ? WHERE chat_id = ? AND msg_id = ?",
            (NOW - 10, CHAT_ID, deleted_msg_id),
        )
        await store.connection.commit()

        for exchange_turns in (1, 6):
            profile = await store.get_style_profile(
                CHAT_ID,
                lookback_days=30,
                now=NOW,
                max_candidates=40,
                max_exchange_turns=exchange_turns,
            )
            assert profile is not None
            assert profile.sample_size_turns == 336 + 450
            assert len(profile.candidates) == 40
            assert all(len(c.messages) <= 30 for c in profile.candidates)

            owner_ids = [m.msg_id for c in profile.candidates for m in c.messages if m.role == "owner"]
            assert len(owner_ids) == len(set(owner_ids))
            sampled_texts = [t for c in profile.candidates for t in _owner_texts(c)]
            assert "daemon evening leak" not in sampled_texts
            assert "deleted evening leak" not in sampled_texts

            candidate_end_ts = [c.messages[-1].timestamp for c in profile.candidates]
            final_day_count = sum(1 for ts in candidate_end_ts if ts >= NOW - DAY)
            assert final_day_count <= 20, f"Final day dominated: {final_day_count}/40"

            # All 4 weeks must be represented across the sampled candidates.
            assert any(NOW - 28 * DAY <= ts < NOW - 21 * DAY for ts in candidate_end_ts)
            assert any(NOW - 21 * DAY <= ts < NOW - 14 * DAY for ts in candidate_end_ts)
            assert any(NOW - 14 * DAY <= ts < NOW - 7 * DAY for ts in candidate_end_ts)
            assert any(NOW - 7 * DAY <= ts < NOW - DAY for ts in candidate_end_ts)
            assert any(ts >= NOW - DAY for ts in candidate_end_ts)

    # Edge case: only 2 active days (1 older day 14d ago + 1 dense final day with 3 separate sessions).
    db_path2 = tmp_path / "two_days_skew.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        msgs2: list[MessageRecord] = []
        mid = 1
        for i in range(120):
            ts = NOW - 14 * DAY - 10_000 + i * 70
            msgs2.append(_msg(CHAT_ID, mid, is_outgoing=True, origin="human", text=f"older {i}", ts=ts))
            mid += 1
        final_start = NOW - 18 * 3600
        for sess in range(3):
            sess_base = final_start + sess * 6 * 3600
            for j in range(180):
                ts = sess_base + j * 65
                msgs2.append(
                    _msg(CHAT_ID, mid, is_outgoing=True, origin="human", text=f"final s{sess} t{j}", ts=ts)
                )
                mid += 1

        await store.upsert_messages(msgs2)
        skewed = await store.get_style_profile(CHAT_ID, lookback_days=30, now=NOW, max_candidates=40)
        assert skewed is not None
        assert skewed.sample_size_turns == 120 + 540
        assert len(skewed.candidates) == 40
        final_day_count = sum(1 for c in skewed.candidates if c.messages[-1].timestamp >= NOW - DAY)
        assert final_day_count <= 16
        assert 40 - final_day_count >= 24


async def test_style_profile_v19_reaction_candidates_hygiene_and_stratification(
    tmp_path: Path,
) -> None:
    """Verify v1.9 kind='reaction' extraction, daemon-reaction exclusion ('sent'+'completed'), non-overlap, cold-start, and stratification."""
    # 1. Cold-start preservation: < 3 authentic owner turns returns None even with many reaction-only turns
    db_cold = tmp_path / "cold_rxn.db"
    async with SqliteStore(db_cold, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=True, origin="human", text="turn 1", ts=NOW - 5000),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="turn 2", ts=NOW - 4000),
                *[
                    _msg(
                        CHAT_ID,
                        10 + i,
                        is_outgoing=False,
                        origin="peer",
                        text=f"peer rxn {i}",
                        ts=NOW - 3000 + i * 2000,
                        reactions=[MessageReaction(emoji="🔥", count=1, chosen=True)],
                    )
                    for i in range(6)
                ],
            ]
        )
        assert await store.get_style_profile(CHAT_ID, now=NOW) is None

    # 2. Extraction, context windowing, non-overlap, daemon exclusion, and 30-message cap
    db_path = tmp_path / "rxn_candidates.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        msgs: list[MessageRecord] = [
            # Base 3 authentic text turns (so profile activates)
            _msg(CHAT_ID, 1, is_outgoing=False, origin="peer", text="q1", ts=NOW - 50_000),
            _msg(
                CHAT_ID,
                2,
                is_outgoing=True,
                origin="human",
                text="reply 1",
                ts=NOW - 49_990,
            ),
            # msg 3 has authentic reaction 👍 AND an owner reply 20s later -> must NOT emit kind='reaction'
            _msg(
                CHAT_ID,
                3,
                is_outgoing=False,
                origin="peer",
                text="q2 reacted+replied",
                ts=NOW - 40_000,
                reactions=[MessageReaction(emoji="👍", count=1, chosen=True)],
            ),
            _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="reply 2", ts=NOW - 39_980),
            _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text="q3", ts=NOW - 30_000),
            _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="reply 3", ts=NOW - 29_990),
            # Reaction-only burst A: gap > 1800s from msg 6, preceded by old stale msg (gap > 1800s) + fresh context msg
            _msg(CHAT_ID, 10, is_outgoing=False, origin="peer", text="stale peer msg", ts=NOW - 20_000),
            _msg(CHAT_ID, 11, is_outgoing=False, origin="peer", text="guess what", ts=NOW - 15_000),
            _msg(
                CHAT_ID,
                12,
                is_outgoing=False,
                origin="peer",
                text="got the tickets!",
                ts=NOW - 14_990,
                reactions=[MessageReaction(emoji="🔥", count=1, chosen=True)],
            ),
            # Daemon reply after msg 12 does NOT suppress kind='reaction' and must NOT appear in context
            _msg(CHAT_ID, 13, is_outgoing=True, origin="daemon", text="daemon msg", ts=NOW - 14_950),
            # Consecutive reacted peer messages in same burst (msg 14 & 15) -> non-overlapping targets!
            _msg(
                CHAT_ID,
                14,
                is_outgoing=False,
                origin="peer",
                text="first news",
                ts=NOW - 10_000,
                reactions=[MessageReaction(emoji="❤️", count=1, chosen=True)],
            ),
            _msg(
                CHAT_ID,
                15,
                is_outgoing=False,
                origin="peer",
                text="second news",
                ts=NOW - 9_990,
                reactions=[MessageReaction(emoji="👍", count=1, chosen=True)],
            ),
            # Peer msg 16 has daemon-sent ('sent') 🚀 AND authentic 😂, followed by no owner message
            _msg(
                CHAT_ID,
                16,
                is_outgoing=False,
                origin="peer",
                text="funny launch",
                ts=NOW - 6_000,
                reactions=[
                    MessageReaction(emoji="🚀", count=2, chosen=True),
                    MessageReaction(emoji="😂", count=1, chosen=True),
                ],
            ),
            # Peer msg 17 has ONLY daemon-completed ('completed') 🚀 -> must NOT emit kind='reaction'
            _msg(
                CHAT_ID,
                17,
                is_outgoing=False,
                origin="peer",
                text="daemon only rxn",
                ts=NOW - 3_000,
                reactions=[MessageReaction(emoji="🚀", count=1, chosen=True)],
            ),
            # Peer msg 18 has authentic ❤️ with aborted_human_takeover job -> MUST remain authentic!
            _msg(
                CHAT_ID,
                18,
                is_outgoing=False,
                origin="peer",
                text="aborted rxn job",
                ts=NOW - 1_000,
                reactions=[MessageReaction(emoji="❤️", count=1, chosen=True)],
            ),
            # Soft-deleted reacted peer msg 19 -> excluded!
            MessageRecord(
                chat_id=CHAT_ID,
                msg_id=19,
                sender_id=CHAT_ID,
                is_outgoing=False,
                origin="peer",
                text="deleted reacted",
                timestamp=NOW - 500,
                deleted_at=NOW - 400,
                reactions=[MessageReaction(emoji="🔥", count=1, chosen=True)],
                ingested_at=NOW - 500,
            ),
        ]
        await store.upsert_messages(msgs)

        await store.connection.executemany(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, payload_json, status, sent_msg_ids_json, created_at, updated_at
            ) VALUES (?, ?, 'send_reaction', ?, ?, '[]', ?, ?)
            """,
            [
                ("j-sent", CHAT_ID, json.dumps({"msg_id": 16, "emoji": "🚀"}), "sent", NOW - 6000, NOW - 6000),
                ("j-comp", CHAT_ID, json.dumps({"msg_id": 17, "emoji": "🚀"}), "completed", NOW - 3000, NOW - 3000),
                ("j-abort", CHAT_ID, json.dumps({"msg_id": 18, "emoji": "❤️"}), "aborted_human_takeover", NOW - 1000, NOW - 1000),
                ("j-null", CHAT_ID, json.dumps({"msg_id": 18, "emoji": None}), "completed", NOW - 999, NOW - 999),
            ],
        )
        await store.connection.commit()

        profile = await store.get_style_profile(CHAT_ID, now=NOW, max_exchange_turns=1)
        assert profile is not None
        # sample_size_turns remains 3 authentic owner turns
        assert profile.sample_size_turns == 3

        # top_reactions & reaction_rate exclude daemon-sent/completed 🚀 on msg 16 & 17:
        # authentic reacted peer msgs: 3 (👍), 12 (🔥), 14 (❤️), 15 (👍), 16 (😂), 18 (❤️) -> 6 / 11
        assert profile.metrics.reaction_rate == pytest.approx(6 / 11, abs=1e-4)
        assert "🚀" not in profile.top_reactions
        assert set(profile.top_reactions) == {"👍", "❤️"}

        rxn_cands = [c for c in profile.candidates if c.kind == "reaction"]
        rxn_msg_id_lists = [[m.msg_id for m in c.messages] for c in rxn_cands]
        assert rxn_msg_id_lists == [
            [11, 12],
            [14],
            [15],
            [16],
            [18],
        ]
        # msg 3 (already replied to) and msg 17 (daemon-only reaction) must not appear in kind='reaction'
        assert all(3 not in ids and 17 not in ids and 13 not in ids and 19 not in ids for ids in rxn_msg_id_lists)

        # msg 16 preserves authentic 😂 and strips daemon 'sent' 🚀 (leaving count=1, chosen=False)
        cand_16 = next(c for c in rxn_cands if c.messages[-1].msg_id == 16)
        assert cand_16.messages[-1].reactions == [
            MessageReaction(emoji="🚀", count=1, chosen=False),
            MessageReaction(emoji="😂", count=1, chosen=True),
        ]

        # Global non-overlapping messages across ALL candidates (both owner and reaction target msgs)
        all_cand_msg_ids = [m.msg_id for c in profile.candidates for m in c.messages]
        assert len(all_cand_msg_ids) == len(set(all_cand_msg_ids))

    # 3. 30-message ceiling on reaction-only burst & stratified share reservation under tight max_candidates
    db_strat = tmp_path / "rxn_strat.db"
    async with SqliteStore(db_strat, owner_user_id=OWNER_ID) as store:
        batch: list[MessageRecord] = []
        mid = 1
        # 25 text turns spread across 5 days
        for i in range(25):
            ts = NOW - (5 - i // 5) * DAY + (i % 5) * 3600
            batch.append(_msg(CHAT_ID, mid, is_outgoing=False, origin="peer", text=f"ping {i}", ts=ts - 15))
            mid += 1
            batch.append(_msg(CHAT_ID, mid, is_outgoing=True, origin="human", text=f"text reply {i}", ts=ts))
            mid += 1
        # 1 long 35-message peer burst ending in a reaction (tests 30-message ceiling)
        burst_base = NOW - 2 * DAY + 25_000
        for b in range(35):
            rxns = [MessageReaction(emoji="🔥", count=1, chosen=True)] if b == 34 else None
            batch.append(
                _msg(CHAT_ID, mid, is_outgoing=False, origin="peer", text=f"burst {b}", ts=burst_base + b * 5, reactions=rxns)
            )
            mid += 1
        # 5 more standalone reaction-only turns
        for r in range(5):
            ts = NOW - (5 - r) * DAY + 20_000
            batch.append(
                _msg(
                    CHAT_ID,
                    mid,
                    is_outgoing=False,
                    origin="peer",
                    text=f"solo rxn {r}",
                    ts=ts,
                    reactions=[MessageReaction(emoji="👍", count=1, chosen=True)],
                )
            )
            mid += 1
        await store.upsert_messages(batch)

        strat_prof = await store.get_style_profile(
            CHAT_ID, now=NOW, max_candidates=10, max_exchange_turns=1
        )
        assert strat_prof is not None
        assert len(strat_prof.candidates) == 10
        assert all(len(c.messages) <= 30 for c in strat_prof.candidates)
        rxn_count = sum(1 for c in strat_prof.candidates if c.kind == "reaction")
        assert rxn_count >= 2
        assert rxn_count < 10
        # Verify 30-message cap on the long burst if selected (or check uncapped max_candidates=40)
        full_prof = await store.get_style_profile(
            CHAT_ID, now=NOW, max_candidates=40, max_exchange_turns=1
        )
        assert full_prof is not None
        burst_cand = next(c for c in full_prof.candidates if c.messages[-1].text == "burst 34")
        assert burst_cand.kind == "reaction"
        assert len(burst_cand.messages) == 30
        assert burst_cand.messages[0].text == "burst 5"
        assert burst_cand.messages[-1].text == "burst 34"
