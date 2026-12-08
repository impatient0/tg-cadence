"""Comprehensive tests for M4.1 per-dialog authentic style grounding (StyleProfile)."""

from __future__ import annotations

import asyncio
import contextlib
import heapq
import json
import re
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
from tg_cadence.db import DenylistedChatError, SqliteStore
from tg_cadence.mcp_server import create_asgi_app
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    MediaMetadata,
    MessageOrigin,
    MessageRecord,
    OutboundBubble,
    OutboundJobRecord,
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
        timestamp=ts,
        ingested_at=ts,
    )


def _assert_no_raw_decimals(descriptors: list[str]) -> None:
    for desc in descriptors:
        assert not re.search(r"\d+\.\d+", desc), f"Unexpected raw decimal in descriptor: {desc!r}"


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
        sampled_texts = [b for t in profile.sample_turns for b in t.owner_bubbles]
        assert sampled_texts == ["authentic one", "authentic two", "authentic three"]
        assert profile.top_emojis == []


async def test_style_profile_excludes_soft_deleted_messages_when_column_exists(tmp_path: Path) -> None:
    db_path = tmp_path / "deleted.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                _msg(CHAT_ID, 1, is_outgoing=True, origin="human", text="kept one", ts=NOW - 400),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="deleted two", ts=NOW - 300),
                _msg(CHAT_ID, 3, is_outgoing=True, origin="human", text="kept three", ts=NOW - 200),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="kept four", ts=NOW - 100),
            ]
        )
        await store.connection.execute(
            "UPDATE messages SET deleted_at = ? WHERE chat_id = ? AND msg_id = 2",
            (NOW - 50, CHAT_ID),
        )
        await store.connection.commit()

        profile = await store.get_style_profile(CHAT_ID, now=NOW)
        assert profile is not None
        assert profile.sample_size_turns == 3
        sampled_texts = [b for t in profile.sample_turns for b in t.owner_bubbles]
        assert "deleted two" not in sampled_texts
        assert sampled_texts == ["kept one", "kept three", "kept four"]


async def test_style_profile_lookback_dormant_fallback_365_ceiling_and_300_cap(tmp_path: Path) -> None:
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
        dormant_texts = [b for t in dormant_profile.sample_turns for b in t.owner_bubbles]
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
        primary_texts = [b for t in primary_profile.sample_turns for b in t.owner_bubbles]
        assert primary_texts == ["recent 1", "recent 2", "recent 3"]

    # Verify 300-message scan cap in a fresh chat.
    db_path2 = tmp_path / "cap300.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        msgs = [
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
        await store.upsert_messages(msgs)
        capped = await store.get_style_profile(CHAT_ID, lookback_days=180, now=NOW)
        assert capped is not None
        assert capped.sample_size_turns == 300
        sampled_texts = [b for t in capped.sample_turns for b in t.owner_bubbles]
        assert all(int(text.split()[1]) >= 51 for text in sampled_texts)


async def test_style_profile_turn_segmentation_peer_prompts_and_stratified_dedup(tmp_path: Path) -> None:
    db_path = tmp_path / "turns.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        long_prompt = (
            "Hey, I wanted to double check whether Thursday afternoon works for our design review session"
        )
        assert len(long_prompt) > 80

        await store.upsert_messages(
            [
                # Turn 1: standalone owner opener (first message in dialog) with 2 bubbles (<60s apart)
                _msg(CHAT_ID, 1, is_outgoing=True, origin="human", text="yo", ts=NOW - 5000),
                _msg(CHAT_ID, 2, is_outgoing=True, origin="human", text="quick question", ts=NOW - 4960),
                # Non-text peer photo followed by Turn 2 -> peer_prompt must be None
                _msg(CHAT_ID, 3, is_outgoing=False, origin="peer", text=None, media_type="photo", ts=NOW - 4500),
                _msg(CHAT_ID, 4, is_outgoing=True, origin="human", text="looks clean", ts=NOW - 4450),
                # Intervening peer text splits Turn 3 even within 60s, and truncates long_prompt <= 80 chars
                _msg(CHAT_ID, 5, is_outgoing=False, origin="peer", text=long_prompt, ts=NOW - 4420),
                _msg(CHAT_ID, 6, is_outgoing=True, origin="human", text="yep works for me", ts=NOW - 4400),
                # >=60s gap starts Turn 4 as standalone owner opener -> peer_prompt must be None
                _msg(CHAT_ID, 7, is_outgoing=True, origin="human", text="also check email", ts=NOW - 4340),
            ]
        )
        profile = await store.get_style_profile(CHAT_ID, now=NOW)
        assert profile is not None
        assert profile.sample_size_turns == 4
        assert len(profile.sample_turns) == 4
        assert profile.sample_turns[0].peer_prompt is None
        assert profile.sample_turns[0].owner_bubbles == ["yo", "quick question"]
        assert profile.sample_turns[1].peer_prompt is None
        assert profile.sample_turns[1].owner_bubbles == ["looks clean"]
        assert profile.sample_turns[2].peer_prompt is not None
        assert len(profile.sample_turns[2].peer_prompt) <= 80
        assert profile.sample_turns[2].peer_prompt.endswith("...")
        assert profile.sample_turns[2].owner_bubbles == ["yep works for me"]
        assert profile.sample_turns[3].peer_prompt is None
        assert profile.sample_turns[3].owner_bubbles == ["also check email"]

    # Recency-weighted stratified sampling (5-8 turns) + trivial single-bubble deduplication
    db_path2 = tmp_path / "stratified.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        # 18 turns: many repeated "ок" mixed with varied phrases across older + recent thirds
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

        profile = await store.get_style_profile(CHAT_ID, now=NOW)
        assert profile is not None
        assert profile.sample_size_turns == 18
        assert 5 <= len(profile.sample_turns) <= 8
        assert len(profile.sample_turns) == 8
        sampled_bubbles = [t.owner_bubbles[0] for t in profile.sample_turns]
        # Duplicate trivial "ок" should appear at most once because enough unique turns exist
        assert sampled_bubbles.count("ок") <= 1
        # Most recent turn is in the recent third (~60% drawn from last 6 turns)
        recent_texts = set(turns_data[-6:])
        recent_sampled_count = sum(1 for text in sampled_bubbles if text in recent_texts)
        assert recent_sampled_count >= 4


async def test_style_profile_descriptors_emojis_stickers_and_schema_resilient_reactions(
    tmp_path: Path,
) -> None:
    # Profile A: bursty, very brief, lowercase, rarely periods, frequent emojis + stickers, NO reactions_json column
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
        # Add 5 owner stickers out of 23 authentic owner messages (>15%) with sticker_emoji that must be ignored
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
        _assert_no_raw_decimals(prof_a.descriptors)
        joined_a = " | ".join(prof_a.descriptors).lower()
        assert "multi-bubble bursts" in joined_a
        assert "very brief" in joined_a
        assert "lowercase" in joined_a
        assert "rarely uses trailing periods" in joined_a
        assert "frequently uses emojis" in joined_a
        assert "frequently sends stickers" in joined_a
        assert "reacts to peer messages" not in joined_a
        assert "🐸" not in prof_a.top_emojis
        assert set(prof_a.top_emojis) == {"😂", "🔥", "❤️"}
        assert prof_a.top_reactions == []

    # Profile B: single-message, detailed (>90 chars), standard capitalization, periods, rare emojis,
    # no stickers, WITH reactions_json column + completed daemon send_reaction exclusion.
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

        # Populate reactions_json on the 6 peer messages:
        # msg 1, 3, 5 have chosen=true authentic 👍 (3/6 = 50% -> frequently, count=3 >= 2)
        # msg 7 has chosen=true 🔥 from completed daemon send_reaction job (must be excluded!)
        # msg 9 has chosen=true 🔥 from cancelled daemon job (NOT completed -> counts as authentic, count=1 < 2)
        # msg 11 has chosen=false 🎉 (peer reaction, NOT owner -> ignored)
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
        _assert_no_raw_decimals(prof_b.descriptors)
        joined_b = " | ".join(prof_b.descriptors).lower()
        assert "single-message replies" in joined_b
        assert "detailed and paragraph-style" in joined_b
        assert "standard sentence capitalization" in joined_b
        assert "usually ends messages with periods" in joined_b
        assert "rarely or never uses emojis" in joined_b
        assert "rarely or never sends stickers" in joined_b
        assert "frequently reacts to peer messages" in joined_b
        assert prof_b.top_reactions == ["👍"]
        assert "👍" in joined_b
        assert "🔥" not in prof_b.top_reactions
        assert "🎉" not in prof_b.top_reactions


async def test_style_profile_intermediate_descriptor_bands_and_edge_cases(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "mid_bands.db"
    async with SqliteStore(db_path, owner_user_id=OWNER_ID) as store:
        # 6 turns, 9 bubbles -> mean bubbles/turn = 1.5 (1.25..1.9)
        # Bubble lengths around ~40-50 chars -> median in 30..90
        # 3 lowercase + 3 uppercase alphabetic starts -> mixed capitalization (0.5)
        # 2 trailing periods, 2 ellipses (...), 5 plain -> period_frac = 2/9 = 0.222 (0.15..0.6)
        # 2 bubbles with multi-codepoint emojis -> emoji_rate = 2/9 = 0.222 (0.05..0.35), © 2026 ignored
        # 1 sticker out of 10 owner msgs -> sticker_share = 0.10 (0.03..0.15)
        # 10 peer msgs, 1 chosen reaction -> reaction_rate = 0.10 (0.05..0.25)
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
        # Add 4 more peer msgs (total 10 peer msgs) and 1 owner sticker (total 10 owner msgs)
        for extra in range(4):
            msgs.append(
                _msg(CHAT_ID, mid, is_outgoing=False, origin="peer", text=f"extra {extra}", ts=NOW - 1000 + extra * 10)
            )
            mid += 1
        msgs.append(
            _msg(CHAT_ID, mid, is_outgoing=True, origin="human", text=None, media_type="sticker", ts=NOW - 500)
        )
        await store.upsert_messages(msgs)

        # Before setting any reactions_json (all NULL): reaction descriptor must be omitted
        prof_null_rxn = await store.get_style_profile(CHAT_ID, now=NOW)
        assert prof_null_rxn is not None
        assert all("reacts" not in d.lower() for d in prof_null_rxn.descriptors)

        # Mark 1 of 10 peer msgs with chosen=True and 1 with [] so reaction data exists (rate=0.10)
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
        _assert_no_raw_decimals(prof_mid.descriptors)
        joined = " | ".join(prof_mid.descriptors).lower()
        assert "two sequential bubbles" in joined
        assert "concise and conversational" in joined
        assert "mixed capitalization" in joined
        assert "occasionally uses trailing periods" in joined
        assert "occasionally uses emojis" in joined
        assert "occasionally sends stickers" in joined
        assert "occasionally reacts to peer messages" in joined
        assert set(prof_mid.top_emojis) == {"👍🏽", "👨‍💻"}
        assert prof_mid.top_reactions == []

    # Non-alphabetic bubbles + identical single-bubble turns fallback to target count 8
    db_path2 = tmp_path / "non_alpha.db"
    async with SqliteStore(db_path2, owner_user_id=OWNER_ID) as store:
        await store.upsert_messages(
            [
                _msg(CHAT_ID, i, is_outgoing=True, origin="human", text="12345", ts=NOW - 2000 + i * 120)
                for i in range(1, 11)
            ]
        )
        prof_num = await store.get_style_profile(CHAT_ID, now=NOW)
        assert prof_num is not None
        assert prof_num.sample_size_turns == 10
        assert len(prof_num.sample_turns) == 8
        assert all("capitalization" not in d.lower() and "lowercase" not in d.lower() for d in prof_num.descriptors)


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
                    assert len(result["sample_turns"]) == 3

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
