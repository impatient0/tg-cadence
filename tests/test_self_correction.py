"""Comprehensive M4.3 tests for guarded self-correction (edit_message, delete_message, MessageDeleted)."""

from __future__ import annotations

import asyncio
import contextlib
import heapq
import random
import sqlite3
from collections.abc import AsyncIterator, Callable
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from telethon import errors, events
from telethon.tl import types
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.messages import SetTypingRequest

from tg_cadence.auth import mint_dialog_token, mint_token
from tg_cadence.config import Settings
from tg_cadence.db import DenylistedChatError, SqliteStore
from tg_cadence.humanizer import (
    DELETE_PAUSE_MAX_SEC,
    DELETE_PAUSE_MIN_SEC,
    EDIT_PAUSE_MAX_SEC,
    EDIT_PAUSE_MIN_SEC,
    OFFLINE_TEARDOWN_MAX_SEC,
    REACTIVE_READ_ACK_MAX_SEC,
    REACTIVE_READ_ACK_MIN_SEC,
    Humanizer,
    WritePolicyError,
)
from tg_cadence.mcp_server import create_asgi_app
from tg_cadence.models import IMMUTABLE_DENYLIST_CHAT_IDS, MessageOrigin, MessageRecord
from tg_cadence.tg_client import TelegramAdapter

OWNER_ID = 999_000
PEER_ID = 101_001
PEER_ID_2 = 202_002
MCP_SECRET = "s" * 32


class VirtualClock:
    """Deterministic virtual clock and asyncio sleeper for zero-wall-time M4.3 tests."""

    def __init__(self, start_mono: float = 1000.0, start_wall: float = 1_700_000_000.0) -> None:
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

    async def flush(self, *, settle_sec: float = 0.015) -> None:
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
        target = self.now_mono + delta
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
        max_time: float = 60.0,
    ) -> None:
        deadline = self.now_mono + max_time
        await self.flush()
        while not predicate():
            next_wake = self._peek_next_wake()
            if next_wake is None:
                for _ in range(25):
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
            await self.advance(max(0.0, next_wake - self.now_mono))


class MidpointRandom(random.Random):
    """Deterministic RNG returning interval midpoints."""

    def __init__(self, *, random_value: float = 0.0) -> None:
        super().__init__(0)
        self._random_value = random_value

    def random(self) -> float:
        return self._random_value

    def uniform(self, a: float, b: float) -> float:
        return (a + b) / 2.0

    def gauss(self, mu: float = 0.0, sigma: float = 1.0) -> float:
        del sigma
        return mu


@dataclass
class FakeTelethonClient:
    """In-memory Telethon stub recording edit/delete/typing/read/status calls."""

    clock: VirtualClock
    owner_id: int = OWNER_ID
    next_msg_id: int = 500
    entities: dict[int, Any] = field(default_factory=dict)
    handlers: list[tuple[Callable[..., Any], Any]] = field(default_factory=list)
    status_calls: list[tuple[bool, float]] = field(default_factory=list)
    read_acks: list[tuple[int, int, float]] = field(default_factory=list)
    typing_events: list[tuple[str, int, float]] = field(default_factory=list)
    sent_messages: list[dict[str, Any]] = field(default_factory=list)
    edited_messages: list[dict[str, Any]] = field(default_factory=list)
    deleted_messages: list[dict[str, Any]] = field(default_factory=list)
    edit_errors: list[Exception] = field(default_factory=list)
    delete_errors: list[Exception] = field(default_factory=list)

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def is_user_authorized(self) -> bool:
        return True

    async def get_me(self) -> Any:
        return SimpleNamespace(
            id=self.owner_id,
            first_name="Owner",
            last_name="User",
            username="owner",
            status=types.UserStatusOffline(
                was_online=datetime.fromtimestamp(self.clock.wall_time() - 600, tz=timezone.utc)
            ),
        )

    async def get_entity(self, target: Any) -> Any:
        if target in self.entities:
            return self.entities[target]
        if isinstance(target, int) and target > 0:
            return types.User(id=target, first_name=f"User{target}")
        raise ValueError(f"Unknown entity {target}")

    async def get_messages(self, entity: Any, **kwargs: Any) -> list[Any]:
        del entity, kwargs
        return []

    async def add_event_handler(self, callback: Callable[..., Any], builder: Any) -> None:
        self.handlers.append((callback, builder))

    async def remove_event_handler(self, callback: Callable[..., Any], builder: Any) -> None:
        self.handlers = [(cb, b) for cb, b in self.handlers if cb is not callback]

    async def emit_update(self, update: Any) -> None:
        for cb, builder in list(self.handlers):
            built = type(builder).build(update, self_id=self.owner_id)
            if built is not None:
                await cb(built)

    async def __call__(self, request: Any) -> Any:
        if isinstance(request, UpdateStatusRequest):
            self.status_calls.append((bool(request.offline), self.clock.now_mono))
            return True
        if isinstance(request, SetTypingRequest):
            kind = "typing" if isinstance(request.action, types.SendMessageTypingAction) else "cancel"
            self.typing_events.append((kind, int(request.peer), self.clock.now_mono))
            return True
        raise AssertionError(f"Unexpected TL request: {request!r}")

    async def send_read_acknowledge(self, chat_id: int, max_id: int = 0) -> bool:
        self.read_acks.append((chat_id, max_id, self.clock.now_mono))
        return True

    async def send_message(self, chat_id: int, text: str, *, reply_to: int | None = None) -> Any:
        msg_id = self.next_msg_id
        self.next_msg_id += 1
        self.sent_messages.append(
            {"chat_id": chat_id, "msg_id": msg_id, "text": text, "reply_to": reply_to, "mono": self.clock.now_mono}
        )
        return SimpleNamespace(
            id=msg_id,
            sender_id=self.owner_id,
            date=datetime.fromtimestamp(self.clock.wall_time(), tz=timezone.utc),
        )

    async def edit_message(self, chat_id: int, msg_id: int, text: str) -> Any:
        if self.edit_errors:
            raise self.edit_errors.pop(0)
        self.edited_messages.append(
            {"chat_id": chat_id, "msg_id": msg_id, "text": text, "mono": self.clock.now_mono}
        )
        return SimpleNamespace(
            id=msg_id,
            text=text,
            edit_date=datetime.fromtimestamp(self.clock.wall_time(), tz=timezone.utc),
        )

    async def delete_messages(
        self, chat_id: int, message_ids: list[int], *, revoke: bool = True
    ) -> list[Any]:
        if self.delete_errors:
            raise self.delete_errors.pop(0)
        self.deleted_messages.append(
            {
                "chat_id": chat_id,
                "msg_ids": list(message_ids),
                "revoke": revoke,
                "mono": self.clock.now_mono,
            }
        )
        return [SimpleNamespace(pts=1, pts_count=1)]


async def _build_stack(
    *,
    daemon_mutation_window_sec: int = 300,
    typing_patience: float = 0.0,
    random_value: float = 0.0,
) -> tuple[VirtualClock, FakeTelethonClient, SqliteStore, TelegramAdapter, Humanizer, Settings]:
    clock = VirtualClock()
    settings = Settings(
        _env_file=None,
        db_path=":memory:",
        owner_user_id=OWNER_ID,
        mcp_secret=MCP_SECRET,
        default_typing_patience=typing_patience,
        daemon_mutation_window_sec=daemon_mutation_window_sec,
        human_takeover_cooldown_sec=600,
        owner_active_window_sec=300,
    )
    client = FakeTelethonClient(
        clock=clock,
        entities={
            PEER_ID: types.User(id=PEER_ID, first_name="Alice"),
            PEER_ID_2: types.User(id=PEER_ID_2, first_name="Bob"),
        },
    )
    store = SqliteStore.from_settings(settings)
    await store.connect()
    adapter = TelegramAdapter(
        settings,
        store,
        client=client,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
    )
    await adapter.connect()
    humanizer = Humanizer(
        settings,
        store,
        adapter,
        sleep_fn=clock.sleep,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
        rng=MidpointRandom(random_value=random_value),
    )
    return clock, client, store, adapter, humanizer, settings


async def _seed_message(
    store: SqliteStore,
    clock: VirtualClock,
    chat_id: int,
    msg_id: int,
    *,
    origin: MessageOrigin = "daemon",
    text: str = "hello world",
    timestamp: int | None = None,
    deleted_at: int | None = None,
    is_outgoing: bool | None = None,
) -> MessageRecord:
    ts = int(clock.wall_time()) if timestamp is None else timestamp
    outgoing = (origin != "peer") if is_outgoing is None else is_outgoing
    rec = MessageRecord(
        chat_id=chat_id,
        msg_id=msg_id,
        sender_id=OWNER_ID if outgoing else chat_id,
        is_outgoing=outgoing,
        origin=origin,
        text=text,
        timestamp=ts,
        deleted_at=deleted_at,
        ingested_at=ts,
    )
    await store.upsert_message(rec)
    return rec


@contextlib.asynccontextmanager
async def _open_mcp_session(
    app: Any,
    path: str,
    token: str,
) -> AsyncIterator[ClientSession]:
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
        headers=headers,
    ) as client:
        async with streamable_http_client(
            f"http://testserver{path}",
            http_client=client,
        ) as (read_stream, write_stream):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                yield session


# ---------------------------------------------------------------------------
# 1. SQLite migration, soft deletion, read_chat surfacing & search filtering
# ---------------------------------------------------------------------------


async def test_deleted_at_migration_soft_delete_read_chat_and_search_exclusion(
    tmp_path: Path,
) -> None:
    legacy_db = tmp_path / "legacy_pre_m4_3.db"
    raw = sqlite3.connect(legacy_db)
    try:
        raw.executescript(
            """
            CREATE TABLE contacts (
                chat_id                INTEGER PRIMARY KEY,
                username               TEXT,
                display_name           TEXT NOT NULL,
                tags_json              TEXT NOT NULL DEFAULT '[]',
                external_peer_id       TEXT,
                ignored                INTEGER NOT NULL DEFAULT 0,
                allow_write            INTEGER NOT NULL DEFAULT 0,
                autonomy_paused        INTEGER NOT NULL DEFAULT 0,
                autonomy_paused_reason TEXT,
                typing_patience        REAL,
                read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                last_human_activity_at INTEGER,
                created_at             INTEGER NOT NULL,
                updated_at             INTEGER NOT NULL
            );
            CREATE TABLE messages (
                rowid_pk         INTEGER PRIMARY KEY AUTOINCREMENT,
                chat_id          INTEGER NOT NULL,
                msg_id           INTEGER NOT NULL,
                sender_id        INTEGER,
                is_outgoing      INTEGER NOT NULL,
                origin           TEXT NOT NULL DEFAULT 'unknown',
                text             TEXT,
                media_type       TEXT,
                media_meta_json  TEXT,
                reply_to_msg_id  INTEGER,
                timestamp        INTEGER NOT NULL,
                edited_at        INTEGER,
                ingested_at      INTEGER NOT NULL,
                UNIQUE (chat_id, msg_id)
            );
            CREATE VIRTUAL TABLE messages_fts USING fts5(
                text,
                chat_id UNINDEXED,
                msg_id UNINDEXED,
                content='messages',
                content_rowid='rowid_pk',
                tokenize='trigram'
            );
            CREATE TRIGGER messages_ai AFTER INSERT ON messages BEGIN
                INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
                VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
            END;
            CREATE TRIGGER messages_ad AFTER DELETE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
                VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
            END;
            CREATE TRIGGER messages_au AFTER UPDATE ON messages BEGIN
                INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
                VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
                INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
                VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
            END;
            INSERT INTO contacts (chat_id, display_name, created_at, updated_at)
            VALUES (101, 'Alice', 100, 100);
            INSERT INTO messages (
                chat_id, msg_id, sender_id, is_outgoing, origin, text, timestamp, ingested_at
            ) VALUES (101, 10, 999000, 1, 'daemon', 'xy legacy secret', 500, 500);
            """
        )
        raw.commit()
    finally:
        raw.close()

    async with SqliteStore(legacy_db, owner_user_id=OWNER_ID) as store:
        async with store.connection.execute("PRAGMA table_info(messages)") as cur:
            cols = {row["name"] for row in await cur.fetchall()}
        assert "deleted_at" in cols

        await store.upsert_contact(202, display_name="Bob", now=600)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=11,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="daemon",
                    text="xy kept message",
                    timestamp=510,
                    ingested_at=510,
                ),
                MessageRecord(
                    chat_id=202,
                    msg_id=20,
                    sender_id=202,
                    is_outgoing=False,
                    origin="peer",
                    text="bob message",
                    timestamp=520,
                    ingested_at=520,
                ),
            ]
        )
        # Seed a denylisted and non-private row directly to verify chat_id=None skips them.
        await store.connection.execute(
            "INSERT INTO messages (chat_id, msg_id, sender_id, is_outgoing, origin, text, timestamp, ingested_at) "
            "VALUES (777000, 10, 777000, 0, 'peer', 'otp', 500, 500), "
            "(-100555, 10, -100555, 0, 'peer', 'channel', 500, 500)"
        )
        await store.connection.commit()

        # Upsert with deleted_at persists and COALESCE preserves existing deleted_at when re-upserted with None.
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="daemon",
                text="xy legacy secret",
                timestamp=500,
                deleted_at=700,
                ingested_at=700,
            )
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="unknown",
                text="xy legacy secret",
                timestamp=500,
                deleted_at=None,
                ingested_at=705,
            )
        )
        m10 = await store.get_message(101, 10)
        assert m10 is not None and m10.deleted_at == 700 and m10.origin == "daemon"

        # read_chat still surfaces deleted_at on MessageRecord in the sliding window.
        chat = await store.read_chat(101)
        assert [(m.msg_id, m.deleted_at) for m in chat.messages] == [(10, 700), (11, None)]

        # Both FTS5 (>=3 chars) and LIKE (<3 chars) search exclude soft-deleted messages.
        assert [m.msg_id for m in (await store.search_chat_history(101, "legacy secret")).matches] == []
        assert [m.msg_id for m in (await store.search_chat_history(101, "kept")).matches] == [11]
        assert [m.msg_id for m in (await store.search_chat_history(101, "xy")).matches] == [11]

        # mark_messages_deleted with chat_id=None stamps private non-denylisted rows only & never overwrites existing deleted_at.
        count = await store.mark_messages_deleted([10, 20, 999], chat_id=None, deleted_at=800)
        assert count == 1  # only (202, 20); (101, 10) already had 700; 777000 and -100555 skipped
        m10_after = await store.get_message(101, 10)
        m20_after = await store.get_message(202, 20)
        assert m10_after is not None and m10_after.deleted_at == 700
        assert m20_after is not None and m20_after.deleted_at == 800

        async with store.connection.execute(
            "SELECT chat_id, deleted_at FROM messages WHERE chat_id IN (777000, -100555)"
        ) as cur:
            skipped = await cur.fetchall()
        assert all(row["deleted_at"] is None for row in skipped)

        for blocked_id in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID):
            with pytest.raises(DenylistedChatError):
                await store.mark_messages_deleted([1], chat_id=blocked_id)

    # Re-opening migrated DB is idempotent.
    async with SqliteStore(legacy_db, owner_user_id=OWNER_ID) as store2:
        again = await store2.get_message(101, 10)
        assert again is not None and again.deleted_at == 700


# ---------------------------------------------------------------------------
# 2. Inbound events.MessageDeleted tracking in TelegramAdapter
# ---------------------------------------------------------------------------


async def test_telegram_adapter_message_deleted_private_and_filtered_events() -> None:
    clock, client, store, adapter, humanizer, _ = await _build_stack()
    try:
        await store.upsert_contact(PEER_ID, display_name="Alice", now=int(clock.wall_time()))
        await store.upsert_contact(PEER_ID_2, display_name="Bob", now=int(clock.wall_time()))
        await _seed_message(store, clock, PEER_ID, 10, origin="peer", text="peer msg")
        await _seed_message(store, clock, PEER_ID, 11, origin="daemon", text="daemon msg")
        await _seed_message(store, clock, PEER_ID_2, 20, origin="peer", text="bob msg")

        # 1. UpdateDeleteChannelMessages (negative channel chat_id) must be ignored.
        await client.emit_update(
            types.UpdateDeleteChannelMessages(channel_id=12345, messages=[10, 20], pts=1, pts_count=1)
        )
        m10 = await store.get_message(PEER_ID, 10)
        assert m10 is not None and m10.deleted_at is None

        # 2. UpdateDeleteMessages (peer=None -> chat_id=None) soft-deletes matching private rows.
        await client.emit_update(
            types.UpdateDeleteMessages(messages=[10, 11], pts=2, pts_count=2)
        )
        m10_del = await store.get_message(PEER_ID, 10)
        m11_del = await store.get_message(PEER_ID, 11)
        m20_kept = await store.get_message(PEER_ID_2, 20)
        assert m10_del is not None and m10_del.deleted_at == int(clock.wall_time())
        assert m11_del is not None and m11_del.deleted_at == int(clock.wall_time())
        assert m20_kept is not None and m20_kept.deleted_at is None

        # 3. Direct MessageDeleted event with explicit private chat_id vs denylisted chat_id.
        clock.now_wall += 50.0
        await adapter._on_message_deleted_event(
            SimpleNamespace(chat_id=777000, deleted_ids=[20], is_private=True, is_group=False, is_channel=False)
        )
        m20_still_kept = await store.get_message(PEER_ID_2, 20)
        assert m20_still_kept is not None and m20_still_kept.deleted_at is None

        await adapter._on_message_deleted_event(
            SimpleNamespace(chat_id=PEER_ID_2, deleted_ids=[20], is_private=True, is_group=False, is_channel=False)
        )
        m20_del = await store.get_message(PEER_ID_2, 20)
        assert m20_del is not None and m20_del.deleted_at == int(clock.wall_time())
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


# ---------------------------------------------------------------------------
# 3. Hard Python ownership & recency firewall (enqueue + pre-execution)
# ---------------------------------------------------------------------------


async def test_mutation_firewall_rejections_and_clock_skew_boundaries() -> None:
    clock, client, store, adapter, humanizer, _ = await _build_stack(daemon_mutation_window_sec=300)
    try:
        await store.upsert_contact(
            PEER_ID, display_name="Alice", now=int(clock.wall_time())
        )
        await humanizer.start()

        now = int(clock.wall_time())
        await _seed_message(store, clock, PEER_ID, 1, origin="human", text="human msg", timestamp=now - 5)
        await _seed_message(store, clock, PEER_ID, 2, origin="peer", text="peer msg", timestamp=now - 5)
        await _seed_message(store, clock, PEER_ID, 3, origin="unknown", text="unknown msg", timestamp=now - 5)
        await _seed_message(store, clock, PEER_ID, 4, origin="daemon", text="expired", timestamp=now - 301)
        await _seed_message(
            store, clock, PEER_ID, 5, origin="daemon", text="deleted", timestamp=now - 5, deleted_at=now - 1
        )
        await _seed_message(store, clock, PEER_ID, 6, origin="daemon", text="exact edge", timestamp=now - 300)
        await _seed_message(store, clock, PEER_ID, 7, origin="daemon", text="clock skew", timestamp=now + 2)

        # Validation failures
        for bad_id in (0, -1, True, False):
            with pytest.raises(ValueError, match="msg_id"):
                await humanizer.enqueue_edit_message(PEER_ID, bad_id, "fixed")
            with pytest.raises(ValueError, match="msg_id"):
                await humanizer.enqueue_delete_message(PEER_ID, bad_id)
        for bad_text in ("", "   \n\t "):
            with pytest.raises(ValueError, match="text"):
                await humanizer.enqueue_edit_message(PEER_ID, 6, bad_text)

        # Firewall rejections for both edit and delete
        cases: list[tuple[int, str]] = [
            (999, "message_not_found"),
            (1, "message_not_daemon_origin"),
            (2, "message_not_daemon_origin"),
            (3, "message_not_daemon_origin"),
            (4, "mutation_window_expired"),
            (5, "message_already_deleted"),
        ]
        for mid, expected_reason in cases:
            with pytest.raises(WritePolicyError) as edit_exc:
                await humanizer.enqueue_edit_message(PEER_ID, mid, "new text")
            assert edit_exc.value.reason == expected_reason
            with pytest.raises(WritePolicyError) as del_exc:
                await humanizer.enqueue_delete_message(PEER_ID, mid)
            assert del_exc.value.reason == expected_reason

        # Write policy failure (missing contact row) fails closed
        await _seed_message(store, clock, PEER_ID_2, 50, origin="daemon", text="bob daemon", timestamp=now - 5)
        with pytest.raises(WritePolicyError) as bob_exc:
            await humanizer.enqueue_edit_message(PEER_ID_2, 50, "nope")
        assert bob_exc.value.reason == "contact_not_found"

        # Boundary pass at enqueue: age == 300s and slight forward clock skew (+2s)
        await humanizer.check_mutation_policy(PEER_ID, 6)
        await humanizer.check_mutation_policy(PEER_ID, 7)

        # Pre-execution expiration: msg 6 is queued at age=300s, expires during noticing delay -> cancelled, zero RPC!
        r_exp = await humanizer.enqueue_edit_message(PEER_ID, 6, "too late")
        await clock.advance(5.0)
        j_exp = await store.get_outbound_job(r_exp.job_id)
        assert j_exp is not None and j_exp.status == "cancelled"
        assert "daemon_mutation_window_sec" in (j_exp.error or "")
        assert client.edited_messages == []

        # Pre-RPC deletion check: msg 7 is deleted via MessageDeleted while in pre-delete pause -> cancelled, zero RPC!
        r_del = await humanizer.enqueue_delete_message(PEER_ID, 7)
        await clock.advance(0.5)  # inside 1.75s delete pause (zero noticing delay; ADR 0005 §2)
        await client.emit_update(types.UpdateDeleteMessages(messages=[7], pts=10, pts_count=1))
        await clock.advance(5.0)
        j_del = await store.get_outbound_job(r_del.job_id)
        assert j_del is not None and j_del.status == "cancelled"
        assert "already deleted" in (j_del.error or "")
        assert client.deleted_messages == []
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


# ---------------------------------------------------------------------------
# 4. Humanized edit_message & delete_message execution + interrupts
# ---------------------------------------------------------------------------


async def test_humanized_edit_and_delete_lifecycle_zero_typing_and_interrupts() -> None:
    clock, client, store, adapter, humanizer, settings = await _build_stack(
        daemon_mutation_window_sec=300,
        typing_patience=0.0,
    )
    try:
        await store.upsert_contact(
            PEER_ID,
            display_name="Alice",
            now=int(clock.wall_time()),
        )
        await humanizer.start()
        now = int(clock.wall_time())
        await _seed_message(store, clock, PEER_ID, 5, origin="peer", is_outgoing=False, text="hey", timestamp=now - 20)
        await _seed_message(store, clock, PEER_ID, 10, origin="daemon", text="original typo", timestamp=now - 10)
        await _seed_message(store, clock, PEER_ID, 11, origin="daemon", text="send by mistake", timestamp=now - 5)

        # A. Humanized edit_message: online -> ack msg 5 immediately -> reactive ack -> edit pause (2.0s) -> edit_message
        r_edit = await humanizer.enqueue_edit_message(PEER_ID, 10, "fixed wording")
        await clock.advance(0.5)  # t=0.5 -> inside 2.0s edit pause (zero noticing delay; ADR 0005 §2)
        assert humanizer.open_chats == {PEER_ID}
        assert [s[0] for s in client.status_calls] == [False]
        assert [(cid, mid) for cid, mid, _ in client.read_acks] == [(PEER_ID, 5)]

        # Peer sends msg 12 mid-edit; patience=0.0 does not abort, reactive read ack fires in 0.1-0.3s
        await _seed_message(store, clock, PEER_ID, 12, origin="peer", is_outgoing=False, text="ok?", timestamp=int(clock.wall_time()))
        await client.emit_update(
            types.UpdateNewMessage(
                message=types.Message(
                    id=12,
                    peer_id=types.PeerUser(PEER_ID),
                    date=datetime.fromtimestamp(clock.wall_time(), tz=timezone.utc),
                    message="ok?",
                    out=False,
                ),
                pts=1,
                pts_count=1,
            )
        )
        await clock.advance(0.25)
        assert client.read_acks[-1][:2] == (PEER_ID, 12)

        await clock.advance_until(lambda: len(client.edited_messages) == 1, max_time=10.0)
        assert client.typing_events == []  # zero typing status for edit_message
        assert client.edited_messages[0]["chat_id"] == PEER_ID
        assert client.edited_messages[0]["msg_id"] == 10
        assert client.edited_messages[0]["text"] == "fixed wording"
        # Edit pause midpoint (2.0s) only (zero noticing delay; ADR 0005 §2)
        assert (client.edited_messages[0]["mono"] - 1000.0) == pytest.approx(
            (EDIT_PAUSE_MIN_SEC + EDIT_PAUSE_MAX_SEC) / 2.0,
            abs=0.1,
        )

        j_edit = await store.get_outbound_job(r_edit.job_id)
        assert j_edit is not None and j_edit.status == "completed"
        m10 = await store.get_message(PEER_ID, 10)
        assert m10 is not None
        assert m10.text == "fixed wording"
        assert m10.origin == "daemon"
        assert m10.edited_at == int(clock.wall_time())
        assert [m.msg_id for m in (await store.search_chat_history(PEER_ID, "fixed wording")).matches] == [10]

        # Echoed UpdateEditMessage for our daemon edit must NEVER trigger human takeover.
        await client.emit_update(
            types.UpdateEditMessage(
                message=types.Message(
                    id=10,
                    peer_id=types.PeerUser(PEER_ID),
                    date=datetime.fromtimestamp(now - 10, tz=timezone.utc),
                    edit_date=datetime.fromtimestamp(clock.wall_time(), tz=timezone.utc),
                    message="fixed wording",
                    out=True,
                ),
                pts=2,
                pts_count=1,
            )
        )
        assert adapter.human_active_in_chat_recently(PEER_ID) is False

        # B. Humanized delete_message: enters in_chat, zero typing, brief pause (1.75s), revoke=True, stamps deleted_at
        await clock.advance(OFFLINE_TEARDOWN_MAX_SEC + 1.0)
        assert [s[0] for s in client.status_calls] == [False, True]

        t_del_start = clock.now_mono
        r_del = await humanizer.enqueue_delete_message(PEER_ID, 11)
        await clock.advance_until(lambda: len(client.deleted_messages) == 1, max_time=10.0)
        assert client.typing_events == []
        assert client.deleted_messages[0]["chat_id"] == PEER_ID
        assert client.deleted_messages[0]["msg_ids"] == [11]
        assert client.deleted_messages[0]["revoke"] is True
        assert (client.deleted_messages[0]["mono"] - t_del_start) == pytest.approx(
            (DELETE_PAUSE_MIN_SEC + DELETE_PAUSE_MAX_SEC) / 2.0,
            abs=0.1,
        )

        j_del = await store.get_outbound_job(r_del.job_id)
        assert j_del is not None and j_del.status == "completed"
        m11 = await store.get_message(PEER_ID, 11)
        assert m11 is not None and m11.deleted_at == int(clock.wall_time())
        assert [m.msg_id for m in (await store.search_chat_history(PEER_ID, "send by mistake")).matches] == []

        # C. Peer abort (patience=1.0) and FloodWait failure handling
        humanizer.settings = settings.model_copy(update={"default_typing_patience": 1.0})
        await _seed_message(store, clock, PEER_ID, 13, origin="daemon", text="abortable edit", timestamp=int(clock.wall_time()))
        r_abort = await humanizer.enqueue_edit_message(PEER_ID, 13, "never sent")
        await clock.advance(0.5)  # inside 2.0s edit pause (zero noticing delay; ADR 0005 §2)
        await client.emit_update(
            types.UpdateNewMessage(
                message=types.Message(
                    id=14,
                    peer_id=types.PeerUser(PEER_ID),
                    date=datetime.fromtimestamp(clock.wall_time(), tz=timezone.utc),
                    message="wait",
                    out=False,
                ),
                pts=3,
                pts_count=1,
            )
        )
        await clock.flush()
        j_abort = await store.get_outbound_job(r_abort.job_id)
        assert j_abort is not None and j_abort.status == "aborted_new_message"
        assert len(client.edited_messages) == 1

        # D. Human takeover aborts active delete_message unconditionally
        humanizer.settings = settings.model_copy(update={"default_typing_patience": 0.0})
        r_takeover = await humanizer.enqueue_delete_message(PEER_ID, 13)
        await clock.advance(0.5)  # inside 1.75s delete pause (zero noticing delay; ADR 0005 §2)
        await client.emit_update(
            types.UpdateNewMessage(
                message=types.Message(
                    id=15,
                    peer_id=types.PeerUser(PEER_ID),
                    date=datetime.fromtimestamp(clock.wall_time(), tz=timezone.utc),
                    message="human stepped in",
                    out=True,
                ),
                pts=4,
                pts_count=1,
            )
        )
        await clock.flush()
        j_takeover = await store.get_outbound_job(r_takeover.job_id)
        assert j_takeover is not None and j_takeover.status == "aborted_human_takeover"
        assert len(client.deleted_messages) == 1

        # E. FloodWaitError exhaustion on edit_message marks job failed cleanly
        await clock.advance(601.0)
        await _seed_message(
            store, clock, PEER_ID, 16, origin="daemon", text="flood edit", timestamp=int(clock.wall_time())
        )
        client.edit_errors = [errors.FloodWaitError(request=None, capture=1) for _ in range(3)]
        r_flood = await humanizer.enqueue_edit_message(PEER_ID, 16, "retry exhausted")
        await clock.advance(15.0)
        j_flood = await store.get_outbound_job(r_flood.job_id)
        assert j_flood is not None and j_flood.status == "failed"
        assert "FloodWaitError" in (j_flood.error or "")
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()


# ---------------------------------------------------------------------------
# 5. Dual MCP surface tools (/mcp, /mcp/dialog, /mcp/ro)
# ---------------------------------------------------------------------------


async def test_mcp_self_correction_surfaces_auth_firewall_and_end_to_end() -> None:
    clock, client, store, adapter, humanizer, settings = await _build_stack(
        daemon_mutation_window_sec=300,
        typing_patience=0.0,
    )
    try:
        now = int(clock.wall_time())
        await store.upsert_contact(PEER_ID, display_name="Alice", now=now)
        await store.upsert_contact(PEER_ID_2, display_name="Bob", now=now)
        await _seed_message(store, clock, PEER_ID, 100, origin="daemon", text="daemon typo", timestamp=now - 5)
        await _seed_message(store, clock, PEER_ID, 101, origin="daemon", text="daemon delete", timestamp=now - 5)
        await _seed_message(store, clock, PEER_ID, 102, origin="human", text="human owned", timestamp=now - 5)
        await _seed_message(store, clock, PEER_ID_2, 200, origin="daemon", text="bob daemon", timestamp=now - 5)

        await humanizer.start()
        app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)

        wild_rw = mint_token(MCP_SECRET, "*", "rw")
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        scoped_rw_101 = mint_token(MCP_SECRET, [PEER_ID], "rw")
        dialog_rw_101 = mint_dialog_token(MCP_SECRET, PEER_ID, mode="rw")
        dialog_ro_101 = mint_dialog_token(MCP_SECRET, PEER_ID, mode="ro")

        async with app.router.lifespan_context(app):
            # 1. /mcp/ro must NOT expose edit_message or delete_message
            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                ro_tools = {t.name for t in (await sess_ro.list_tools()).tools}
                assert "edit_message" not in ro_tools
                assert "delete_message" not in ro_tools

            # 2. /mcp with ro token fails closed
            async with _open_mcp_session(app, "/mcp", wild_ro) as sess_mcp_ro:
                res_ro_edit = await sess_mcp_ro.call_tool(
                    "edit_message", {"chat_id": PEER_ID, "msg_id": 100, "text": "x"}
                )
                assert res_ro_edit.is_error is True
                res_ro_del = await sess_mcp_ro.call_tool(
                    "delete_message", {"chat_id": PEER_ID, "msg_id": 101}
                )
                assert res_ro_del.is_error is True

            # 3. /mcp with scoped token rejects unauthorized chat and firewall rejects human message
            async with _open_mcp_session(app, "/mcp", scoped_rw_101) as sess_scoped:
                res_other = await sess_scoped.call_tool(
                    "edit_message", {"chat_id": PEER_ID_2, "msg_id": 200, "text": "x"}
                )
                assert res_other.is_error is True

                res_human = await sess_scoped.call_tool(
                    "delete_message", {"chat_id": PEER_ID, "msg_id": 102}
                )
                assert res_human.is_error is True
                assert res_human.content[0].text.startswith(
                    "Error executing tool delete_message: [message_not_daemon_origin] "
                )

            # 4. /mcp/dialog with ro token fails closed; rw token exposes chat_id-free edit/delete
            async with _open_mcp_session(app, "/mcp/dialog", dialog_ro_101) as sess_dlg_ro:
                assert (
                    await sess_dlg_ro.call_tool("edit_message", {"msg_id": 100, "text": "x"})
                ).is_error is True
                assert (
                    await sess_dlg_ro.call_tool("delete_message", {"msg_id": 101})
                ).is_error is True

            async with _open_mcp_session(app, "/mcp/dialog", dialog_rw_101) as sess_dlg_rw:
                tools = {t.name: t for t in (await sess_dlg_rw.list_tools()).tools}
                assert "chat_id" not in tools["edit_message"].input_schema.get("properties", {})
                assert "chat_id" not in tools["delete_message"].input_schema.get("properties", {})

                res_edit = await sess_dlg_rw.call_tool(
                    "edit_message", {"msg_id": 100, "text": "dialog edited"}
                )
                assert not res_edit.is_error
                edit_job_id = res_edit.structured_content["job_id"]

                res_del = await sess_dlg_rw.call_tool("delete_message", {"msg_id": 101})
                assert not res_del.is_error
                assert res_del.structured_content["queue_position"] == 2
                del_job_id = res_del.structured_content["job_id"]

                await clock.advance_until(
                    lambda: len(client.edited_messages) == 1 and len(client.deleted_messages) == 1,
                    max_time=20.0,
                )

                job_edit_res = await sess_dlg_rw.call_tool("get_job_status", {"job_id": edit_job_id})
                job_del_res = await sess_dlg_rw.call_tool("get_job_status", {"job_id": del_job_id})
                assert job_edit_res.structured_content["status"] == "completed"
                assert job_del_res.structured_content["status"] == "completed"

                read_res = await sess_dlg_rw.call_tool("read_chat", {})
                msgs_by_id = {m["msg_id"]: m for m in read_res.structured_content["messages"]}
                assert msgs_by_id[100]["text"] == "dialog edited"
                assert msgs_by_id[100]["origin"] == "daemon"
                assert msgs_by_id[100]["edited_at"] is not None
                assert msgs_by_id[100]["deleted_at"] is None
                assert msgs_by_id[101]["deleted_at"] is not None

                search_res = await sess_dlg_rw.call_tool(
                    "search_chat_history", {"query": "daemon delete"}
                )
                assert search_res.structured_content["matches"] == []

            # 5. /mcp rw enqueues edit on PEER_ID_2
            async with _open_mcp_session(app, "/mcp", wild_rw) as sess_wild:
                res_bob = await sess_wild.call_tool(
                    "edit_message", {"chat_id": PEER_ID_2, "msg_id": 200, "text": "bob fixed"}
                )
                assert not res_bob.is_error
                await clock.advance_until(lambda: len(client.edited_messages) == 2, max_time=20.0)
                bob_msg = await store.get_message(PEER_ID_2, 200)
                assert bob_msg is not None and bob_msg.text == "bob fixed"
    finally:
        await humanizer.close()
        await adapter.close()
        await store.close()
