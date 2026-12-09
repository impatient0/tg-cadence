"""Unit tests for M1.2 Telethon adapter, denylist, hybrid backfill, trackers, and CLI."""

from __future__ import annotations

import os
import stat
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from telethon import errors, events
from telethon.tl import types

from tg_cadence.cli import main
from tg_cadence.config import Settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.models import (
    MediaDownloadError,
    MediaMetadata,
    MessageReaction,
    MessageRecord,
    StickerRecord,
    WritePolicyError,
)
from tg_cadence.tg_client import (
    EphemeralState,
    TelegramAdapter,
    extract_media_info,
    extract_reactions,
    map_user_status,
    run_interactive_auth,
)


class FakeClock:
    def __init__(self, mono: float = 1000.0, wall: float = 1_700_000_000.0) -> None:
        self.mono = mono
        self.wall = wall
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.mono

    def wall_time(self) -> float:
        return self.wall

    async def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.mono += seconds
        self.wall += seconds

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds


def _make_user(
    user_id: int,
    *,
    first_name: str = "User",
    last_name: str | None = None,
    username: str | None = None,
    bot: bool = False,
    is_self: bool = False,
    status: Any = None,
    phone: str | None = "+15550001234",
) -> types.User:
    return types.User(
        id=user_id,
        first_name=first_name,
        last_name=last_name,
        username=username,
        bot=bot,
        is_self=is_self,
        status=status,
        phone=phone,
    )


def _make_msg(
    chat_id: int,
    msg_id: int,
    *,
    out: bool = False,
    text: str = "hello",
    media: Any = None,
    ts: int = 1_700_000_100,
    edit_date: int | datetime | None = None,
    reply_to_msg_id: int | None = None,
    peer_id: Any = None,
    reactions: Any = None,
) -> types.Message:
    resolved_edit_date = (
        datetime.fromtimestamp(edit_date, tz=timezone.utc)
        if isinstance(edit_date, int)
        else edit_date
    )
    return types.Message(
        id=msg_id,
        peer_id=peer_id if peer_id is not None else types.PeerUser(chat_id),
        date=datetime.fromtimestamp(ts, tz=timezone.utc),
        edit_date=resolved_edit_date,
        message=text,
        out=out,
        media=media,
        reactions=reactions,
        reply_to=(
            types.MessageReplyHeader(reply_to_msg_id=reply_to_msg_id)
            if reply_to_msg_id is not None
            else None
        ),
    )


def _make_dialog(
    entity: Any,
    *,
    read_inbox_max_id: int = 0,
    is_user: bool | None = None,
    is_group: bool = False,
    is_channel: bool = False,
) -> SimpleNamespace:
    ent_id = getattr(entity, "id", 0)
    if is_channel and isinstance(entity, types.Channel):
        ent_id = -(1_000_000_000_000 + entity.id)
    elif is_group and isinstance(entity, types.Chat):
        ent_id = -entity.id
    return SimpleNamespace(
        id=ent_id,
        entity=entity,
        name=getattr(entity, "title", None) or getattr(entity, "first_name", str(ent_id)),
        is_user=isinstance(entity, types.User) if is_user is None else is_user,
        is_group=is_group,
        is_channel=is_channel,
        dialog=SimpleNamespace(
            peer=types.PeerUser(entity.id) if isinstance(entity, types.User) else types.PeerChat(1),
            read_inbox_max_id=read_inbox_max_id,
        ),
    )


class FakeTelethonClient:
    """In-memory Telethon client stub implementing RPC methods and event dispatch."""

    def __init__(
        self,
        *,
        me: types.User | None = None,
        authorized: bool = True,
        dialogs: list[Any] | None = None,
        entities: dict[int, Any] | None = None,
        messages_by_chat: dict[int, list[Any]] | None = None,
    ) -> None:
        self.me = me or _make_user(999_000, first_name="Owner", username="owner", is_self=True)
        self.authorized = authorized
        self.dialogs = list(dialogs or [])
        self.entities: dict[int, Any] = dict(entities or {})
        self.messages_by_chat: dict[int, list[Any]] = {
            cid: sorted(msgs, key=lambda m: m.id, reverse=True)
            for cid, msgs in (messages_by_chat or {}).items()
        }
        self.connected = False
        self.disconnected_count = 0
        self.started_count = 0
        self.handlers: list[tuple[Any, Any]] = []
        self.removed_handlers: list[tuple[Any, Any]] = []
        self.send_read_acknowledge_calls: list[Any] = []
        self.get_dialogs_calls: list[dict[str, Any]] = []
        self.get_messages_calls: list[dict[str, Any]] = []
        self.get_entity_calls: list[Any] = []
        self.rpc_failures: dict[str, list[Exception]] = {}

    async def connect(self) -> None:
        self.connected = True

    async def start(self) -> FakeTelethonClient:
        self.started_count += 1
        self.connected = True
        self.authorized = True
        return self

    async def disconnect(self) -> None:
        self.connected = False
        self.disconnected_count += 1

    async def is_user_authorized(self) -> bool:
        return self.authorized

    async def get_me(self) -> types.User:
        self._maybe_raise("get_me")
        return self.me

    async def get_entity(self, target: Any) -> Any:
        self.get_entity_calls.append(target)
        self._maybe_raise("get_entity")
        if not isinstance(target, int) and hasattr(target, "id"):
            return target
        if target in self.entities:
            return self.entities[target]
        raise ValueError(f"Unknown entity {target}")

    async def get_dialogs(self, limit: int = 50) -> list[Any]:
        self.get_dialogs_calls.append({"limit": limit})
        self._maybe_raise("get_dialogs")
        return self.dialogs[:limit]

    async def get_messages(
        self,
        entity: Any,
        limit: int = 30,
        *,
        offset_id: int = 0,
        add_offset: int = 0,
    ) -> list[Any]:
        chat_id = entity if isinstance(entity, int) else entity.id
        self.get_messages_calls.append(
            {
                "chat_id": chat_id,
                "limit": limit,
                "offset_id": offset_id,
                "add_offset": add_offset,
            }
        )
        self._maybe_raise("get_messages")
        msgs = self.messages_by_chat.get(chat_id, [])
        if offset_id and add_offset < 0:
            # Mirror Telegram GetHistoryRequest window centered around offset_id.
            idx = 0
            for i, msg in enumerate(msgs):
                if msg.id < offset_id:
                    idx = i
                    break
            else:
                idx = len(msgs)
            start = max(0, idx + add_offset)
            return list(msgs[start : start + limit])
        if offset_id > 0:
            filtered = [m for m in msgs if m.id < offset_id]
        else:
            filtered = list(msgs)
        return filtered[:limit]

    async def send_read_acknowledge(self, *args: Any, **kwargs: Any) -> None:
        self.send_read_acknowledge_calls.append((args, kwargs))
        raise AssertionError("send_read_acknowledge must NEVER be called during sync/backfill/ingest")

    async def download_media(self, *args: Any, **kwargs: Any) -> None:
        raise AssertionError("download_media must NEVER be called during ingestion")

    def add_event_handler(self, callback: Any, event: Any = None) -> None:
        self.handlers.append((callback, event))

    def remove_event_handler(self, callback: Any, event: Any = None) -> int:
        self.removed_handlers.append((callback, event))
        self.handlers = [(cb, ev) for cb, ev in self.handlers if cb != callback or ev != event]
        return 1

    async def emit(self, builder_type: type[Any], payload: Any) -> None:
        for cb, builder in list(self.handlers):
            if type(builder) is builder_type:
                if builder_type is events.Raw:
                    if builder.types is None or isinstance(payload, builder.types):
                        await cb(payload)
                else:
                    await cb(payload)

    async def emit_update(self, update: Any) -> None:
        """Simulate Telethon update dispatch through each registered EventBuilder.build/filter."""
        for cb, builder in list(self.handlers):
            built = type(builder).build(update, self_id=self.me.id)
            if built is not None:
                await cb(built)

    def _maybe_raise(self, op: str) -> None:
        queue = self.rpc_failures.get(op)
        if queue:
            raise queue.pop(0)


def _settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "tg_api_id": 123456,
        "tg_api_hash": "a" * 32,
        "session_path": tmp_path / "data" / "telegram.session",
        "db_path": tmp_path / "data" / "messages.db",
    }
    defaults.update(overrides)
    return Settings(_env_file=None, **defaults)


async def test_connect_fail_closed_owner_reconciliation_and_permissions(tmp_path: Path) -> None:
    settings = _settings(tmp_path)
    async with SqliteStore.from_settings(settings) as store:
        # Missing session file fails closed when client is not injected.
        adapter_missing = TelegramAdapter(settings, store)
        with pytest.raises(RuntimeError, match="session file not found"):
            await adapter_missing.connect()

        # Existing permissive session file gets tightened to 0o600 even with injected client.
        settings.session_path.parent.mkdir(parents=True, exist_ok=True)
        settings.session_path.write_bytes(b"sqlite-session")
        os.chmod(settings.session_path, 0o644)

        # Unauthorized session fails closed and disconnects cleanly without calling start() or get_me().
        unauth_client = FakeTelethonClient(authorized=False)
        adapter_unauth = TelegramAdapter(settings, store, client=unauth_client)
        with pytest.raises(RuntimeError, match="not authorized"):
            await adapter_unauth.connect()
        assert stat.S_IMODE(settings.session_path.stat().st_mode) == 0o600
        assert unauth_client.started_count == 0
        assert unauth_client.disconnected_count == 1

        # Mismatched OWNER_USER_ID fails closed and disconnects.
        mismatch_settings = _settings(tmp_path, owner_user_id=111_222)
        mismatch_client = FakeTelethonClient(me=_make_user(999_000, is_self=True))
        adapter_mismatch = TelegramAdapter(mismatch_settings, store, client=mismatch_client)
        with pytest.raises(ValueError, match="does not match"):
            await adapter_mismatch.connect()
        assert mismatch_client.disconnected_count == 1
        assert mismatch_client.handlers == []

        # Valid connect with owner_user_id=None binds store.owner_user_id = me.id and blocks Saved Messages.
        me = _make_user(
            999_000,
            first_name="Owner",
            username="owner_u",
            is_self=True,
            status=types.UserStatusRecently(),
        )
        ok_client = FakeTelethonClient(me=me)
        adapter_ok = TelegramAdapter(settings, store, client=ok_client)
        async with adapter_ok:
            assert store.owner_user_id == 999_000
            assert adapter_ok.owner_user_id == 999_000
            assert adapter_ok.owner_status == "recently"
            assert len(ok_client.handlers) == 8
            with pytest.raises(DenylistedChatError):
                await store.get_contact(999_000)

        # close() unregisters all handlers and disconnects cleanly.
        assert ok_client.handlers == []
        assert len(ok_client.removed_handlers) == 8
        assert ok_client.disconnected_count == 1


async def test_startup_sync_filters_denylist_bots_groups_and_preserves_flags(tmp_path: Path) -> None:
    me = _make_user(999_000, first_name="Owner", is_self=True)
    alice = _make_user(
        101,
        first_name="Alice",
        last_name="Smith",
        username="alice_s",
        status=types.UserStatusOnline(expires=datetime(2026, 12, 1, tzinfo=timezone.utc)),
    )
    allowed_bot = _make_user(202, first_name="TestBot", username="test_bot", bot=True)
    blocked_bot = _make_user(303, first_name="OtherBot", username="other_bot", bot=True)
    otp_777000 = _make_user(777000, first_name="Telegram", username=None)
    otp_42777 = _make_user(42777, first_name="LoginCode", username=None)
    group_entity = types.Chat(
        id=404,
        title="Team Chat",
        photo=types.ChatPhotoEmpty(),
        participants_count=5,
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        version=1,
    )
    channel_entity = types.Channel(
        id=505,
        title="Announcements",
        photo=types.ChatPhotoEmpty(),
        date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        megagroup=False,
        broadcast=True,
    )

    dialogs = [
        _make_dialog(otp_777000, read_inbox_max_id=99),
        _make_dialog(otp_42777, read_inbox_max_id=99),
        _make_dialog(me, read_inbox_max_id=99),
        _make_dialog(blocked_bot, read_inbox_max_id=99),
        _make_dialog(group_entity, read_inbox_max_id=99, is_user=False, is_group=True),
        _make_dialog(channel_entity, read_inbox_max_id=99, is_user=False, is_channel=True),
        _make_dialog(alice, read_inbox_max_id=10),
        _make_dialog(allowed_bot, read_inbox_max_id=2),
    ]

    messages_by_chat = {
        101: [
            _make_msg(101, 10, out=False, text="read msg", ts=100),
            _make_msg(101, 11, out=False, text="unread 1", ts=101),
            _make_msg(101, 12, out=True, text="daemon msg", ts=102),
            types.MessageService(
                id=13,
                peer_id=types.PeerUser(101),
                date=datetime.fromtimestamp(103, tz=timezone.utc),
                action=types.MessageActionPinMessage(),
            ),
        ],
        202: [_make_msg(202, 3, out=False, text="bot hello", ts=200)],
        777000: [_make_msg(777000, 1, out=False, text="Login code: 12345", ts=300)],
        42777: [_make_msg(42777, 1, out=False, text="OTP 99999", ts=301)],
        999_000: [_make_msg(999_000, 1, out=True, text="saved secret", ts=302)],
        303: [_make_msg(303, 1, out=False, text="blocked bot", ts=303)],
    }

    settings = _settings(tmp_path, allowed_bot_ids=[202], startup_sync_dialogs=50, startup_sync_messages=30)
    client = FakeTelethonClient(
        me=me,
        dialogs=dialogs,
        entities={
            101: alice,
            202: allowed_bot,
            303: blocked_bot,
            777000: otp_777000,
            42777: otp_42777,
            -404: group_entity,
            -1_000_000_000_505: channel_entity,
        },
        messages_by_chat=messages_by_chat,
    )

    async with SqliteStore.from_settings(settings) as store:
        # Pre-seed Alice mirror row to verify startup sync updates display_name/username/read_inbox_max_id cleanly.
        await store.upsert_contact(101, display_name="Old Alice", now=90)
        # Pre-seed an existing 'human' origin on msg 12? Test daemon_sent_msg_ids + 'unknown' fallback:
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=12,
                sender_id=999_000,
                is_outgoing=True,
                origin="human",
                text="old",
                timestamp=102,
                ingested_at=102,
            )
        )

        async with TelegramAdapter(settings, store, client=client) as adapter:
            synced = await adapter.sync_startup_dialogs()
            assert synced == 2
            assert client.send_read_acknowledge_calls == []
            assert adapter.get_peer_presence(101) == ("online", None)

        contacts = await store.list_contacts()
        assert [c.chat_id for c in contacts] == [101, 202]

        alice_contact = await store.get_contact(101)
        assert alice_contact is not None
        assert alice_contact.display_name == "Alice Smith"
        assert alice_contact.username == "alice_s"
        assert alice_contact.read_inbox_max_id == 10

        alice_chat = await store.read_chat(101)
        assert alice_chat.unread_count == 1  # msg 11 (> read_inbox_max_id 10)
        assert [m.msg_id for m in alice_chat.messages] == [10, 11, 12]
        assert alice_chat.messages[2].origin == "human"  # preserved when backfill passes 'unknown'


async def test_ensure_older_history_lazy_backfill_and_exhaustion_cache(tmp_path: Path) -> None:
    alice = _make_user(101, first_name="Alice")
    blocked_bot = _make_user(303, first_name="Bot", bot=True)
    # 45 total messages in chat 101: msg_ids 1..45
    msgs = [_make_msg(101, mid, out=(mid % 2 == 0), text=f"m{mid}", ts=1000 + mid) for mid in range(1, 46)]

    settings = _settings(tmp_path)
    client = FakeTelethonClient(
        entities={101: alice, 303: blocked_bot},
        messages_by_chat={101: msgs},
    )

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(settings, store, client=client) as adapter:
            # Denylist and non-allowlisted bot raise DenylistedChatError.
            for blocked_id in (777000, 42777, 999_000, -100123, 303):
                with pytest.raises(DenylistedChatError):
                    await adapter.ensure_older_history(blocked_id)

            # Empty DB: fetches 30 latest messages (16..45).
            fetched1 = await adapter.ensure_older_history(101, limit=30)
            assert fetched1 == 30
            assert len(client.get_messages_calls) == 1

            # Subsequent query covered by local SQLite makes zero RPC calls.
            fetched_cached = await adapter.ensure_older_history(101, limit=20)
            assert fetched_cached == 0
            assert len(client.get_messages_calls) == 1

            # Query before_msg_id=16 reaches past local min(16): fetches remaining 1..15 (< 30 -> marks exhausted).
            fetched2 = await adapter.ensure_older_history(101, before_msg_id=16, limit=30)
            assert fetched2 == 15
            assert len(client.get_messages_calls) == 2
            assert client.get_messages_calls[1]["offset_id"] == 16

            # Exhausted chat makes zero RPC calls on further pagination attempts.
            fetched3 = await adapter.ensure_older_history(101, before_msg_id=1, limit=30)
            assert fetched3 == 0
            assert len(client.get_messages_calls) == 2

            # around_msg_id window test on another chat with empty DB.
            bob = _make_user(102, first_name="Bob")
            bob_msgs = [_make_msg(102, mid, text=f"b{mid}", ts=2000 + mid) for mid in range(1, 101)]
            client.entities[102] = bob
            client.messages_by_chat[102] = sorted(bob_msgs, key=lambda m: m.id, reverse=True)

            fetched_around = await adapter.ensure_older_history(102, around_msg_id=50, limit=10)
            assert fetched_around == 30
            last_call = client.get_messages_calls[-1]
            assert last_call["offset_id"] == 50
            assert last_call["add_offset"] == -15
            assert client.send_read_acknowledge_calls == []


async def test_backfill_chat_pagination_pacing_and_origin_preservation(tmp_path: Path) -> None:
    clock = FakeClock()
    alice = _make_user(101, first_name="Alice", username="alice_u")
    blocked_bot = _make_user(303, first_name="Blocked", bot=True)
    allowed_bot = _make_user(202, first_name="Allowed", bot=True)

    # 250 messages -> 3 pages (100, 100, 50) -> 2 inter-page sleeps of 0.3..0.8s.
    msgs_101 = [_make_msg(101, mid, out=(mid % 2 == 0), text=f"hist {mid}", ts=1000 + mid) for mid in range(1, 251)]
    msgs_202 = [_make_msg(202, mid, out=False, text=f"bot {mid}", ts=2000 + mid) for mid in range(1, 6)]

    settings = _settings(tmp_path, allowed_bot_ids=[202])
    client = FakeTelethonClient(
        entities={101: alice, 202: allowed_bot, 303: blocked_bot},
        messages_by_chat={101: msgs_101, 202: msgs_202},
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Old", read_inbox_max_id=180)
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=200,
                sender_id=999_000,
                is_outgoing=True,
                origin="human",
                text="old text",
                timestamp=1200,
                ingested_at=1200,
            )
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.record_daemon_sent(101, 250)

            for bad_id in (777000, 42777, 999_000, 303):
                with pytest.raises(DenylistedChatError):
                    await adapter.backfill_chat(bad_id)

            count_101 = await adapter.backfill_chat(101, limit=2000)
            assert count_101 == 250
            assert len(clock.sleeps) == 2
            assert all(0.3 <= s <= 0.8 for s in clock.sleeps)

            # Allowlisted bot succeeds without sleeping (1 short page).
            count_202 = await adapter.backfill_chat(202, limit=100)
            assert count_202 == 5
            assert len(clock.sleeps) == 2
            assert client.send_read_acknowledge_calls == []

        c101 = await store.get_contact(101)
        assert c101 is not None
        assert c101.display_name == "Alice"
        assert c101.read_inbox_max_id == 180

        chat = await store.read_chat(101, limit=300)
        by_id = {m.msg_id: m for m in chat.messages}
        assert len(by_id) == 250
        assert by_id[200].origin == "human"  # preserved existing 'human'
        assert by_id[250].origin == "daemon"  # matched daemon_sent_msg_ids
        assert by_id[248].origin == "unknown"  # historical outgoing fallback
        assert by_id[249].origin == "peer"  # incoming


def test_metadata_only_media_extraction_and_rendered_text() -> None:
    def _doc(
        mime_type: str, attrs: list[Any], *, size: int | bool = 1024
    ) -> types.MessageMediaDocument:
        return types.MessageMediaDocument(
            document=types.Document(
                id=1,
                access_hash=1,
                file_reference=b"",
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                mime_type=mime_type,
                size=size,
                dc_id=2,
                attributes=attrs,
            )
        )

    voice_type, voice_meta = extract_media_info(
        _doc("audio/ogg", [types.DocumentAttributeAudio(duration=14, voice=True)], size=2048)
    )
    assert voice_type == "voice"
    assert voice_meta is not None
    assert voice_meta.size_bytes == 2048
    assert (
        MessageRecord(
            chat_id=1,
            msg_id=1,
            is_outgoing=False,
            origin="peer",
            text="listen",
            media_type=voice_type,
            media_meta=voice_meta,
            timestamp=1,
            ingested_at=1,
        ).rendered_text()
        == "[voice, 14s] listen"
    )

    vnote_type, vnote_meta = extract_media_info(
        _doc(
            "video/mp4",
            [types.DocumentAttributeVideo(duration=8, w=240, h=240, round_message=True)],
            size=4096,
        )
    )
    assert (vnote_type, vnote_meta.duration_sec if vnote_meta else None) == ("video_note", 8)
    assert vnote_meta is not None and vnote_meta.size_bytes == 4096
    assert (
        MessageRecord(
            chat_id=1,
            msg_id=2,
            is_outgoing=False,
            origin="peer",
            media_type=vnote_type,
            media_meta=vnote_meta,
            timestamp=1,
            ingested_at=1,
        ).rendered_text()
        == "[video_note, 8s]"
    )

    doc_type, doc_meta = extract_media_info(
        _doc("application/pdf", [types.DocumentAttributeFilename(file_name="spec.pdf")], size=8192)
    )
    assert doc_type == "document"
    assert doc_meta is not None and doc_meta.size_bytes == 8192
    assert (
        MessageRecord(
            chat_id=1,
            msg_id=3,
            is_outgoing=False,
            origin="peer",
            media_type=doc_type,
            media_meta=doc_meta,
            timestamp=1,
            ingested_at=1,
        ).rendered_text()
        == "[document, spec.pdf]"
    )

    # Zero-byte document with no other attributes still emits MediaMetadata(size_bytes=0);
    # invalid sizes (negative or bool) are ignored.
    zero_doc_type, zero_doc_meta = extract_media_info(_doc("", [], size=0))
    assert zero_doc_type == "document"
    assert zero_doc_meta == MediaMetadata(size_bytes=0)
    assert extract_media_info(_doc("", [], size=-5)) == ("document", None)
    assert extract_media_info(_doc("", [], size=True)) == ("document", None)

    stk_type, stk_meta = extract_media_info(
        _doc(
            "image/webp",
            [
                types.DocumentAttributeSticker(alt="🔥", stickerset=types.InputStickerSetEmpty()),
                types.DocumentAttributeFilename(file_name="sticker.webp"),
            ],
            size=512,
        )
    )
    assert stk_type == "sticker"
    assert stk_meta is not None and stk_meta.size_bytes == 512
    assert (
        MessageRecord(
            chat_id=1,
            msg_id=4,
            is_outgoing=False,
            origin="peer",
            media_type=stk_type,
            media_meta=stk_meta,
            timestamp=1,
            ingested_at=1,
        ).rendered_text()
        == "[sticker, 🔥]"
    )

    photo_type, photo_meta = extract_media_info(types.MessageMediaPhoto())
    assert (photo_type, photo_meta) == ("photo", None)
    assert (
        MessageRecord(
            chat_id=1,
            msg_id=5,
            is_outgoing=False,
            origin="peer",
            media_type=photo_type,
            media_meta=photo_meta,
            timestamp=1,
            ingested_at=1,
        ).rendered_text()
        == "[photo]"
    )

    # Photo with PhotoSize (scalar .size) and PhotoSizeProgressive (.sizes list)
    photo_scalar_type, photo_scalar_meta = extract_media_info(
        types.MessageMediaPhoto(
            photo=types.Photo(
                id=10,
                access_hash=1,
                file_reference=b"",
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                sizes=[
                    types.PhotoStrippedSize(type="i", bytes=b"\x01\x02"),
                    types.PhotoSize(type="m", w=320, h=240, size=12_345),
                    types.PhotoSize(type="x", w=800, h=600, size=45_678),
                ],
                dc_id=2,
            )
        )
    )
    assert photo_scalar_type == "photo"
    assert photo_scalar_meta == MediaMetadata(size_bytes=45_678)
    assert (
        MessageRecord(
            chat_id=1,
            msg_id=55,
            is_outgoing=False,
            origin="peer",
            media_type=photo_scalar_type,
            media_meta=photo_scalar_meta,
            timestamp=1,
            ingested_at=1,
        ).rendered_text()
        == "[photo]"
    )

    photo_prog_type, photo_prog_meta = extract_media_info(
        types.MessageMediaPhoto(
            photo=types.Photo(
                id=11,
                access_hash=1,
                file_reference=b"",
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                sizes=[
                    types.PhotoStrippedSize(type="i", bytes=b"\x01\x02"),
                    types.PhotoSizeProgressive(
                        type="y", w=1280, h=960, sizes=[2_000, 15_000, 98_765]
                    ),
                ],
                dc_id=2,
            )
        )
    )
    assert photo_prog_type == "photo"
    assert photo_prog_meta == MediaMetadata(size_bytes=98_765)

    # Photo with stripped/empty/invalid sizes -> ("photo", None); 0 is valid
    assert extract_media_info(
        types.MessageMediaPhoto(
            photo=types.Photo(
                id=12,
                access_hash=1,
                file_reference=b"",
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                sizes=[types.PhotoStrippedSize(type="i", bytes=b"\x01")],
                dc_id=2,
            )
        )
    ) == ("photo", None)
    assert extract_media_info(
        types.MessageMediaPhoto(
            photo=types.Photo(
                id=13,
                access_hash=1,
                file_reference=b"",
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                sizes=[types.PhotoSize(type="s", w=1, h=1, size=0)],
                dc_id=2,
            )
        )
    ) == ("photo", MediaMetadata(size_bytes=0))
    assert extract_media_info(
        types.MessageMediaPhoto(
            photo=types.Photo(
                id=14,
                access_hash=1,
                file_reference=b"",
                date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                sizes=[
                    types.PhotoSize(type="s", w=1, h=1, size=-1),
                    types.PhotoSizeProgressive(type="m", w=2, h=2, sizes=[True, -5]),  # type: ignore[list-item]
                ],
                dc_id=2,
            )
        )
    ) == ("photo", None)

    assert extract_media_info(types.MessageMediaWebPage(webpage=types.WebPageEmpty(id=1))) == (
        None,
        None,
    )
    assert extract_media_info(
        types.MessageMediaContact(phone_number="", first_name="A", last_name="", vcard="", user_id=0)
    ) == ("contact", None)
    assert extract_media_info(types.MessageMediaGeo(geo=types.GeoPointEmpty())) == ("location", None)
    assert extract_media_info(
        types.MessageMediaPoll(
            poll=types.Poll(
                id=1,
                question=types.TextWithEntities(text="Q?", entities=[]),
                answers=[],
                hash=0,
            ),
            results=types.PollResults(),
        )
    ) == ("poll", None)
    assert extract_media_info(types.MessageMediaDice(value=6, emoticon="🎲")) == ("media", None)

    audio_type, audio_meta = extract_media_info(
        _doc(
            "audio/mpeg",
            [
                types.DocumentAttributeAudio(duration=180, voice=False),
                types.DocumentAttributeFilename(file_name="track.mp3"),
            ],
            size=3_145_728,
        )
    )
    assert audio_type == "audio"
    assert (
        audio_meta is not None
        and audio_meta.file_name == "track.mp3"
        and audio_meta.duration_sec == 180
        and audio_meta.size_bytes == 3_145_728
    )

    video_type, video_meta = extract_media_info(
        _doc(
            "video/mp4",
            [
                types.DocumentAttributeVideo(duration=25, w=1280, h=720, round_message=False),
                types.DocumentAttributeFilename(file_name="clip.mp4"),
            ],
            size=5_242_880,
        )
    )
    assert video_type == "video"
    assert (
        video_meta is not None
        and video_meta.file_name == "clip.mp4"
        and video_meta.duration_sec == 25
        and video_meta.size_bytes == 5_242_880
    )

    gif_type, gif_meta = extract_media_info(
        _doc(
            "video/mp4",
            [
                types.DocumentAttributeAnimated(),
                types.DocumentAttributeVideo(duration=3, w=320, h=240, round_message=False),
            ],
            size=65_536,
        )
    )
    assert gif_type == "gif"
    assert gif_meta is not None and gif_meta.duration_sec == 3 and gif_meta.size_bytes == 65_536


async def test_flood_wait_backoff_retries_and_third_failure(tmp_path: Path) -> None:
    clock = FakeClock()
    alice = _make_user(101, first_name="Alice")
    settings = _settings(tmp_path)
    client = FakeTelethonClient(
        entities={101: alice},
        messages_by_chat={101: [_make_msg(101, 1, text="ok")]},
    )

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            # 2 FloodWaitErrors succeed on 3rd attempt.
            client.rpc_failures["get_messages"] = [
                errors.FloodWaitError(request=None, capture=4),
                errors.FloodWaitError(request=None, capture=2),
            ]
            fetched = await adapter.ensure_older_history(101, limit=30)
            assert fetched == 1
            assert len(clock.sleeps) == 2
            assert 4.5 <= clock.sleeps[0] <= 6.0
            assert 2.5 <= clock.sleeps[1] <= 4.0

            # 3 consecutive FloodWaitErrors re-raise FloodWaitError after 2 sleeps.
            clock.sleeps.clear()
            client.rpc_failures["get_entity"] = [
                errors.FloodWaitError(request=None, capture=3),
                errors.FloodWaitError(request=None, capture=3),
                errors.FloodWaitError(request=None, capture=3),
            ]
            with pytest.raises(errors.FloodWaitError):
                await adapter.backfill_chat(101, limit=10)
            assert len(clock.sleeps) == 2
            assert all(3.5 <= s <= 5.0 for s in clock.sleeps)


def test_ephemeral_state_typing_lru_and_activity_windows() -> None:
    clock = FakeClock(mono=100.0, wall=1_700_000_000.0)
    state = EphemeralState(
        owner_active_window_sec=300,
        human_takeover_cooldown_sec=1200,
        monotonic_fn=clock.monotonic,
        wall_time_fn=clock.wall_time,
    )

    # Typing 6s TTL + pruning.
    state.mark_typing(101)
    assert state.is_typing(101) is True
    clock.advance(5.9)
    assert state.is_typing(101) is True
    clock.advance(0.1)
    assert state.is_typing(101) is False
    assert 101 not in state.typing_until

    # Bounded 2048 LRU for daemon_sent_msg_ids.
    for mid in range(1, 2050):
        state.record_daemon_sent(101, mid)
    assert len(state.daemon_sent_msg_ids) == 2048
    assert state.is_daemon_sent(101, 1) is False  # oldest evicted
    assert state.is_daemon_sent(101, 2) is True
    assert state.is_daemon_sent(101, 2049) is True

    # Daemon read ack 30s TTL.
    state.record_daemon_read_ack(101, 50)
    assert state.is_daemon_read_ack(101, 50) is True
    assert state.is_daemon_read_ack(101, 49) is True
    assert state.is_daemon_read_ack(101, 51) is False
    clock.advance(30.0)
    assert state.is_daemon_read_ack(101, 50) is False

    # Owner activity & per-chat takeover combining monotonic + persisted timestamps.
    assert state.owner_active_recently is False
    state.record_human_activity(101, wall_ts=1_700_000_030)
    assert state.owner_active_recently is True
    assert state.human_active_in_chat_recently(101) is True
    assert state.last_global_human_activity_at == 1_700_000_030

    clock.advance(300.0)
    assert state.owner_active_recently is False
    assert state.human_active_in_chat_recently(101) is True

    clock.advance(900.0)
    assert state.human_active_in_chat_recently(101) is False
    # Persisted fallback still engages cooldown when monotonic entry is absent/expired.
    assert (
        state.human_active_in_chat_recently(
            202, persisted_last_human_activity_at=int(clock.wall) - 600
        )
        is True
    )
    assert (
        state.human_active_in_chat_recently(
            202, persisted_last_human_activity_at=int(clock.wall) - 1200
        )
        is False
    )


async def test_live_events_origin_tagging_takeover_and_presence(tmp_path: Path) -> None:
    clock = FakeClock(mono=500.0, wall=1_700_001_000.0)
    me = _make_user(
        999_000,
        first_name="Owner",
        is_self=True,
        status=types.UserStatusOffline(was_online=datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)),
    )
    alice = _make_user(
        101,
        first_name="Alice",
        username="alice_live",
        status=types.UserStatusRecently(),
    )
    blocked_bot = _make_user(303, first_name="Bot", bot=True)

    settings = _settings(tmp_path)
    client = FakeTelethonClient(
        me=me,
        entities={101: alice, 303: blocked_bot, 777000: _make_user(777000, first_name="TG")},
    )

    peer_events: list[tuple[int, MessageRecord]] = []
    typing_events: list[tuple[int, bool, float]] = []
    takeover_events: list[tuple[int, str]] = []

    def _sync_peer_cb(cid: int, rec: MessageRecord) -> None:
        peer_events.append((cid, rec))

    def _sync_typing_cb(cid: int, typing: bool, expires_in_sec: float) -> None:
        typing_events.append((cid, typing, expires_in_sec))

    async def _async_takeover_cb(cid: int, reason: str) -> None:
        takeover_events.append((cid, reason))

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice")
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_peer_message(_sync_peer_cb)
            adapter.on_peer_typing(_sync_typing_cb)
            adapter.on_human_takeover(_async_takeover_cb)

            # Typing event sets typing_until, invokes on_peer_typing once, and ignores blocked chats/groups;
            # Cancel clears typing and invokes on_peer_typing(False, 0.0).
            await client.emit_update(types.UpdateUserTyping(user_id=101, action=types.SendMessageTypingAction()))
            await client.emit_update(types.UpdateUserTyping(user_id=777000, action=types.SendMessageTypingAction()))
            await client.emit_update(types.UpdateUserTyping(user_id=303, action=types.SendMessageTypingAction()))
            await client.emit_update(
                types.UpdateChatUserTyping(
                    chat_id=555,
                    from_id=types.PeerUser(101),
                    action=types.SendMessageTypingAction(),
                )
            )
            assert adapter.is_typing(101) is True
            assert adapter.is_typing(777000) is False
            assert adapter.is_typing(303) is False
            assert adapter.is_typing(-555) is False
            assert typing_events == [(101, True, 6.0)]

            await client.emit_update(types.UpdateUserTyping(user_id=101, action=types.SendMessageCancelAction()))
            assert adapter.is_typing(101) is False
            assert typing_events == [(101, True, 6.0), (101, False, 0.0)]

            await client.emit_update(types.UpdateUserTyping(user_id=101, action=types.SendMessageTypingAction()))
            assert adapter.is_typing(101) is True
            assert typing_events == [(101, True, 6.0), (101, False, 0.0), (101, True, 6.0)]

            # Incoming peer message clears typing, stores origin='peer', and invokes callback.
            await client.emit_update(
                types.UpdateNewMessage(
                    message=_make_msg(101, 50, out=False, text="hey there", ts=1_700_001_005),
                    pts=1,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is False
            assert len(peer_events) == 1
            assert peer_events[0][0] == 101
            assert peer_events[0][1].origin == "peer"

            # Denylisted 777000 / non-allowlisted bot / group live messages are dropped completely.
            for bad_msg in (
                _make_msg(777000, 1, out=False, text="OTP 54321", ts=1_700_001_006),
                _make_msg(303, 1, out=False, text="bot msg", ts=1_700_001_006),
                _make_msg(-555, 1, out=False, text="group msg", peer_id=types.PeerChat(555), ts=1_700_001_006),
            ):
                await client.emit_update(types.UpdateNewMessage(message=bad_msg, pts=2, pts_count=1))
            assert len(peer_events) == 1

            # Daemon-sent outgoing message tags origin='daemon' and does NOT trigger takeover.
            adapter.record_daemon_sent(101, 51)
            await client.emit_update(
                types.UpdateNewMessage(
                    message=_make_msg(101, 51, out=True, text="bot reply", ts=1_700_001_010),
                    pts=3,
                    pts_count=1,
                )
            )
            assert takeover_events == []
            assert adapter.owner_active_recently is False

            # Daemon read ack suppresses takeover on matching UpdateReadHistoryInbox while advancing read_inbox_max_id.
            adapter.record_daemon_read_ack(101, 50)
            await client.emit_update(
                types.UpdateReadHistoryInbox(peer=types.PeerUser(101), max_id=50, still_unread_count=0, pts=4, pts_count=1),
            )
            assert takeover_events == []
            c101 = await store.get_contact(101)
            assert c101 is not None and c101.read_inbox_max_id == 50
            assert c101.last_human_message_at is None

            # Group UpdateReadHistoryInbox is ignored.
            await client.emit_update(
                types.UpdateReadHistoryInbox(peer=types.PeerChat(555), max_id=99, still_unread_count=0, pts=4, pts_count=1),
            )
            assert takeover_events == []

            # Manual read receipt triggers human takeover WITHOUT updating last_human_message_at.
            await client.emit_update(
                types.UpdateReadHistoryInbox(peer=types.PeerUser(101), max_id=55, still_unread_count=0, pts=5, pts_count=1),
            )
            assert takeover_events == [(101, "read_receipt")]
            assert adapter.owner_active_recently is True
            assert adapter.human_active_in_chat_recently(101) is True
            c101 = await store.get_contact(101)
            assert c101 is not None
            assert c101.read_inbox_max_id == 55
            assert c101.last_human_activity_at == int(clock.wall)
            assert c101.last_human_message_at is None

            # Manual outgoing edit/message triggers takeover AND updates last_human_message_at.
            clock.advance(5.0)
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(101, 52, out=True, text="manual reply", ts=1_700_001_020),
                    pts=6,
                    pts_count=1,
                )
            )
            assert takeover_events == [(101, "read_receipt"), (101, "outgoing_message")]
            c101 = await store.get_contact(101)
            assert c101 is not None and c101.last_human_message_at == 1_700_001_020

            # Presence updates on UserUpdate (both owner and peer).
            await client.emit_update(
                types.UpdateUserStatus(user_id=999_000, status=types.UserStatusOnline(expires=None)),
            )
            assert adapter.owner_status == "online"

            await client.emit_update(
                types.UpdateUserStatus(
                    user_id=101,
                    status=types.UserStatusOffline(
                        was_online=datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
                    ),
                ),
            )
            assert adapter.get_peer_presence(101) == (
                "offline",
                int(datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc).timestamp()),
            )
            assert map_user_status(types.UserStatusLastWeek()) == ("last_week", None)
            assert map_user_status(types.UserStatusLastMonth()) == ("last_month", None)
            assert map_user_status(types.UserStatusEmpty()) == ("unknown", None)

            # Brand-new contact created automatically on manual outgoing NewMessage.
            client.entities[808] = _make_user(808, first_name="Brand", last_name="New", username="brand_new")
            await client.emit_update(
                types.UpdateNewMessage(
                    message=_make_msg(808, 1, out=True, text="hi brand new", ts=1_700_001_050),
                    pts=7,
                    pts_count=1,
                )
            )
            c808 = await store.get_contact(808)
            assert c808 is not None
            assert c808.display_name == "Brand New"
            assert c808.last_human_activity_at == 1_700_001_050
            assert (808, "outgoing_message") in takeover_events


async def test_allowed_bot_live_events_and_missing_auth_creds(tmp_path: Path) -> None:
    allowed_bot = _make_user(202, first_name="HelperBot", username="helper_bot", bot=True)
    settings = _settings(tmp_path, allowed_bot_ids=[202])
    client = FakeTelethonClient(entities={202: allowed_bot})
    peer_events: list[tuple[int, MessageRecord]] = []

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(settings, store, client=client) as adapter:
            adapter.on_peer_message(lambda cid, rec: peer_events.append((cid, rec)))
            await client.emit_update(types.UpdateUserTyping(user_id=202, action=types.SendMessageTypingAction()))
            assert adapter.is_typing(202) is True
            await client.emit_update(
                types.UpdateNewMessage(
                    message=_make_msg(202, 10, out=False, text="bot ping", ts=1_700_002_000),
                    pts=1,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(202) is False
            assert len(peer_events) == 1
            assert peer_events[0][0] == 202

    no_creds = Settings(_env_file=None, session_path=tmp_path / "none" / "telegram.session")
    with pytest.raises(ValueError, match="TG_API_ID"):
        await run_interactive_auth(no_creds)
    assert not (tmp_path / "none").exists()


async def test_run_interactive_auth_permissions_and_owner_check(tmp_path: Path) -> None:
    session_file = tmp_path / "sec" / "telegram.session"
    sidecar = Path(f"{session_file}-wal")
    session_file.parent.mkdir(parents=True)
    session_file.write_bytes(b"old")
    sidecar.write_bytes(b"wal")
    os.chmod(session_file, 0o644)
    os.chmod(sidecar, 0o644)

    settings = _settings(tmp_path, session_path=session_file, owner_user_id=999_000)
    client = FakeTelethonClient(me=_make_user(999_000, first_name="Owner", username="owner_u", is_self=True))

    uid, uname, dname = await run_interactive_auth(settings, client=client)
    assert (uid, uname, dname) == (999_000, "owner_u", "Owner")
    assert client.started_count == 1
    assert client.disconnected_count == 1
    assert stat.S_IMODE(session_file.parent.stat().st_mode) == 0o700
    assert stat.S_IMODE(session_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(sidecar.stat().st_mode) == 0o600

    # Owner mismatch raises ValueError and still disconnects cleanly.
    bad_settings = _settings(tmp_path, session_path=session_file, owner_user_id=111_111)
    bad_client = FakeTelethonClient(me=_make_user(999_000, first_name="Owner", is_self=True))
    with pytest.raises(ValueError, match="does not match"):
        await run_interactive_auth(bad_settings, client=bad_client)
    assert bad_client.disconnected_count == 1


def test_cli_auth_and_backfill_subcommands(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    session_file = tmp_path / "runtime" / "telegram.session"
    db_file = tmp_path / "runtime" / "messages.db"
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "TG_API_ID=123456",
                "TG_API_HASH=" + ("h" * 32),
                "OWNER_USER_ID=999000",
                f"SESSION_PATH={session_file}",
                f"DB_PATH={db_file}",
                "ALLOWED_BOT_IDS=202",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    me = _make_user(999_000, first_name="Owner", username="owner_u", is_self=True, phone="+15550109988")
    alice = _make_user(101, first_name="Alice", username="alice_cli")
    blocked_bot = _make_user(303, first_name="BlockedBot", bot=True)
    allowed_bot = _make_user(202, first_name="AllowedBot", bot=True)

    fake_client = FakeTelethonClient(
        me=me,
        authorized=True,
        entities={101: alice, 202: allowed_bot, 303: blocked_bot},
        messages_by_chat={
            101: [_make_msg(101, mid, text=f"cli {mid}", ts=5000 + mid) for mid in range(1, 15)],
            202: [_make_msg(202, 1, text="bot hi", ts=6000)],
        },
    )

    def _fake_telegram_client(*args: Any, **kwargs: Any) -> FakeTelethonClient:
        return fake_client

    monkeypatch.setattr("tg_cadence.tg_client.TelegramClient", _fake_telegram_client)

    # 1. `tg-cadence auth` creates 0o600 session without leaking phone or secrets.
    assert main(["--env-file", str(env_file), "auth"]) == 0
    out_auth = capsys.readouterr().out
    assert "999000" in out_auth
    assert "+15550109988" not in out_auth
    assert "hhhh" not in out_auth
    assert stat.S_IMODE(session_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(session_file.parent.stat().st_mode) == 0o700

    # 2. `tg-cadence backfill` indexes chat 101 and allowlisted bot 202.
    assert main(["--env-file", str(env_file), "backfill", "101"]) == 0
    assert "14" in capsys.readouterr().out
    assert fake_client.get_messages_calls[-1]["limit"] == 100

    assert main(["--env-file", str(env_file), "backfill", "202", "--limit", "50"]) == 0
    assert "1" in capsys.readouterr().out
    assert fake_client.get_messages_calls[-1]["limit"] == 50

    # 3. Denylist, non-allowlisted bot, negative group ID, and invalid --limit fail closed.
    for bad_target in ("777000", "42777", "999000", "303", "-100123"):
        assert main(["--env-file", str(env_file), "backfill", bad_target]) == 1
        assert capsys.readouterr().err.strip() != ""

    assert main(["--env-file", str(env_file), "backfill", "101", "--limit", "0"]) == 1
    assert "--limit" in capsys.readouterr().err

    # 4. Unauthorized session fails closed during backfill without interactive start().
    fake_client.authorized = False
    started_before = fake_client.started_count
    assert main(["--env-file", str(env_file), "backfill", "101"]) == 1
    assert "not authorized" in capsys.readouterr().err
    assert fake_client.started_count == started_before

    # 5. Missing session fails closed.
    session_file.unlink()
    assert main(["--env-file", str(env_file), "backfill", "101"]) == 1
    assert "session file not found" in capsys.readouterr().err

    # 6. Secret validation errors in auth/backfill never leak secrets.
    bad_secret = "super-secret-short-value"
    bad_env = tmp_path / "bad.env"
    bad_env.write_text(f"MCP_SECRET={bad_secret}\n", encoding="utf-8")
    for subcmd in (["auth"], ["backfill", "101"]):
        assert main(["--env-file", str(bad_env), *subcmd]) == 1
        err_out = capsys.readouterr().err
        assert bad_secret not in err_out
        assert "32 bytes" in err_out


def test_cli_backfill_enforces_visibility_fuses_in_preflight(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.chdir(tmp_path)
    for var in (
        "TG_API_ID",
        "TG_API_HASH",
        "OWNER_USER_ID",
        "SESSION_PATH",
        "DB_PATH",
        "DENYLISTED_CHAT_IDS",
        "ALLOWED_CHAT_IDS",
        "TG_CADENCE_CONFIG_TOML",
    ):
        monkeypatch.delenv(var, raising=False)

    session_file = tmp_path / "runtime" / "telegram.session"
    session_file.parent.mkdir(parents=True, exist_ok=True)
    session_file.write_text("stub-session", encoding="utf-8")
    os.chmod(session_file, 0o600)
    db_file = tmp_path / "runtime" / "messages.db"
    env_file = tmp_path / "fuses.env"
    env_file.write_text(
        "\n".join(
            [
                "TG_API_ID=123456",
                "TG_API_HASH=" + ("h" * 32),
                "OWNER_USER_ID=999000",
                f"SESSION_PATH={session_file}",
                f"DB_PATH={db_file}",
                "DENYLISTED_CHAT_IDS=501",
                "ALLOWED_CHAT_IDS=101,501",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    me = _make_user(999_000, first_name="Owner", is_self=True)
    alice = _make_user(101, first_name="Alice", username="alice_fuse")
    fake_client = FakeTelethonClient(
        me=me,
        authorized=True,
        entities={101: alice},
        messages_by_chat={101: [_make_msg(101, 1, text="allowed", ts=5001)]},
    )
    client_ctor_calls = 0

    def _spy_telegram_client(*args: Any, **kwargs: Any) -> FakeTelethonClient:
        nonlocal client_ctor_calls
        client_ctor_calls += 1
        return fake_client

    monkeypatch.setattr("tg_cadence.tg_client.TelegramClient", _spy_telegram_client)

    # Configured DENYLISTED_CHAT_IDS (even when also listed in ALLOWED_CHAT_IDS) rejects pre-flight.
    assert main(["--env-file", str(env_file), "backfill", "501"]) == 1
    cap_deny = capsys.readouterr()
    assert cap_deny.out == ""
    assert cap_deny.err.startswith("Error: ")
    assert "denylist" in cap_deny.err
    assert client_ctor_calls == 0
    assert fake_client.connected is False
    assert fake_client.disconnected_count == 0

    # Non-allowed chat outside ALLOWED_CHAT_IDS raises/catches ChatNotAllowedError pre-flight.
    assert main(["--env-file", str(env_file), "backfill", "202"]) == 1
    cap_not_allowed = capsys.readouterr()
    assert cap_not_allowed.out == ""
    assert cap_not_allowed.err.startswith("Error: ")
    assert "ALLOWED_CHAT_IDS" in cap_not_allowed.err
    assert client_ctor_calls == 0
    assert fake_client.connected is False
    assert fake_client.disconnected_count == 0

    # Allowed non-denylisted chat proceeds to Telethon backfill.
    assert main(["--env-file", str(env_file), "backfill", "101"]) == 0
    cap_ok = capsys.readouterr()
    assert cap_ok.err == ""
    assert "Backfilled 1 message(s) for chat_id=101." in cap_ok.out
    assert client_ctor_calls == 1
    assert fake_client.disconnected_count == 1
    assert fake_client.get_messages_calls[-1]["chat_id"] == 101


async def test_message_edited_diffing_daemon_preservation_and_on_screen_wake_gate(
    tmp_path: Path,
) -> None:
    base_wall = 1_700_000_000.0
    clock = FakeClock(mono=100.0, wall=base_wall)
    me = _make_user(999_000, first_name="Owner", is_self=True)
    alice = _make_user(101, first_name="Alice", username="alice_edit")
    settings = _settings(
        tmp_path,
        edit_wake_max_age_sec=900,
        edit_wake_max_depth=8,
    )
    client = FakeTelethonClient(me=me, entities={101: alice})

    new_peer_events: list[tuple[int, MessageRecord]] = []
    edited_peer_events: list[tuple[int, MessageRecord, str | None]] = []
    takeover_events: list[tuple[int, str]] = []

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=int(base_wall))
        # Seed pre-existing messages:
        # - msg 10: daemon outgoing message (simulates pre-restart message NOT in LRU)
        # - msg 11: human outgoing message
        # - msg 20: peer message sent at t = base_wall - 1000 (too old for 900s gate, depth 0 after newer check)
        # - msg 30: peer message sent at t = base_wall - 1 (fresh, but will have 9 newer messages after it)
        # - msg 40..48: 9 newer peer messages (so msg 30 has depth 9, msg 40 has depth 8 == max_depth)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=10,
                    sender_id=999_000,
                    is_outgoing=True,
                    origin="daemon",
                    text="Check https://example.com",
                    timestamp=int(base_wall) - 50,
                    ingested_at=int(base_wall) - 50,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=11,
                    sender_id=999_000,
                    is_outgoing=True,
                    origin="human",
                    text="Human https://example.com",
                    timestamp=int(base_wall) - 40,
                    ingested_at=int(base_wall) - 40,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=20,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="old peer text",
                    timestamp=int(base_wall) - 901,
                    ingested_at=int(base_wall) - 901,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=30,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="buried peer text",
                    timestamp=int(base_wall) - 1,
                    ingested_at=int(base_wall) - 1,
                ),
                *[
                    MessageRecord(
                        chat_id=101,
                        msg_id=40 + i,
                        sender_id=101,
                        is_outgoing=False,
                        origin="peer",
                        text=f"recent {i}",
                        timestamp=int(base_wall) - (900 if i == 0 else 1),
                        ingested_at=int(base_wall) - 1,
                    )
                    for i in range(9)
                ],
            ]
        )

        # Fresh adapter instance: daemon_sent_msg_ids LRU is empty (simulates daemon restart).
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_peer_message(lambda cid, rec: new_peer_events.append((cid, rec)))
            adapter.on_peer_message_edited(
                lambda cid, rec, prev: edited_peer_events.append((cid, rec, prev))
            )
            adapter.on_human_takeover(lambda cid, reason: takeover_events.append((cid, reason)))

            # 1. No-op peer link-preview hydration on msg 48 (text & media_type unchanged):
            # must NOT clear typing, must NOT fire callbacks, and must persist edited_at.
            adapter.ephemeral.mark_typing(101)
            webpage = types.MessageMediaWebPage(webpage=types.WebPageEmpty(id=1))
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        48,
                        out=False,
                        text="recent 8",
                        media=webpage,
                        ts=int(base_wall) - 1,
                        edit_date=int(base_wall),
                    ),
                    pts=1,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is True
            assert new_peer_events == []
            assert edited_peer_events == []
            assert takeover_events == []
            m48 = await store.get_message(101, 48)
            assert m48 is not None and m48.edited_at == int(base_wall)

            # 2. Outgoing origin='daemon' link-preview hydration after restart (empty LRU):
            # preserves origin='daemon' and never triggers false human takeover.
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        10,
                        out=True,
                        text="Check https://example.com",
                        media=webpage,
                        ts=int(base_wall) - 50,
                        edit_date=int(base_wall),
                    ),
                    pts=2,
                    pts_count=1,
                )
            )
            # Also no-op human outgoing edit (link preview) does not trigger takeover.
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        11,
                        out=True,
                        text="Human https://example.com",
                        media=webpage,
                        ts=int(base_wall) - 40,
                        edit_date=int(base_wall),
                    ),
                    pts=3,
                    pts_count=1,
                )
            )
            assert takeover_events == []
            m10 = await store.get_message(101, 10)
            assert m10 is not None and m10.origin == "daemon" and m10.edited_at == int(base_wall)

            # 3. Depth > max_depth (msg 30 has 9 newer messages, age 1s):
            # mirrored to SQLite + FTS5 silently, typing preserved, no wake callback.
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        30,
                        out=False,
                        text="buried updated text",
                        ts=int(base_wall) - 1,
                        edit_date=int(base_wall),
                    ),
                    pts=4,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is True
            assert edited_peer_events == []
            m30 = await store.get_message(101, 30)
            assert m30 is not None and m30.text == "buried updated text" and m30.edited_at == int(base_wall)
            assert [m.msg_id for m in (await store.search_chat_history(101, "buried updated")).matches] == [30]

            # 4. Age > max_age (msg 20 has age 901s even if depth were small; move to msg 20 with depth>8 or test fresh chat):
            await store.upsert_contact(102, display_name="Bob", now=int(base_wall))
            await store.upsert_message(
                MessageRecord(
                    chat_id=102,
                    msg_id=1,
                    sender_id=102,
                    is_outgoing=False,
                    origin="peer",
                    text="bob old",
                    timestamp=int(base_wall) - 901,
                    ingested_at=int(base_wall) - 901,
                )
            )
            client.entities[102] = _make_user(102, first_name="Bob")
            adapter.ephemeral.mark_typing(102)
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        102,
                        1,
                        out=False,
                        text="bob old edited",
                        ts=int(base_wall) - 901,
                        edit_date=int(base_wall),
                    ),
                    pts=5,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(102) is True
            assert edited_peer_events == []
            m_bob = await store.get_message(102, 1)
            assert m_bob is not None and m_bob.text == "bob old edited" and m_bob.edited_at == int(base_wall)
            assert [m.msg_id for m in (await store.search_chat_history(102, "bob old edited")).matches] == [1]

            # 5. On-screen boundary pass: msg 40 has age == 900s (== max_age) AND depth == 8 (== max_depth):
            # clears typing, mirrors to SQLite, fires on_peer_message_edited with previous_text="recent 0".
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        40,
                        out=False,
                        text="recent 0 corrected",
                        ts=int(base_wall) - 900,
                        edit_date=int(base_wall),
                    ),
                    pts=6,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is False
            assert new_peer_events == []
            assert len(edited_peer_events) == 1
            ev_cid, ev_rec, ev_prev = edited_peer_events[0]
            assert ev_cid == 101
            assert ev_rec.msg_id == 40
            assert ev_rec.text == "recent 0 corrected"
            assert ev_rec.edited_at == int(base_wall)
            assert ev_prev == "recent 0"


async def test_message_edited_media_meta_diffing_and_noop_filter(tmp_path: Path) -> None:
    base_wall = 1_700_000_000.0
    clock = FakeClock(mono=100.0, wall=base_wall)
    me = _make_user(999_000, first_name="Owner", is_self=True)
    alice = _make_user(101, first_name="Alice", username="alice_media")
    settings = _settings(
        tmp_path,
        edit_wake_max_age_sec=900,
        edit_wake_max_depth=8,
    )
    client = FakeTelethonClient(me=me, entities={101: alice})

    def _doc_media(
        file_name: str, mime_type: str = "application/pdf", size: int = 1024
    ) -> types.MessageMediaDocument:
        return types.MessageMediaDocument(
            document=types.Document(
                id=1,
                access_hash=2,
                file_reference=b"",
                date=datetime.fromtimestamp(int(base_wall), tz=timezone.utc),
                mime_type=mime_type,
                size=size,
                dc_id=2,
                attributes=[types.DocumentAttributeFilename(file_name=file_name)],
            )
        )

    def _voice_media(duration_sec: int) -> types.MessageMediaDocument:
        return types.MessageMediaDocument(
            document=types.Document(
                id=2,
                access_hash=3,
                file_reference=b"",
                date=datetime.fromtimestamp(int(base_wall), tz=timezone.utc),
                mime_type="audio/ogg",
                size=512,
                dc_id=2,
                attributes=[types.DocumentAttributeAudio(duration=duration_sec, voice=True)],
            )
        )

    edited_peer_events: list[tuple[int, MessageRecord, str | None]] = []
    takeover_events: list[tuple[int, str]] = []

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=int(base_wall))
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=10,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="see attached",
                    media_type="document",
                    media_meta=MediaMetadata(
                        file_name="v1.pdf", mime_type="application/pdf", size_bytes=1024
                    ),
                    timestamp=int(base_wall) - 10,
                    ingested_at=int(base_wall) - 10,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=11,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text=None,
                    media_type="voice",
                    media_meta=MediaMetadata(
                        duration_sec=5, mime_type="audio/ogg", size_bytes=512
                    ),
                    timestamp=int(base_wall) - 5,
                    ingested_at=int(base_wall) - 5,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=12,
                    sender_id=999_000,
                    is_outgoing=True,
                    origin="human",
                    text="my doc",
                    media_type="document",
                    media_meta=MediaMetadata(
                        file_name="draft.pdf", mime_type="application/pdf", size_bytes=1024
                    ),
                    timestamp=int(base_wall) - 4,
                    ingested_at=int(base_wall) - 4,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=13,
                    sender_id=999_000,
                    is_outgoing=True,
                    origin="daemon",
                    text="daemon doc",
                    media_type="document",
                    media_meta=MediaMetadata(
                        file_name="bot.pdf", mime_type="application/pdf", size_bytes=1024
                    ),
                    timestamp=int(base_wall) - 3,
                    ingested_at=int(base_wall) - 3,
                ),
            ]
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_peer_message_edited(
                lambda cid, rec, prev: edited_peer_events.append((cid, rec, prev))
            )
            adapter.on_human_takeover(lambda cid, reason: takeover_events.append((cid, reason)))

            # 1. Unchanged text, media_type, and media_meta on peer media edit -> silent no-op.
            adapter.ephemeral.mark_typing(101)
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        10,
                        out=False,
                        text="see attached",
                        media=_doc_media("v1.pdf"),
                        ts=int(base_wall) - 10,
                        edit_date=int(base_wall) - 2,
                    ),
                    pts=1,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is True
            assert edited_peer_events == []
            assert takeover_events == []
            m10_noop = await store.get_message(101, 10)
            assert m10_noop is not None and m10_noop.edited_at == int(base_wall) - 2

            # 2. Unchanged text, media_type, and media_meta on outgoing daemon media -> silent no-op,
            # preserving origin='daemon' without false takeover.
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        13,
                        out=True,
                        text="daemon doc",
                        media=_doc_media("bot.pdf"),
                        ts=int(base_wall) - 3,
                        edit_date=int(base_wall) - 1,
                    ),
                    pts=2,
                    pts_count=1,
                )
            )
            assert takeover_events == []
            m13_noop = await store.get_message(101, 13)
            assert m13_noop is not None and m13_noop.origin == "daemon"

            # 3. Same media_type ("document") and unchanged text, but changed media_meta (file_name):
            # persists updated media_meta, clears typing, and fires on_peer_message_edited.
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        10,
                        out=False,
                        text="see attached",
                        media=_doc_media("v2.pdf"),
                        ts=int(base_wall) - 10,
                        edit_date=int(base_wall),
                    ),
                    pts=3,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is False
            assert len(edited_peer_events) == 1
            ev_cid, ev_rec, ev_prev = edited_peer_events[0]
            assert ev_cid == 101
            assert ev_rec.msg_id == 10
            assert ev_rec.media_type == "document"
            assert ev_rec.media_meta == MediaMetadata(
                file_name="v2.pdf", mime_type="application/pdf", size_bytes=1024
            )
            assert ev_prev == "see attached"
            m10_updated = await store.get_message(101, 10)
            assert m10_updated is not None
            assert m10_updated.media_meta == MediaMetadata(
                file_name="v2.pdf", mime_type="application/pdf", size_bytes=1024
            )
            assert m10_updated.edited_at == int(base_wall)

            # 4. Same file_name/mime_type/text on msg 10, but changed size_bytes only:
            # persists updated size_bytes, clears typing, and fires on_peer_message_edited.
            adapter.ephemeral.mark_typing(101)
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        10,
                        out=False,
                        text="see attached",
                        media=_doc_media("v2.pdf", size=2048),
                        ts=int(base_wall) - 10,
                        edit_date=int(base_wall) + 1,
                    ),
                    pts=4,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is False
            assert len(edited_peer_events) == 2
            assert edited_peer_events[1][1].media_meta == MediaMetadata(
                file_name="v2.pdf", mime_type="application/pdf", size_bytes=2048
            )
            m10_resized = await store.get_message(101, 10)
            assert m10_resized is not None and m10_resized.media_meta == MediaMetadata(
                file_name="v2.pdf", mime_type="application/pdf", size_bytes=2048
            )

            # 5. Same media_type ("voice") with text=None and changed duration_sec:
            # fires on_peer_message_edited within wake gate.
            adapter.ephemeral.mark_typing(101)
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        11,
                        out=False,
                        text="",
                        media=_voice_media(12),
                        ts=int(base_wall) - 5,
                        edit_date=int(base_wall),
                    ),
                    pts=5,
                    pts_count=1,
                )
            )
            assert adapter.is_typing(101) is False
            assert len(edited_peer_events) == 3
            assert edited_peer_events[2][1].msg_id == 11
            assert edited_peer_events[2][1].media_meta == MediaMetadata(
                duration_sec=12, mime_type="audio/ogg", size_bytes=512
            )
            m11_updated = await store.get_message(101, 11)
            assert m11_updated is not None and m11_updated.media_meta == MediaMetadata(
                duration_sec=12, mime_type="audio/ogg", size_bytes=512
            )

            # 6. Owner manually edits an outgoing attachment's media_meta without changing text:
            # treated as a real content edit triggering human takeover.
            await client.emit_update(
                types.UpdateEditMessage(
                    message=_make_msg(
                        101,
                        12,
                        out=True,
                        text="my doc",
                        media=_doc_media("final.pdf"),
                        ts=int(base_wall) - 4,
                        edit_date=int(base_wall),
                    ),
                    pts=6,
                    pts_count=1,
                )
            )
            assert takeover_events == [(101, "outgoing_message")]
            m12_updated = await store.get_message(101, 12)
            assert m12_updated is not None and m12_updated.media_meta == MediaMetadata(
                file_name="final.pdf", mime_type="application/pdf", size_bytes=1024
            )


async def test_inbound_reactions_extraction_backfill_and_raw_updates_with_denylist(
    tmp_path: Path,
) -> None:
    # 1. Pure extract_reactions handles standard emoji, chosen_order=0, custom emoji, and skips invalid entries.
    raw = types.MessageReactions(
        results=[
            types.ReactionCount(reaction=types.ReactionEmoji(emoticon="👍"), count=2, chosen_order=0),
            types.ReactionCount(reaction=types.ReactionEmoji(emoticon="🔥"), count=1, chosen_order=None),
            types.ReactionCount(
                reaction=types.ReactionCustomEmoji(document_id=543210987),
                count=3,
                chosen_order=1,
            ),
            SimpleNamespace(reaction=types.ReactionPaid(), count=1, chosen_order=None),
            SimpleNamespace(reaction=types.ReactionEmoji(emoticon=""), count=1, chosen_order=None),
            SimpleNamespace(reaction=types.ReactionEmoji(emoticon="❤️"), count=0, chosen_order=None),
        ]
    )
    assert extract_reactions(raw) == [
        MessageReaction(emoji="👍", count=2, chosen=True),
        MessageReaction(emoji="🔥", count=1, chosen=False),
        MessageReaction(emoji="custom:543210987", count=3, chosen=True),
    ]
    assert extract_reactions(None) == []

    # 2. Startup sync / backfill + live UpdateMessageReactions mirroring + denylist enforcement.
    clock = FakeClock()
    settings = _settings(tmp_path)
    me = _make_user(999_000, first_name="Owner", is_self=True)
    alice = _make_user(101, first_name="Alice", username="alice_r")
    bot_user = _make_user(555_001, first_name="BlockedBot", bot=True)

    startup_reactions = types.MessageReactions(
        results=[
            types.ReactionCount(reaction=types.ReactionEmoji(emoticon="❤️"), count=1, chosen_order=0)
        ]
    )
    client = FakeTelethonClient(
        me=me,
        dialogs=[_make_dialog(alice)],
        entities={
            101: alice,
            555_001: bot_user,
        },
        messages_by_chat={
            101: [
                _make_msg(101, 10, out=False, text="hello", reactions=startup_reactions),
            ]
        },
    )

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            await adapter.sync_startup_dialogs()
            m10 = await store.get_message(101, 10)
            assert m10 is not None
            assert m10.reactions == [MessageReaction(emoji="❤️", count=1, chosen=True)]

            # Live UpdateMessageReactions updates reactions without clobbering message text.
            await client.emit(
                events.Raw,
                types.UpdateMessageReactions(
                    peer=types.PeerUser(101),
                    msg_id=10,
                    reactions=types.MessageReactions(
                        results=[
                            types.ReactionCount(
                                reaction=types.ReactionEmoji(emoticon="😂"),
                                count=1,
                                chosen_order=None,
                            ),
                            types.ReactionCount(
                                reaction=types.ReactionCustomEmoji(document_id=987654),
                                count=1,
                                chosen_order=0,
                            ),
                        ]
                    ),
                ),
            )
            m10_updated = await store.get_message(101, 10)
            assert m10_updated is not None
            assert m10_updated.text == "hello"
            assert m10_updated.reactions == [
                MessageReaction(emoji="😂", count=1, chosen=False),
                MessageReaction(emoji="custom:987654", count=1, chosen=True),
            ]

            # Empty UpdateMessageReactions clears reactions.
            await client.emit(
                events.Raw,
                types.UpdateMessageReactions(
                    peer=types.PeerUser(101),
                    msg_id=10,
                    reactions=types.MessageReactions(results=[]),
                ),
            )
            m10_cleared = await store.get_message(101, 10)
            assert m10_cleared is not None and m10_cleared.reactions == []

            # Denylist & non-private chats are strictly ignored without raising or writing.
            for blocked_peer in (
                types.PeerUser(777000),
                types.PeerUser(42777),
                types.PeerUser(999_000),  # Saved Messages
                types.PeerUser(555_001),  # non-allowlisted bot
                types.PeerChat(300),
                types.PeerChannel(400),
            ):
                await client.emit(
                    events.Raw,
                    types.UpdateMessageReactions(
                        peer=blocked_peer,
                        msg_id=10,
                        reactions=types.MessageReactions(
                            results=[
                                types.ReactionCount(
                                    reaction=types.ReactionEmoji(emoticon="👍"),
                                    count=1,
                                    chosen_order=None,
                                )
                            ]
                        ),
                    ),
                )
            # No spurious writes happened for blocked peers (101 remains cleared).
            m10_still = await store.get_message(101, 10)
            assert m10_still is not None and m10_still.reactions == []


async def test_adr0006_adapter_static_visibility_fuses_and_last_human_message_at(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    settings = Settings(
        _env_file=None,
        db_path=tmp_path / "adapter_fuses.db",
        session_path=tmp_path / "tg.session",
        owner_user_id=999_000,
        denylisted_chat_ids=[501],
        allowed_chat_ids=[101, 501],  # 501 is in both; denylist must win.
    )
    (tmp_path / "tg.session").write_text("stub", encoding="utf-8")

    alice = _make_user(101, first_name="Alice", username="alice")
    bob = _make_user(202, first_name="Bob", username="bob")
    denied_peer = _make_user(501, first_name="Denied", username="denied")

    client = FakeTelethonClient(
        me=_make_user(999_000, first_name="Owner"),
        dialogs=[
            SimpleNamespace(id=101, entity=alice, is_user=True, is_group=False, is_channel=False),
            SimpleNamespace(id=202, entity=bob, is_user=True, is_group=False, is_channel=False),
            SimpleNamespace(id=501, entity=denied_peer, is_user=True, is_group=False, is_channel=False),
        ],
        entities={101: alice, 202: bob, 501: denied_peer},
        messages_by_chat={
            101: [_make_msg(101, 1, text="allowed hello", ts=int(clock.wall_time()) - 10)],
            202: [_make_msg(202, 1, text="outside allowed", ts=int(clock.wall_time()) - 10)],
            501: [_make_msg(501, 1, text="denylisted", ts=int(clock.wall_time()) - 10)],
        },
    )

    peer_events: list[int] = []
    typing_events: list[int] = []
    takeover_events: list[tuple[int, str]] = []

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_peer_message(lambda cid, _msg: peer_events.append(cid))
            adapter.on_peer_typing(lambda cid, _t, _e: typing_events.append(cid))
            adapter.on_human_takeover(lambda cid, reason: takeover_events.append((cid, reason)))

            # Startup sync ingests ONLY 101 (skips 202 and 501).
            synced = await adapter.sync_startup_dialogs()
            assert synced == 1
            assert [c.chat_id for c in await store.list_contacts()] == [101]

            # Explicit/lazy backfill raise DenylistedChatError for 501 and ChatNotAllowedError for 202.
            with pytest.raises(DenylistedChatError):
                await adapter.ensure_older_history(501, limit=10)
            with pytest.raises(ChatNotAllowedError):
                await adapter.ensure_older_history(202, limit=10)
            with pytest.raises(DenylistedChatError):
                await adapter.backfill_chat(501, limit=10)
            with pytest.raises(ChatNotAllowedError):
                await adapter.backfill_chat(202, limit=10)

            # Media download enforces denylisted_chat vs chat_not_allowed.
            with pytest.raises(MediaDownloadError) as exc_deny:
                await adapter.download_message_media(501, 1)
            assert exc_deny.value.reason == "denylisted_chat"
            with pytest.raises(MediaDownloadError) as exc_not_allowed:
                await adapter.download_message_media(202, 1)
            assert exc_not_allowed.value.reason == "chat_not_allowed"

            # Live messages, typing, read receipts, and presence for 202/501 are ignored.
            for hidden_id in (202, 501):
                await client.emit(
                    events.NewMessage,
                    SimpleNamespace(
                        is_private=True,
                        chat_id=hidden_id,
                        message=_make_msg(hidden_id, 50, out=False, text="hidden"),
                    ),
                )
                await client.emit(
                    events.Raw,
                    types.UpdateUserTyping(user_id=hidden_id, action=types.SendMessageTypingAction()),
                )
                await client.emit(
                    events.Raw,
                    types.UpdateReadHistoryInbox(
                        peer=types.PeerUser(hidden_id),
                        max_id=50,
                        still_unread_count=0,
                        pts=1,
                        pts_count=1,
                    ),
                )
                await client.emit(
                    events.UserUpdate,
                    SimpleNamespace(
                        chat_id=hidden_id,
                        user_id=hidden_id,
                        status=types.UserStatusOnline(expires=int(clock.wall_time()) + 60),
                    ),
                )
                assert adapter.is_typing(hidden_id) is False
                assert adapter.get_peer_presence(hidden_id) == ("unknown", None)

            assert peer_events == []
            assert typing_events == []
            assert takeover_events == []

            # Read receipt on 101 updates last_human_activity_at, NEVER last_human_message_at.
            await clock.sleep(10)
            read_ts = int(clock.wall_time())
            await client.emit(
                events.Raw,
                types.UpdateReadHistoryInbox(
                    peer=types.PeerUser(101),
                    max_id=1,
                    still_unread_count=0,
                    pts=2,
                    pts_count=1,
                ),
            )
            c101_after_read = await store.get_contact(101)
            assert c101_after_read is not None
            assert c101_after_read.last_human_activity_at == read_ts
            assert c101_after_read.last_human_message_at is None

            # Manual outgoing owner message on 101 updates BOTH last_human_activity_at and last_human_message_at.
            await clock.sleep(15)
            msg_ts = int(clock.wall_time())
            await client.emit(
                events.NewMessage,
                SimpleNamespace(
                    is_private=True,
                    chat_id=101,
                    message=_make_msg(101, 99, out=True, text="manual reply", ts=msg_ts),
                ),
            )
            c101_after_msg = await store.get_contact(101)
            assert c101_after_msg is not None
            assert c101_after_msg.last_human_activity_at == msg_ts
            assert c101_after_msg.last_human_message_at == msg_ts


async def test_v15_send_human_message_echo_suppression_and_mark_read(tmp_path: Path) -> None:
    """Verify TelegramAdapter.send_human_message echo suppression, mark_read, and cooldown modes."""
    clock = FakeClock(mono=2000.0, wall=1_795_975_000.0)
    me = _make_user(999_000, first_name="Owner", is_self=True)
    alice = _make_user(101, first_name="Alice", username="alice_human")
    bob = _make_user(102, first_name="Bob", username="bob_human")

    class _SendHumanFakeClient(FakeTelethonClient):
        def __init__(self) -> None:
            super().__init__(me=me, entities={101: alice, 102: bob})
            self.sent_calls: list[dict[str, Any]] = []
            self.read_acks: list[tuple[int, int]] = []
            self.next_msg_id = 400
            self.echo_during_send_chat_ids: set[int] = set()

        async def send_read_acknowledge(self, chat_id: int, max_id: int = 0) -> None:
            self.read_acks.append((chat_id, max_id))

        async def send_message(
            self,
            chat_id: int,
            text: str,
            *,
            reply_to: int | None = None,
        ) -> types.Message:
            self.next_msg_id += 1
            msg_id = self.next_msg_id
            self.sent_calls.append({"chat_id": chat_id, "text": text, "reply_to": reply_to, "msg_id": msg_id})
            msg = _make_msg(
                chat_id,
                msg_id,
                out=True,
                text=text,
                ts=int(clock.wall_time()),
                reply_to_msg_id=reply_to,
            )
            if chat_id in self.echo_during_send_chat_ids:
                await self.emit(
                    events.NewMessage,
                    SimpleNamespace(is_private=True, chat_id=chat_id, message=msg),
                )
            return msg

    client = _SendHumanFakeClient()
    takeover_events: list[tuple[int, str]] = []
    settings = _settings(tmp_path, owner_user_id=999_000)

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", read_inbox_max_id=10, now=int(clock.wall_time()))
        await store.upsert_contact(102, display_name="Bob", read_inbox_max_id=0, now=int(clock.wall_time()))
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=15,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="unread msg",
                timestamp=int(clock.wall_time()) - 5,
                ingested_at=int(clock.wall_time()) - 5,
            )
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_human_takeover(lambda cid, reason: takeover_events.append((cid, reason)))

            # 1. suppress_takeover_cooldown=True with mark_read=True sends ack & msg without takeover.
            sent1 = await adapter.send_human_message(
                101,
                "manual dashboard msg",
                reply_to_msg_id=15,
                mark_read=True,
                suppress_takeover_cooldown=True,
            )
            assert sent1.msg_id == 401
            assert sent1.origin == "human"
            assert sent1.is_outgoing is True
            assert client.read_acks == [(101, 15)]
            assert takeover_events == []
            assert adapter.human_active_in_chat_recently(101) is False
            assert adapter.owner_active_recently is False

            # Simulate MTProto read-receipt and outgoing-message echoes (plus link-preview edit echo).
            await client.emit(
                events.Raw,
                types.UpdateReadHistoryInbox(
                    peer=types.PeerUser(101),
                    max_id=15,
                    still_unread_count=0,
                    pts=1,
                    pts_count=1,
                ),
            )
            echo_msg = _make_msg(
                101,
                401,
                out=True,
                text="manual dashboard msg",
                ts=sent1.timestamp,
                reply_to_msg_id=15,
            )
            await client.emit(
                events.NewMessage,
                SimpleNamespace(is_private=True, chat_id=101, message=echo_msg),
            )
            await client.emit(
                events.MessageEdited,
                SimpleNamespace(
                    is_private=True,
                    chat_id=101,
                    message=_make_msg(
                        101,
                        401,
                        out=True,
                        text="manual dashboard msg",
                        ts=sent1.timestamp,
                        media=types.MessageMediaWebPage(webpage=types.WebPageEmpty(id=1)),
                    ),
                ),
            )
            assert takeover_events == []
            assert adapter.human_active_in_chat_recently(101) is False
            c101 = await store.get_contact(101)
            assert c101 is not None
            assert c101.read_inbox_max_id == 15
            assert c101.last_human_activity_at is None
            assert c101.last_human_message_at == sent1.timestamp

            # 2. Race guard: echo arriving DURING client.send_message RPC is also suppressed.
            clock.advance(5.0)
            client.echo_during_send_chat_ids.add(101)
            sent_race = await adapter.send_human_message(
                101,
                "in-flight echo msg",
                mark_read=False,
                suppress_takeover_cooldown=True,
            )
            assert sent_race.msg_id == 402
            assert takeover_events == []
            assert adapter.human_active_in_chat_recently(101) is False
            c101_race = await store.get_contact(101)
            assert c101_race is not None
            assert c101_race.last_human_activity_at is None
            assert c101_race.last_human_message_at == sent_race.timestamp

            # 3. Genuine non-Dashboard manual outgoing message in same chat DOES trigger takeover.
            clock.advance(5.0)
            manual_phone_ts = int(clock.wall_time())
            await client.emit(
                events.NewMessage,
                SimpleNamespace(
                    is_private=True,
                    chat_id=101,
                    message=_make_msg(101, 499, out=True, text="from phone", ts=manual_phone_ts),
                ),
            )
            assert takeover_events == [(101, "outgoing_message")]
            assert adapter.human_active_in_chat_recently(101) is True

            # 4. suppress_takeover_cooldown=False DOES apply normal cooldown and invoke takeover callback.
            clock.advance(5.0)
            sent2 = await adapter.send_human_message(
                102,
                "explicit cooldown send",
                mark_read=False,
                suppress_takeover_cooldown=False,
            )
            assert sent2.msg_id == 403
            assert takeover_events == [(101, "outgoing_message"), (102, "outgoing_message")]
            assert adapter.human_active_in_chat_recently(102) is True
            c102 = await store.get_contact(102)
            assert c102 is not None
            assert c102.last_human_activity_at == sent2.timestamp
            assert c102.last_human_message_at == sent2.timestamp


async def test_v16_update_draft_message_takeover_signal_and_5s_fuse(tmp_path: Path) -> None:
    clock = FakeClock(mono=500.0, wall=1_795_900_000.0)
    alice = types.User(id=101, first_name="Alice")
    client = FakeTelethonClient(entities={101: alice})
    takeover_events: list[tuple[int, str]] = []
    settings = _settings(
        tmp_path,
        owner_user_id=999_000,
        denylisted_chat_ids=[555],
    )
    assert settings.human_takeover_cooldown_sec == 5

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=int(clock.wall_time()))
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_human_takeover(lambda cid, reason: takeover_events.append((cid, reason)))

            # 1. Empty or blank drafts MUST NOT emit "draft" or activate fuse.
            await client.emit(
                events.Raw,
                types.UpdateDraftMessage(peer=types.PeerUser(101), draft=types.DraftMessageEmpty()),
            )
            await client.emit(
                events.Raw,
                types.UpdateDraftMessage(
                    peer=types.PeerUser(101),
                    draft=types.DraftMessage(message="   \n\t ", date=None),
                ),
            )
            assert takeover_events == []
            assert adapter.human_active_in_chat_recently(101) is False
            assert adapter.human_takeover_until(101) is None

            # 2. Denylisted and non-private peers MUST NOT emit "draft".
            await client.emit(
                events.Raw,
                types.UpdateDraftMessage(
                    peer=types.PeerUser(555),
                    draft=types.DraftMessage(message="secret", date=None),
                ),
            )
            await client.emit(
                events.Raw,
                types.UpdateDraftMessage(
                    peer=types.PeerChannel(channel_id=101),
                    draft=types.DraftMessage(message="group draft", date=None),
                ),
            )
            assert takeover_events == []

            # 3. Non-empty private draft fires "draft", activates 5s fuse, and sets human_takeover_until.
            draft_ts = int(clock.wall_time())
            await client.emit(
                events.Raw,
                types.UpdateDraftMessage(
                    peer=types.PeerUser(101),
                    draft=types.DraftMessage(message="typing a manual reply", date=None),
                ),
            )
            assert takeover_events == [(101, "draft")]
            assert adapter.human_active_in_chat_recently(101) is True
            assert adapter.human_takeover_until(101) == draft_ts + 5
            c101 = await store.get_contact(101)
            assert c101 is not None
            assert c101.last_human_activity_at == draft_ts
            assert c101.last_human_message_at is None

            # 4. Fuse expires after 5s; clearing draft afterwards does NOT re-trigger.
            clock.advance(5.0)
            assert adapter.human_active_in_chat_recently(101) is False
            assert adapter.human_takeover_until(101) is None
            await client.emit(
                events.Raw,
                types.UpdateDraftMessage(peer=types.PeerUser(101), draft=types.DraftMessageEmpty()),
            )
            assert takeover_events == [(101, "draft")]
            assert adapter.human_active_in_chat_recently(101) is False


async def test_v18_sticker_ingestion_deterministic_ids_and_cached_set_resolution(
    tmp_path: Path,
) -> None:
    from telethon.tl.functions.messages import GetStickerSetRequest

    def _make_sticker_msg(
        chat_id: int,
        msg_id: int,
        *,
        doc_id: int,
        access_hash: int,
        file_ref: bytes,
        mime_type: str,
        emoji: str,
        stickerset: Any,
        file_name: str | None = None,
        animated_attr: bool = False,
        out: bool = False,
        ts: int = 1_700_000_200,
    ) -> types.Message:
        attrs: list[Any] = [types.DocumentAttributeSticker(alt=emoji, stickerset=stickerset)]
        if animated_attr:
            attrs.append(types.DocumentAttributeAnimated())
        if file_name is not None:
            attrs.append(types.DocumentAttributeFilename(file_name=file_name))
        return _make_msg(
            chat_id,
            msg_id,
            out=out,
            text="",
            ts=ts,
            media=types.MessageMediaDocument(
                document=types.Document(
                    id=doc_id,
                    access_hash=access_hash,
                    file_reference=file_ref,
                    date=datetime.fromtimestamp(ts, tz=timezone.utc),
                    mime_type=mime_type,
                    size=512,
                    dc_id=1,
                    attributes=attrs,
                )
            ),
        )

    # 1. Pure extract_media_info invariants: deterministic tg_doc_<id>, animated flags, inline short_name
    static_type, static_meta = extract_media_info(
        _make_sticker_msg(
            101,
            1,
            doc_id=7001,
            access_hash=11,
            file_ref=b"ref-a",
            mime_type="image/webp",
            emoji="🙂",
            stickerset=types.InputStickerSetShortName(short_name="static_pack"),
            file_name="sticker.webp",
        ).media
    )
    assert static_type == "sticker"
    assert static_meta is not None
    assert static_meta.sticker_id == "tg_doc_7001"
    assert static_meta.sticker_set_name == "static_pack"
    assert static_meta.sticker_animated is False

    # Rotating file_reference does not alter sticker_id
    _, static_meta_rotated = extract_media_info(
        _make_sticker_msg(
            101,
            2,
            doc_id=7001,
            access_hash=11,
            file_ref=b"ref-rotated-xyz",
            mime_type="image/webp",
            emoji="🙂",
            stickerset=types.InputStickerSetShortName(short_name="static_pack"),
        ).media
    )
    assert static_meta_rotated is not None
    assert static_meta_rotated.sticker_id == "tg_doc_7001"

    for mime, fname, anim_attr in (
        ("application/x-tgsticker", "anim.tgs", False),
        ("video/webm", "vid.webm", False),
        ("image/webp", "attr_anim.webp", True),
    ):
        _, anim_meta = extract_media_info(
            _make_sticker_msg(
                101,
                3,
                doc_id=7002,
                access_hash=22,
                file_ref=b"r",
                mime_type=mime,
                emoji="💀",
                stickerset=types.InputStickerSetEmpty(),
                file_name=fname,
                animated_attr=anim_attr,
            ).media
        )
        assert anim_meta is not None
        assert anim_meta.sticker_animated is True

    # 2. Ingestion paths (startup sync, lazy read_chat backfill, CLI backfill, live incoming/outgoing)
    class StickerSetAwareClient(FakeTelethonClient):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.sticker_set_rpc_calls: list[int] = []
            self.sticker_set_results: dict[int, str | Exception] = {}

        async def __call__(self, request: Any) -> Any:
            if isinstance(request, GetStickerSetRequest):
                set_id = request.stickerset.id
                self.sticker_set_rpc_calls.append(set_id)
                outcome = self.sticker_set_results.get(set_id)
                if isinstance(outcome, Exception):
                    raise outcome
                if isinstance(outcome, str):
                    return types.messages.StickerSet(
                        set=types.StickerSet(
                            id=set_id,
                            access_hash=request.stickerset.access_hash,
                            title=outcome,
                            short_name=outcome,
                            count=10,
                            hash=0,
                        ),
                        packs=[],
                        keywords=[],
                        documents=[],
                    )
                return types.messages.StickerSet(
                    set=types.StickerSet(
                        id=set_id,
                        access_hash=request.stickerset.access_hash,
                        title="Unknown",
                        short_name="",
                        count=0,
                        hash=0,
                    ),
                    packs=[],
                    keywords=[],
                    documents=[],
                )
            raise AssertionError(f"Unexpected TL request: {request!r}")

    alice = _make_user(101, first_name="Alice")
    bob = _make_user(202, first_name="Bob")

    # Pack 501 resolves via RPC; pack 502 fails RPC (must never break ingestion/backfill!)
    msg_startup_1 = _make_sticker_msg(
        101,
        10,
        doc_id=8001,
        access_hash=-111,
        file_ref=b"ref-startup-1",
        mime_type="application/x-tgsticker",
        emoji="🔥",
        stickerset=types.InputStickerSetID(id=501, access_hash=999),
    )
    msg_startup_2 = _make_sticker_msg(
        101,
        9,
        doc_id=8002,
        access_hash=-222,
        file_ref=b"ref-startup-2",
        mime_type="video/webm",
        emoji="😈",
        stickerset=types.InputStickerSetID(id=501, access_hash=999),  # Same pack 501!
    )
    msg_lazy = _make_sticker_msg(
        101,
        5,
        doc_id=8003,
        access_hash=333,
        file_ref=b"ref-lazy",
        mime_type="image/webp",
        emoji="🫠",
        stickerset=types.InputStickerSetID(id=502, access_hash=888),  # RPC error pack
    )
    msg_cli_backfill = _make_sticker_msg(
        202,
        20,
        doc_id=8004,
        access_hash=444,
        file_ref=b"ref-backfill",
        mime_type="application/x-tgsticker",
        emoji="✨",
        stickerset=types.InputStickerSetID(id=501, access_hash=999),  # Cached in SQLite!
    )
    msg_live_in = _make_sticker_msg(
        101,
        11,
        doc_id=8005,
        access_hash=555,
        file_ref=b"ref-live-in",
        mime_type="image/webp",
        emoji="🎉",
        stickerset=types.InputStickerSetID(id=501, access_hash=999),
        out=False,
    )
    msg_live_out = _make_sticker_msg(
        101,
        12,
        doc_id=8006,
        access_hash=666,
        file_ref=b"ref-live-out",
        mime_type="video/webm",
        emoji="👍",
        stickerset=types.InputStickerSetShortName(short_name="inline_short_pack"),
        out=True,
    )

    client = StickerSetAwareClient(
        dialogs=[_make_dialog(alice)],
        entities={101: alice, 202: bob},
        messages_by_chat={
            101: [msg_startup_1, msg_startup_2, msg_lazy],
            202: [msg_cli_backfill],
        },
    )
    client.sticker_set_results[501] = "resolved_pack_501"
    client.sticker_set_results[502] = errors.RPCError(request=None, message="STICKERSET_INVALID")

    clock = FakeClock()
    settings = _settings(tmp_path, startup_sync_dialogs=5, startup_sync_messages=2)
    peer_callbacks: list[MessageRecord] = []

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_peer_message(lambda _cid, rec: peer_callbacks.append(rec))

            # Startup sync (ingests 2 stickers from pack 501 -> ONLY 1 RPC call!)
            await adapter.sync_startup_dialogs()
            assert client.sticker_set_rpc_calls == [501]

            # Lazy read_chat backfill (ingests msg_lazy from erroring pack 502 without failing)
            fetched_cnt = await adapter.ensure_older_history(101, before_msg_id=9, limit=10)
            assert fetched_cnt == 1
            assert client.sticker_set_rpc_calls == [501, 502]

            # CLI backfill_chat (ingests msg_cli_backfill from pack 501 -> cached, 0 additional RPCs!)
            bf_cnt = await adapter.backfill_chat(202, limit=10)
            assert bf_cnt == 1
            assert client.sticker_set_rpc_calls == [501, 502]

            # Live incoming & outgoing stickers
            await client.emit(
                events.NewMessage,
                SimpleNamespace(is_private=True, is_group=False, is_channel=False, chat=alice, message=msg_live_in),
            )
            await client.emit(
                events.NewMessage,
                SimpleNamespace(is_private=True, is_group=False, is_channel=False, chat=alice, message=msg_live_out),
            )
            assert client.sticker_set_rpc_calls == [501, 502]

        # Verify persisted sticker rows & message media_meta
        for sid, expected_doc, expected_hash, expected_ref, expected_set, expected_anim in (
            ("tg_doc_8001", 8001, -111, b"ref-startup-1", "resolved_pack_501", True),
            ("tg_doc_8002", 8002, -222, b"ref-startup-2", "resolved_pack_501", True),
            ("tg_doc_8003", 8003, 333, b"ref-lazy", None, False),
            ("tg_doc_8004", 8004, 444, b"ref-backfill", "resolved_pack_501", True),
            ("tg_doc_8005", 8005, 555, b"ref-live-in", "resolved_pack_501", False),
            ("tg_doc_8006", 8006, 666, b"ref-live-out", "inline_short_pack", True),
        ):
            row = await store.get_sticker(sid)
            assert row is not None
            assert row.document_id == expected_doc
            assert row.access_hash == expected_hash
            assert row.file_reference == expected_ref
            assert row.sticker_set_name == expected_set
            assert row.animated is expected_anim

        # Peer callback received resolved sticker fields and ZERO private delivery fields
        assert len(peer_callbacks) == 1
        cb_meta = peer_callbacks[0].media_meta
        assert cb_meta is not None
        assert cb_meta.sticker_id == "tg_doc_8005"
        assert cb_meta.sticker_set_name == "resolved_pack_501"
        assert cb_meta.sticker_animated is False
        dumped_cb = peer_callbacks[0].model_dump_json()
        for forbidden in ("document_id", "access_hash", "file_reference"):
            assert forbidden not in dumped_cb

        # Reconnecting a fresh adapter uses SQLite sticker_sets cache without calling GetStickerSetRequest again
        client.sticker_set_rpc_calls.clear()
        msg_restart = _make_sticker_msg(
            101,
            15,
            doc_id=8007,
            access_hash=777,
            file_ref=b"ref-restart",
            mime_type="image/webp",
            emoji="😎",
            stickerset=types.InputStickerSetID(id=501, access_hash=999),
        )
        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ):
            await client.emit(
                events.NewMessage,
                SimpleNamespace(is_private=True, is_group=False, is_channel=False, chat=alice, message=msg_restart),
            )
            assert client.sticker_set_rpc_calls == []
            r_msg = await store.get_message(101, 15)
            assert r_msg is not None and r_msg.media_meta is not None
            assert r_msg.media_meta.sticker_set_name == "resolved_pack_501"


async def test_v18_adapter_send_sticker_delivery_refresh_and_error_cases(
    tmp_path: Path,
) -> None:
    class StickerSendClient(FakeTelethonClient):
        def __init__(self, **kwargs: Any) -> None:
            super().__init__(**kwargs)
            self.send_file_calls: list[dict[str, Any]] = []
            self.send_file_errors: list[Exception] = []
            self.next_msg_id = 700
            self.messages_by_id: dict[tuple[int, int], Any] = {}

        async def get_messages(
            self,
            entity: Any,
            limit: int = 30,
            *,
            offset_id: int = 0,
            add_offset: int = 0,
            ids: Any = None,
        ) -> Any:
            chat_id = entity if isinstance(entity, int) else entity.id
            if ids is not None:
                self.get_messages_calls.append({"chat_id": chat_id, "ids": ids})
                self._maybe_raise("get_messages")
                if isinstance(ids, (list, tuple)):
                    return [self.messages_by_id.get((chat_id, mid)) for mid in ids]
                return self.messages_by_id.get((chat_id, int(ids)))
            return await super().get_messages(
                entity,
                limit=limit,
                offset_id=offset_id,
                add_offset=add_offset,
            )

        async def send_file(
            self,
            chat_id: int,
            file: Any,
            *,
            reply_to: int | None = None,
        ) -> Any:
            self.send_file_calls.append(
                {
                    "chat_id": chat_id,
                    "file": file,
                    "reply_to": reply_to,
                }
            )
            if self.send_file_errors:
                raise self.send_file_errors.pop(0)
            self.next_msg_id += 1
            msg_id = self.next_msg_id
            return SimpleNamespace(
                id=msg_id,
                sender_id=self.me.id,
                date=datetime.fromtimestamp(1_700_000_500 + msg_id, tz=timezone.utc),
                out=True,
                media=None,
            )

    alice = _make_user(101, first_name="Alice")
    client = StickerSendClient(entities={101: alice})
    clock = FakeClock()
    settings = _settings(tmp_path, allowed_chat_ids=[101])
    takeovers: list[tuple[int, str]] = []

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=int(clock.wall_time()))
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_9001",
                document_id=9001,
                access_hash=-123456,
                file_reference=b"stale-ref-1",
                sticker_set_id=501,
                sticker_set_name="cat_memes",
                sticker_emoji="💀",
                mime_type="application/x-tgsticker",
                animated=True,
                source_chat_id=101,
                source_msg_id=42,
                updated_at=int(clock.wall_time()),
            )
        )
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_nosrc",
                document_id=9002,
                access_hash=222,
                file_reference=b"ref-nosrc",
                sticker_emoji="🙂",
                mime_type="image/webp",
                animated=False,
                source_chat_id=None,
                source_msg_id=None,
                updated_at=int(clock.wall_time()),
            )
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.on_human_takeover(lambda cid, reason: takeovers.append((cid, reason)))

            # Validation & visibility failures
            with pytest.raises(ValueError, match="integer"):
                await adapter.send_sticker(True, "tg_doc_9001")  # type: ignore[arg-type]
            with pytest.raises(ValueError, match="non-empty"):
                await adapter.send_sticker(101, "   ")
            with pytest.raises(ValueError, match="positive integer"):
                await adapter.send_sticker(101, "tg_doc_9001", reply_to_msg_id=0)
            with pytest.raises(ValueError, match="positive integer"):
                await adapter.send_sticker(101, "tg_doc_9001", reply_to_msg_id=True)  # type: ignore[arg-type]
            with pytest.raises(DenylistedChatError):
                await adapter.send_sticker(777000, "tg_doc_9001")
            with pytest.raises(ChatNotAllowedError):
                await adapter.send_sticker(202, "tg_doc_9001")

            # Missing sticker -> WritePolicyError("sticker_not_found")
            with pytest.raises(WritePolicyError) as exc_missing:
                await adapter.send_sticker(101, "tg_doc_unknown")
            assert exc_missing.value.reason == "sticker_not_found"

            # 1. Normal send_sticker
            sent_id = await adapter.send_sticker(101, "tg_doc_9001", reply_to_msg_id=15)
            assert sent_id == 701
            assert adapter.ephemeral.is_daemon_sent(101, sent_id) is True
            assert len(client.send_file_calls) == 1
            call0 = client.send_file_calls[0]
            assert call0["chat_id"] == 101
            assert call0["reply_to"] == 15
            assert isinstance(call0["file"], types.InputDocument)
            assert call0["file"].id == 9001
            assert call0["file"].access_hash == -123456
            assert call0["file"].file_reference == b"stale-ref-1"

            mirrored = await store.get_message(101, sent_id)
            assert mirrored is not None
            assert mirrored.origin == "daemon"
            assert mirrored.is_outgoing is True
            assert mirrored.media_type == "sticker"
            assert mirrored.reply_to_msg_id == 15
            assert mirrored.media_meta is not None
            assert mirrored.media_meta.sticker_id == "tg_doc_9001"
            assert mirrored.media_meta.sticker_emoji == "💀"
            assert mirrored.media_meta.sticker_set_name == "cat_memes"
            assert mirrored.media_meta.sticker_animated is True
            assert mirrored.media_meta.mime_type == "application/x-tgsticker"

            # 2. FileReferenceExpiredError -> refreshes via get_messages(source_chat_id, ids=source_msg_id) & retries once
            refreshed_doc = types.Document(
                id=9001,
                access_hash=-999888,
                file_reference=b"fresh-ref-2",
                date=datetime.fromtimestamp(1_700_000_600, tz=timezone.utc),
                mime_type="application/x-tgsticker",
                size=512,
                dc_id=1,
                attributes=[
                    types.DocumentAttributeSticker(
                        alt="💀",
                        stickerset=types.InputStickerSetID(id=501, access_hash=1),
                    )
                ],
            )
            client.messages_by_id[(101, 42)] = _make_msg(
                101,
                42,
                text="",
                media=types.MessageMediaDocument(document=refreshed_doc),
            )
            client.send_file_errors = [errors.FileReferenceExpiredError(request=None)]
            sent_id2 = await adapter.send_sticker(101, "tg_doc_9001")
            assert sent_id2 == 702
            assert client.get_messages_calls[-1] == {"chat_id": 101, "ids": 42}
            assert len(client.send_file_calls) == 3
            retry_doc = client.send_file_calls[-1]["file"]
            assert retry_doc.file_reference == b"fresh-ref-2"
            assert retry_doc.access_hash == -999888

            refreshed_row = await store.get_sticker("tg_doc_9001")
            assert refreshed_row is not None
            assert refreshed_row.file_reference == b"fresh-ref-2"
            assert refreshed_row.access_hash == -999888

            # 3. Outgoing echo for sent_id must NOT trigger human_takeover
            echo_msg = _make_msg(
                101,
                sent_id,
                out=True,
                text="",
                media=types.MessageMediaDocument(
                    document=types.Document(
                        id=9001,
                        access_hash=-999888,
                        file_reference=b"fresh-ref-2",
                        date=datetime.fromtimestamp(1_700_000_500, tz=timezone.utc),
                        mime_type="application/x-tgsticker",
                        size=512,
                        dc_id=1,
                        attributes=[
                            types.DocumentAttributeSticker(
                                alt="💀",
                                stickerset=types.InputStickerSetShortName(short_name="cat_memes"),
                            ),
                            types.DocumentAttributeAnimated(),
                        ],
                    )
                ),
            )
            await client.emit(
                events.NewMessage,
                SimpleNamespace(is_private=True, is_group=False, is_channel=False, chat=alice, message=echo_msg),
            )
            assert takeovers == []

            # 4. Twice-failing FileReferenceExpiredError only retries once, then raises
            client.messages_by_id[(101, sent_id)] = _make_msg(
                101,
                sent_id,
                text="",
                media=types.MessageMediaDocument(document=refreshed_doc),
            )
            client.send_file_errors = [
                errors.FileReferenceExpiredError(request=None),
                errors.FileReferenceExpiredError(request=None),
            ]
            with pytest.raises(errors.FileReferenceExpiredError):
                await adapter.send_sticker(101, "tg_doc_9001")

            # 5. Missing source_chat_id/source_msg_id propagates FileReferenceExpiredError without get_messages
            gm_count_before = len(client.get_messages_calls)
            client.send_file_errors = [errors.FileReferenceExpiredError(request=None)]
            with pytest.raises(errors.FileReferenceExpiredError):
                await adapter.send_sticker(101, "tg_doc_nosrc")
            assert len(client.get_messages_calls) == gm_count_before
