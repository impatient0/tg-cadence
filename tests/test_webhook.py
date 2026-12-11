"""Deterministic tests for raw inbound webhooks and V2 HMAC-signed delivery (ADR 0005 §1)."""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import json
import logging
import random
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from telethon import events
from telethon.tl import types

from _clock import VirtualClock
from tg_cadence import cli
from tg_cadence.config import Settings
from tg_cadence.db import SqliteStore
from tg_cadence.models import MediaMetadata, MessageRecord, OutboundBubble, OutboundJobRecord
from tg_cadence.tg_client import DEFAULT_TYPING_TTL_SEC, TelegramAdapter
from tg_cadence.webhook import (
    DEFAULT_HUMAN_TAKEOVER_THROTTLE_SEC,
    DEFAULT_PEER_TYPING_REFRESH_SEC,
    WEBHOOK_SIGNATURE_HEADER,
    WEBHOOK_SIGNATURE_V2_HEADER,
    WEBHOOK_TIMESTAMP_HEADER,
    WebhookDispatcher,
    build_dialog_mcp_url,
    normalize_dialog_mcp_host,
    sign_webhook_payload,
    sign_webhook_payload_v2,
)

OWNER_ID = 999001
PEER_ID = 100101
PEER_ID_2 = 100202
MCP_SECRET = "m" * 32
WEBHOOK_SECRET = "whsec-super-secret-signing-key"
WEBHOOK_URL = "https://agent.example.com/hooks/tg-cadence"


class FakeClock(VirtualClock):
    """Deterministic virtual clock with webhook-suite default wall-clock epoch."""

    def __init__(self, start_mono: float = 1000.0, start_wall: float = 1_795_392_600.0) -> None:
        super().__init__(start_mono=start_mono, start_wall=start_wall)


class StubTelethonClient:
    """Minimal in-memory Telethon stub for TelegramAdapter + WebhookDispatcher tests."""

    def __init__(
        self,
        *,
        owner_id: int = OWNER_ID,
        dialogs: list[Any] | None = None,
        entities: dict[int, Any] | None = None,
        messages_by_chat: dict[int, list[Any]] | None = None,
    ) -> None:
        self.owner_id = owner_id
        self.dialogs = list(dialogs or [])
        self.entities = dict(entities or {})
        self.messages_by_chat = dict(messages_by_chat or {})
        self.handlers: list[tuple[Any, Any]] = []
        self.read_ack_calls: list[tuple[int, int]] = []
        self.disconnected_count = 0

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        self.disconnected_count += 1

    async def is_user_authorized(self) -> bool:
        return True

    async def get_me(self) -> types.User:
        return types.User(id=self.owner_id, first_name="Owner", username="owner")

    async def get_dialogs(self, limit: int = 50) -> list[Any]:
        return self.dialogs[:limit]

    async def get_entity(self, chat_id: int) -> Any:
        if chat_id in self.entities:
            return self.entities[chat_id]
        raise ValueError(f"Unknown entity {chat_id}")

    async def get_messages(self, target: Any, limit: int = 30, **kwargs: Any) -> list[Any]:
        del kwargs
        cid = target.id if hasattr(target, "id") else int(target)
        return list(self.messages_by_chat.get(cid, []))[:limit]

    async def send_read_acknowledge(self, chat_id: int, max_id: int = 0) -> None:
        self.read_ack_calls.append((chat_id, max_id))

    def add_event_handler(self, cb: Any, builder: Any) -> None:
        self.handlers.append((cb, builder))

    def remove_event_handler(self, cb: Any, builder: Any) -> None:
        self.handlers = [(c, b) for c, b in self.handlers if c is not cb or b is not builder]

    async def emit_new_message(self, event: Any) -> None:
        for cb, builder in list(self.handlers):
            if isinstance(builder, events.NewMessage):
                await cb(event)

    async def emit_message_edited(self, event: Any) -> None:
        for cb, builder in list(self.handlers):
            if isinstance(builder, events.MessageEdited):
                await cb(event)

    async def emit_update(self, update: Any) -> None:
        """Dispatch a Telethon TL update through registered EventBuilder.build handlers."""
        for cb, builder in list(self.handlers):
            built = type(builder).build(update, self_id=self.owner_id)
            if built is not None:
                await cb(built)


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "_env_file": None,
        "tg_api_id": 123456,
        "tg_api_hash": "h" * 32,
        "owner_user_id": OWNER_ID,
        "session_path": tmp_path / "telegram.session",
        "db_path": tmp_path / "messages.db",
        "mcp_secret": MCP_SECRET,
        "webhook_url": WEBHOOK_URL,
        "webhook_secret": WEBHOOK_SECRET,
    }
    defaults.update(overrides)
    return Settings(**defaults)


def _peer_msg(
    chat_id: int,
    msg_id: int,
    *,
    text: str | None = "Hello",
    reply_to_msg_id: int | None = None,
    media_type: str | None = None,
    media_meta: MediaMetadata | None = None,
    ts: int = 1_795_392_600,
    is_outgoing: bool = False,
    origin: str = "peer",
) -> MessageRecord:
    return MessageRecord(
        chat_id=chat_id,
        msg_id=msg_id,
        sender_id=chat_id if not is_outgoing else OWNER_ID,
        is_outgoing=is_outgoing,
        origin=origin,  # type: ignore[arg-type]
        text=text,
        media_type=media_type,
        media_meta=media_meta,
        reply_to_msg_id=reply_to_msg_id,
        timestamp=ts,
        ingested_at=ts,
    )


def _capture_transport(
    handler: Any,
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]],
) -> httpx.AsyncClient:
    async def _mock_handler(request: httpx.Request) -> httpx.Response:
        raw_body = request.content
        parsed = json.loads(raw_body.decode("utf-8"))
        captured.append((request, raw_body, parsed))
        return await handler(request, raw_body, parsed)

    return httpx.AsyncClient(transport=httpx.MockTransport(_mock_handler))


def test_url_helpers_and_removed_debounce_exports(tmp_path: Path) -> None:
    import tg_cadence.webhook as webhook_mod

    assert not hasattr(webhook_mod, "compute_debounce_bounds")
    assert not hasattr(webhook_mod, "DEBOUNCE_FLOOR_MIN_SEC")
    assert not hasattr(webhook_mod, "DEBOUNCE_FLOOR_MAX_SEC")
    assert DEFAULT_PEER_TYPING_REFRESH_SEC == 4.0
    assert DEFAULT_HUMAN_TAKEOVER_THROTTLE_SEC > 0.0

    assert normalize_dialog_mcp_host("0.0.0.0") == "127.0.0.1"
    assert normalize_dialog_mcp_host("::") == "[::1]"
    assert normalize_dialog_mcp_host("[::]") == "[::1]"
    assert normalize_dialog_mcp_host("::1") == "[::1]"
    assert normalize_dialog_mcp_host("[::1]") == "[::1]"
    assert normalize_dialog_mcp_host("2001:db8::42") == "[2001:db8::42]"
    assert normalize_dialog_mcp_host("cadence.local") == "cadence.local"

    base_settings = _make_settings(tmp_path)
    assert (
        build_dialog_mcp_url(base_settings, host="0.0.0.0", port=9001)
        == "http://127.0.0.1:9001/mcp/dialog"
    )
    assert (
        build_dialog_mcp_url(base_settings, host="::", port=8765)
        == "http://[::1]:8765/mcp/dialog"
    )
    assert (
        build_dialog_mcp_url(base_settings, host="2001:db8::1", port=8765)
        == "http://[2001:db8::1]:8765/mcp/dialog"
    )

    overridden = _make_settings(tmp_path, dialog_mcp_url="https://public.example.com/mcp/dialog")
    assert (
        build_dialog_mcp_url(overridden, host="0.0.0.0", port=9001)
        == "https://public.example.com/mcp/dialog"
    )


async def test_webhook_noop_when_unconfigured_and_fail_closed_without_secret(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []
    http_client = _capture_transport(lambda r, b, p: asyncio.sleep(0, result=httpx.Response(200)), captured)

    disabled_settings = _make_settings(tmp_path, webhook_url=None, webhook_secret=None)
    async with SqliteStore.from_settings(disabled_settings) as store:
        adapter = TelegramAdapter(
            disabled_settings,
            store,
            client=client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        )
        await adapter.connect()
        try:
            async with WebhookDispatcher(
                disabled_settings,
                store,
                adapter,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as dispatcher:
                assert dispatcher.is_enabled is False
                assert client.handlers
                await store.upsert_contact(PEER_ID, display_name="Alice")
                await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 1))
                await dispatcher.on_peer_typing(PEER_ID, True, DEFAULT_TYPING_TTL_SEC)
                await dispatcher.on_human_takeover(PEER_ID, "outgoing_message")
                await dispatcher.wait_for_idle()
                assert captured == []
        finally:
            await adapter.close()

    # Fail closed if webhook_url is constructed without webhook_secret; mcp_secret is NOT required (ADR 0006 §4).
    bad_settings = Settings.model_construct(
        **_make_settings(tmp_path).model_dump(exclude={"webhook_secret"}),
        webhook_secret=None,
    )
    async with SqliteStore.from_settings(_make_settings(tmp_path)) as store:
        adapter = TelegramAdapter(_make_settings(tmp_path), store, client=client)
        with pytest.raises(ValueError, match="WEBHOOK_SECRET"):
            WebhookDispatcher(bad_settings, store, adapter, http_client=http_client)

        no_mcp_settings = Settings.model_construct(
            **_make_settings(tmp_path).model_dump(exclude={"mcp_secret"}),
            mcp_secret=None,
        )
        dispatcher_no_mcp = WebhookDispatcher(no_mcp_settings, store, adapter, http_client=http_client)
        assert dispatcher_no_mcp.is_enabled is True

    await http_client.aclose()


async def test_webhook_denylist_and_peer_only_ingress_and_zero_read_acks(tmp_path: Path) -> None:
    clock = FakeClock()
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path, default_typing_patience=0.0)

    async with SqliteStore.from_settings(settings) as store:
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
            await store.upsert_contact(PEER_ID, display_name="Alice")
            async with WebhookDispatcher(
                settings,
                store,
                adapter,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as dispatcher:
                # Denylisted IDs and non-peer messages must be ignored across all webhook events.
                for blocked_id in (777000, 42777, OWNER_ID, -100, 0):
                    await dispatcher.on_peer_message(blocked_id, _peer_msg(blocked_id, 1))
                    await dispatcher.on_peer_typing(blocked_id, True, 6.0)
                    await dispatcher.on_human_takeover(blocked_id, "outgoing_message")

                await dispatcher.on_peer_message(
                    PEER_ID, _peer_msg(PEER_ID, 2, is_outgoing=True, origin="human")
                )
                await dispatcher.on_peer_message(
                    PEER_ID, _peer_msg(PEER_ID, 3, is_outgoing=False, origin="unknown")
                )
                await dispatcher.wait_for_idle()
                assert captured == []
                assert client.read_ack_calls == []
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_peer_message_immediate_payload_signature_and_abort_recovery(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(start_mono=1000.0, start_wall=1_795_392_600.0)
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(
        tmp_path,
        mcp_host="0.0.0.0",
        mcp_port=8765,
        default_typing_patience=0.85,
        dialog_token_ttl_sec=900,
    )

    async with SqliteStore.from_settings(settings) as store:
        async def _forbid_get_style_profile(*args: Any, **kwargs: Any) -> Any:
            raise AssertionError("peer_message must omit style_profile and never query get_style_profile")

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
            await store.upsert_contact(
                PEER_ID,
                display_name="Alice Smith",
                username="alice_s",
                read_inbox_max_id=100,
                now=1_795_392_500,
            )
            await store.upsert_messages(
                [
                    _peer_msg(PEER_ID, 100, text="Earlier", ts=1_795_392_500),
                    _peer_msg(PEER_ID, 101, text="Hey", reply_to_msg_id=98, ts=1_795_392_600),
                ]
            )
            await store.create_outbound_job(
                OutboundJobRecord(
                    job_id="9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
                    chat_id=PEER_ID,
                    job_type="send_message",
                    bubbles=[
                        OutboundBubble(text="Sent bubble"),
                        OutboundBubble(text="Thursday morning works!"),
                    ],
                    status="aborted_new_message",
                    sent_msg_ids=[99],
                    created_at=1_795_392_550,
                    updated_at=1_795_392_560,
                )
            )

            async with WebhookDispatcher(
                settings,
                store,
                adapter,
                host="0.0.0.0",
                port=8765,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as dispatcher:
                # Two rapid peer messages emit two immediate peer_message webhooks (zero debounce delay).
                m1 = _peer_msg(PEER_ID, 101, text="Hey", reply_to_msg_id=98, ts=1_795_392_600)
                await dispatcher.on_peer_message(PEER_ID, m1)

                m2 = _peer_msg(
                    PEER_ID,
                    102,
                    text=None,
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=14.2, mime_type="audio/ogg", size_bytes=12345),
                    ts=1_795_392_601,
                )
                await store.upsert_message(m2)
                await dispatcher.on_peer_message(PEER_ID, m2)
                await dispatcher.wait_for_idle()

                assert len(captured) == 2
                # Zero virtual clock advancement required because emission is immediate.
                assert clock.monotonic() == 1000.0

                req, raw_body, body = captured[0]
                assert req.headers["content-type"] == "application/json"
                expected_sig = sign_webhook_payload(WEBHOOK_SECRET, raw_body)
                assert req.headers[WEBHOOK_SIGNATURE_HEADER.lower()] == expected_sig
                expected_ts = str(int(clock.wall_time()))
                expected_v2 = sign_webhook_payload_v2(WEBHOOK_SECRET, expected_ts, raw_body)
                assert req.headers[WEBHOOK_TIMESTAMP_HEADER.lower()] == expected_ts
                assert req.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()] == expected_v2

                assert body["event"] == "peer_message"
                for omitted in (
                    "style_profile",
                    "tags",
                    "external_peer_id",
                    "allow_write",
                    "typing_patience",
                    "dialog_mcp_url",
                    "dialog_mcp_token",
                ):
                    assert omitted not in body
                assert set(body.keys()) == {
                    "event",
                    "chat_id",
                    "display_name",
                    "username",
                    "unread_count",
                    "daemon_in_chat",
                    "last_daemon_in_chat_at",
                    "message",
                    "aborted_draft",
                }
                assert body["chat_id"] == PEER_ID
                assert body["display_name"] == "Alice Smith"
                assert body["username"] == "alice_s"
                assert body["unread_count"] == 1
                assert body["message"] == {
                    "msg_id": 101,
                    "text": "Hey",
                    "reply_to_msg_id": 98,
                    "media_type": None,
                    "media_meta": None,
                    "timestamp": "2026-11-23T00:10:00Z",
                    "edited": False,
                    "previous_text": None,
                }
                assert body["aborted_draft"] == {
                    "job_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
                    "status": "aborted_new_message",
                    "sent_bubbles": ["Sent bubble"],
                    "unsent_bubbles": ["Thursday morning works!"],
                }

                second_body = captured[1][2]
                assert second_body["event"] == "peer_message"
                assert second_body["unread_count"] == 2
                assert "style_profile" not in second_body
                assert "dialog_mcp_token" not in second_body
                assert second_body["message"] == {
                    "msg_id": 102,
                    "text": None,
                    "reply_to_msg_id": None,
                    "media_type": "voice",
                    "media_meta": {
                        "duration_sec": 14.2,
                        "file_name": None,
                        "mime_type": "audio/ogg",
                        "sticker_emoji": None,
                        "sticker_id": None,
                        "sticker_set_name": None,
                        "sticker_animated": None,
                        "size_bytes": 12345,
                    },
                    "timestamp": "2026-11-23T00:10:01Z",
                    "edited": False,
                    "previous_text": None,
                }
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_peer_typing_edge_throttle_cancel_and_suppression(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = FakeClock(start_mono=500.0, start_wall=1_795_392_600.0)
    alice = types.User(id=PEER_ID, first_name="Alice", username="alice_type")
    client = StubTelethonClient(entities={PEER_ID: alice})
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path)

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(PEER_ID, display_name="Alice")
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
                peer_typing_refresh_sec=4.0,
            ) as dispatcher:
                # peer_typing must not query aborted_draft / style_profile.
                async def _forbid_draft(*args: Any, **kwargs: Any) -> Any:
                    raise AssertionError("peer_typing must not fetch aborted_draft")

                async def _forbid_style(*args: Any, **kwargs: Any) -> Any:
                    raise AssertionError("peer_typing must not fetch style_profile")

                monkeypatch.setattr(store, "get_last_aborted_draft", _forbid_draft)
                monkeypatch.setattr(store, "get_style_profile", _forbid_style)

                # 1. False -> True edge emits immediately via live UpdateUserTyping.
                await client.emit_update(
                    types.UpdateUserTyping(user_id=PEER_ID, action=types.SendMessageTypingAction())
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 1
                req0, raw0, body0 = captured[0]
                assert body0 == {
                    "event": "peer_typing",
                    "chat_id": PEER_ID,
                    "typing": True,
                    "expires_in_sec": 6.0,
                }
                ts0 = req0.headers[WEBHOOK_TIMESTAMP_HEADER.lower()]
                assert req0.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()] == sign_webhook_payload_v2(
                    WEBHOOK_SECRET, ts0, raw0
                )

                # 2. Ongoing True within < 4.0s is throttled (no duplicate emit) while extending TTL.
                await clock.advance(2.5)
                await client.emit_update(
                    types.UpdateUserTyping(user_id=PEER_ID, action=types.SendMessageTypingAction())
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 1

                # 3. At >= 4.0s since last emit, continuing True refreshes once.
                await clock.advance(1.5)  # total 4.0s
                await client.emit_update(
                    types.UpdateUserTyping(user_id=PEER_ID, action=types.SendMessageTypingAction())
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 2
                assert captured[1][2] == {
                    "event": "peer_typing",
                    "chat_id": PEER_ID,
                    "typing": True,
                    "expires_in_sec": 6.0,
                }

                # 4. True -> False on SendMessageCancelAction emits immediately with expires_in_sec=0.0.
                await clock.advance(1.0)
                await client.emit_update(
                    types.UpdateUserTyping(user_id=PEER_ID, action=types.SendMessageCancelAction())
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 3
                assert captured[2][2] == {
                    "event": "peer_typing",
                    "chat_id": PEER_ID,
                    "typing": False,
                    "expires_in_sec": 0.0,
                }

                # 5. Duplicate cancel (False -> False) does not emit.
                await client.emit_update(
                    types.UpdateUserTyping(user_id=PEER_ID, action=types.SendMessageCancelAction())
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 3

                # 6. TTL expiry without explicit cancel resets edge so next cancel is ignored and next typing emits.
                await dispatcher.on_peer_typing(PEER_ID, True, 6.0)
                await dispatcher.wait_for_idle()
                assert len(captured) == 4
                await clock.advance(6.1)
                await dispatcher.on_peer_typing(PEER_ID, False, 0.0)
                await dispatcher.wait_for_idle()
                assert len(captured) == 4  # already expired -> no True -> False emit

                # 7. Cadence Protocol v1.6 §3: human_active_in_chat_recently MUST NOT suppress peer_typing;
                # missing contact (PEER_ID_2) is still skipped.
                captured.clear()
                await store.record_human_activity(PEER_ID, int(clock.wall_time()) - 1)
                assert adapter.human_active_in_chat_recently(PEER_ID, int(clock.wall_time()) - 1) is True
                await dispatcher.on_peer_typing(PEER_ID, True, 6.0)
                await dispatcher.on_peer_typing(PEER_ID_2, True, 6.0)  # missing contact
                await dispatcher.wait_for_idle()
                assert len(captured) == 1
                assert captured[0][2] == {
                    "event": "peer_typing",
                    "chat_id": PEER_ID,
                    "typing": True,
                    "expires_in_sec": 6.0,
                }
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_peer_message_clears_typing_edge_for_immediate_next_typing(
    tmp_path: Path,
) -> None:
    clock = FakeClock(start_mono=100.0, start_wall=1_795_392_600.0)
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path)

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(PEER_ID, display_name="Alice")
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
                peer_typing_refresh_sec=4.0,
            ) as dispatcher:
                await dispatcher.on_peer_typing(PEER_ID, True, 6.0)
                await clock.advance(1.0)
                await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 1, text="First"))
                await clock.advance(0.5)  # only 1.5s since first typing, well under 4.0s throttle
                await dispatcher.on_peer_typing(PEER_ID, True, 6.0)
                await dispatcher.wait_for_idle()

                assert [body["event"] for _, _, body in captured] == [
                    "peer_typing",
                    "peer_message",
                    "peer_typing",
                ]
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_human_takeover_coalescing_suppression_and_live_adapter_events(
    tmp_path: Path,
) -> None:
    clock = FakeClock(start_mono=2000.0, start_wall=1_795_392_600.0)
    alice = types.User(id=PEER_ID, first_name="Alice", username="alice_takeover")
    bob = types.User(id=PEER_ID_2, first_name="Bob", username="bob_takeover")
    client = StubTelethonClient(entities={PEER_ID: alice, PEER_ID_2: bob})
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path)

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(PEER_ID, display_name="Alice")
        await store.upsert_contact(PEER_ID_2, display_name="Bob")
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
                human_takeover_throttle_sec=5.0,
            ) as dispatcher:
                # 1. Manual outgoing owner message triggers immediate human_takeover webhook.
                raw_out = SimpleNamespace(
                    id=70,
                    out=True,
                    message="I got this",
                    raw_text="I got this",
                    date=datetime.fromtimestamp(int(clock.wall_time()), tz=timezone.utc),
                    sender_id=OWNER_ID,
                    peer_id=types.PeerUser(PEER_ID),
                    media=None,
                    reply_to=None,
                )
                await client.emit_new_message(
                    SimpleNamespace(
                        is_private=True,
                        is_group=False,
                        is_channel=False,
                        chat_id=PEER_ID,
                        chat=alice,
                        sender=None,
                        message=raw_out,
                    )
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 1
                req0, raw0, body0 = captured[0]
                assert body0 == {
                    "event": "human_takeover",
                    "chat_id": PEER_ID,
                    "trigger_reason": "outgoing_message",
                    "last_human_activity_at": int(clock.wall_time()),
                    "human_takeover_until": int(clock.wall_time()) + settings.human_takeover_cooldown_sec,
                }
                ts0 = req0.headers[WEBHOOK_TIMESTAMP_HEADER.lower()]
                assert req0.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()] == sign_webhook_payload_v2(
                    WEBHOOK_SECRET, ts0, raw0
                )

                # 2. Rapid follow-up takeover within 5.0s throttle window is coalesced (suppressed).
                await clock.advance(2.0)
                await client.emit_update(
                    types.UpdateReadHistoryInbox(
                        peer=types.PeerUser(PEER_ID),
                        max_id=70,
                        still_unread_count=0,
                        pts=1,
                        pts_count=1,
                    )
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 1

                # 3. After throttle cooldown expires, next takeover emits with updated timestamp.
                await clock.advance(3.1)  # 5.1s elapsed since first emit
                await client.emit_update(
                    types.UpdateReadHistoryInbox(
                        peer=types.PeerUser(PEER_ID),
                        max_id=71,
                        still_unread_count=0,
                        pts=2,
                        pts_count=1,
                    )
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 2
                assert captured[1][2] == {
                    "event": "human_takeover",
                    "chat_id": PEER_ID,
                    "trigger_reason": "read_receipt",
                    "last_human_activity_at": int(clock.wall_time()),
                    "human_takeover_until": int(clock.wall_time()) + settings.human_takeover_cooldown_sec,
                }

                # 4. Visible contact (PEER_ID_2) and missing contact (300303) both emit human_takeover.
                await dispatcher.on_human_takeover(PEER_ID_2, "outgoing_message")
                await dispatcher.on_human_takeover(300303, "outgoing_message")
                await dispatcher.wait_for_idle()
                assert len(captured) == 4
                assert {c[2]["chat_id"] for c in captured[2:]} == {PEER_ID_2, 300303}
                assert captured[3][2]["trigger_reason"] == "outgoing_message"
                assert captured[3][2]["last_human_activity_at"] == int(clock.wall_time())
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_inflight_concurrency_preflight_suppression_and_close_cancels_inflight(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []
    first_post_entered = asyncio.Event()
    release_first_post = asyncio.Event()
    inflight_cancelled = False
    post_count = 0

    async def scripted_post(
        req: httpx.Request, body: bytes, parsed: dict[str, Any]
    ) -> httpx.Response:
        nonlocal post_count, inflight_cancelled
        post_count += 1
        if post_count == 1:
            first_post_entered.set()
            await release_first_post.wait()
            return httpx.Response(200)
        if post_count >= 4:
            first_post_entered.set()
            try:
                await asyncio.sleep(30.0)
            except asyncio.CancelledError:
                inflight_cancelled = True
                raise
        return httpx.Response(200)

    http_client = _capture_transport(scripted_post, captured)
    settings = _make_settings(tmp_path, default_typing_patience=0.0)

    async with SqliteStore.from_settings(settings) as store:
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
            await store.upsert_contact(PEER_ID, display_name="Alice")
            await store.upsert_messages(
                [
                    _peer_msg(PEER_ID, 1, text="Msg 1"),
                    _peer_msg(PEER_ID, 2, text="Msg 2"),
                ]
            )
            dispatcher = WebhookDispatcher(
                settings,
                store,
                adapter,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            )
            await dispatcher.start()

            await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 1, text="Msg 1"))
            await first_post_entered.wait()

            # While POST #1 is blocked in flight, Msg 2 arrives and delivers independently.
            await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 2, text="Msg 2"))
            release_first_post.set()
            await dispatcher.wait_for_idle()
            assert sorted(c[2]["message"]["msg_id"] for c in captured) == [1, 2]

            # Cadence Protocol v1.6 §3: human_active_in_chat_recently MUST NOT suppress peer_message;
            # missing contact (PEER_ID_2) is still skipped.
            captured.clear()
            await store.record_human_activity(PEER_ID, int(clock.wall_time()) - 1)
            assert adapter.human_active_in_chat_recently(PEER_ID, int(clock.wall_time()) - 1) is True
            await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 6, text="Takeover active"))
            await dispatcher.on_peer_message(PEER_ID_2, _peer_msg(PEER_ID_2, 1, text="No contact"))
            await dispatcher.wait_for_idle()
            assert len(captured) == 1
            assert captured[0][2]["chat_id"] == PEER_ID
            assert captured[0][2]["message"]["msg_id"] == 6

            # Start an in-flight POST on a clear chat, then verify close() cancels it cleanly.
            await store.upsert_contact(PEER_ID_2, display_name="Bob")
            first_post_entered.clear()
            await dispatcher.on_peer_message(PEER_ID_2, _peer_msg(PEER_ID_2, 2, text="In flight"))
            await first_post_entered.wait()
            await dispatcher.close()
            assert inflight_cancelled is True
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_retry_backoff_no_4xx_retry_and_no_secret_logging(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    clock = FakeClock()
    client = StubTelethonClient()
    outcomes: list[Any] = [
        httpx.Response(503),
        httpx.ConnectError("connection reset"),
        httpx.Response(500),
        httpx.Response(200),
    ]
    attempts = 0
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def scripted_handler(
        req: httpx.Request, body: bytes, parsed: dict[str, Any]
    ) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    http_client = _capture_transport(scripted_handler, captured)
    settings = _make_settings(tmp_path, default_typing_patience=0.0)

    async with SqliteStore.from_settings(settings) as store:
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
            await store.upsert_contact(PEER_ID, display_name="Alice")
            async with WebhookDispatcher(
                settings,
                store,
                adapter,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                max_retries=3,
                retry_base_delay_sec=1.0,
            ) as dispatcher:
                with caplog.at_level(logging.DEBUG):
                    await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 1, text="Retry me"))
                    await clock.flush()  # attempt 1 (503) -> backoff 1.0s
                    await clock.advance(1.0)  # attempt 2 (ConnectError) -> backoff 2.0s
                    await clock.advance(2.0)  # attempt 3 (500) -> backoff 4.0s
                    await clock.advance(4.0)  # attempt 4 (200) -> success
                    await dispatcher.wait_for_idle()
                assert attempts == 4

                # 4xx must NOT retry (only 1 attempt), and 5xx exhaustion stops at 4 attempts.
                attempts = 0
                outcomes[:] = [httpx.Response(400)]
                with caplog.at_level(logging.DEBUG):
                    await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 2, text="Bad req"))
                    await dispatcher.wait_for_idle()
                assert attempts == 1

                attempts = 0
                outcomes[:] = [
                    httpx.Response(502),
                    httpx.Response(502),
                    httpx.Response(502),
                    httpx.Response(502),
                ]
                with caplog.at_level(logging.DEBUG):
                    await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 3, text="Always 502"))
                    await clock.flush()
                    await clock.advance(1.0)
                    await clock.advance(2.0)
                    await clock.advance(4.0)
                    await dispatcher.wait_for_idle()
                assert attempts == 4

                # Secrets must never appear in any log record, and payloads omit dialog_mcp_token.
                joined_logs = "\n".join(rec.getMessage() for rec in caplog.records)
                assert WEBHOOK_SECRET not in joined_logs
                assert MCP_SECRET not in joined_logs
                for _, _, parsed in captured:
                    assert "dialog_mcp_token" not in parsed
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_adapter_live_event_integration_and_cli_serve_wiring(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 1. Live Telethon NewMessage event through TelegramAdapter -> WebhookDispatcher.
    clock = FakeClock()
    alice = types.User(id=PEER_ID, first_name="Alice", username="alice_live")
    stub_client = StubTelethonClient(entities={PEER_ID: alice})
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path, default_typing_patience=0.0)

    async with SqliteStore.from_settings(settings) as store:
        adapter = TelegramAdapter(
            settings,
            store,
            client=stub_client,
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
                raw_msg = SimpleNamespace(
                    id=55,
                    out=False,
                    message="Live DM hello",
                    raw_text="Live DM hello",
                    date=datetime.fromtimestamp(1_795_392_600, tz=timezone.utc),
                    sender_id=PEER_ID,
                    peer_id=types.PeerUser(PEER_ID),
                    media=None,
                    reply_to=None,
                )
                event = SimpleNamespace(
                    is_private=True,
                    is_group=False,
                    is_channel=False,
                    chat_id=PEER_ID,
                    chat=alice,
                    sender=alice,
                    message=raw_msg,
                )
                await stub_client.emit_new_message(event)
                await dispatcher.wait_for_idle()
                assert len(captured) == 1
                assert captured[0][2]["event"] == "peer_message"
                assert captured[0][2]["message"]["msg_id"] == 55
                assert captured[0][2]["message"]["text"] == "Live DM hello"
                assert stub_client.read_ack_calls == []
        finally:
            await adapter.close()
    await http_client.aclose()

    # 2. CLI serve fails closed when WEBHOOK_URL is set without WEBHOOK_SECRET.
    bad_env = tmp_path / "bad_webhook.env"
    bad_env.write_text(
        "\n".join(
            [
                "TG_API_ID=123456",
                "TG_API_HASH=" + ("h" * 32),
                f"MCP_SECRET={MCP_SECRET}",
                f"WEBHOOK_URL={WEBHOOK_URL}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )
    assert cli.main(["--env-file", str(bad_env), "serve"]) == 1
    assert "WEBHOOK_SECRET" in capsys.readouterr().err

    # 3. CLI _run_serve starts and closes WebhookDispatcher around uvicorn.Server.serve.
    session_file = tmp_path / "cli_serve.session"
    session_file.write_bytes(b"session")
    serve_settings = _make_settings(
        tmp_path,
        session_path=session_file,
        db_path=tmp_path / "cli_serve.db",
    )
    lifecycle: list[Any] = []
    fake_serve_client = StubTelethonClient()

    class SpyWebhookDispatcher:
        def __init__(
            self,
            settings: Settings,
            store: Any,
            adapter: Any,
            *,
            humanizer: Any = None,
            host: str,
            port: int,
        ) -> None:
            assert humanizer is not None
            lifecycle.append(("webhook.init", host, port, settings.webhook_url))

        async def start(self) -> None:
            lifecycle.append("webhook.start")

        async def close(self) -> None:
            lifecycle.append("webhook.close")

    class SpyServer:
        def __init__(self, config: Any) -> None:
            lifecycle.append(("uvicorn.Config", config.host, config.port))

        async def serve(self) -> None:
            lifecycle.append("uvicorn.serve")

    monkeypatch.setattr("tg_cadence.tg_client.TelegramClient", lambda *a, **kw: fake_serve_client)
    monkeypatch.setattr("tg_cadence.cli.WebhookDispatcher", SpyWebhookDispatcher)
    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", SpyServer)

    await cli._run_serve(serve_settings, host="::", port=9123)
    assert lifecycle == [
        ("webhook.init", "::", 9123, WEBHOOK_URL),
        "webhook.start",
        ("uvicorn.Config", "::", 9123),
        "uvicorn.serve",
        "webhook.close",
    ]

    # 4. Verify webhook.close() still runs when uvicorn.Server.serve() fails.
    lifecycle.clear()

    class FailingServer:
        def __init__(self, config: Any) -> None:
            lifecycle.append(("uvicorn.Config", config.host, config.port))

        async def serve(self) -> None:
            lifecycle.append("uvicorn.serve")
            raise RuntimeError("serve boom")

    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", FailingServer)
    with pytest.raises(RuntimeError, match="serve boom"):
        await cli._run_serve(serve_settings, host="127.0.0.1", port=8765)
    assert lifecycle == [
        ("webhook.init", "127.0.0.1", 8765, WEBHOOK_URL),
        "webhook.start",
        ("uvicorn.Config", "127.0.0.1", 8765),
        "uvicorn.serve",
        "webhook.close",
    ]


async def test_webhook_peer_edit_provenance_and_adapter_wake_gate(tmp_path: Path) -> None:
    clock = FakeClock(start_mono=1000.0, start_wall=1_795_392_600.0)
    alice = types.User(id=PEER_ID, first_name="Alice", username="alice_edit")
    stub_client = StubTelethonClient(entities={PEER_ID: alice})
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(
        tmp_path,
        default_typing_patience=0.0,
        edit_wake_max_age_sec=900,
        edit_wake_max_depth=8,
    )

    def _live_event(
        msg_id: int,
        text: str,
        *,
        ts: int,
        edit_date: int | None = None,
        out: bool = False,
    ) -> SimpleNamespace:
        raw_msg = SimpleNamespace(
            id=msg_id,
            out=out,
            message=text,
            raw_text=text,
            date=datetime.fromtimestamp(ts, tz=timezone.utc),
            edit_date=(
                datetime.fromtimestamp(edit_date, tz=timezone.utc)
                if edit_date is not None
                else None
            ),
            sender_id=OWNER_ID if out else PEER_ID,
            peer_id=types.PeerUser(PEER_ID),
            media=None,
            reply_to=None,
        )
        return SimpleNamespace(
            is_private=True,
            is_group=False,
            is_channel=False,
            chat_id=PEER_ID,
            chat=alice,
            sender=alice,
            message=raw_msg,
        )

    async with SqliteStore.from_settings(settings) as store:
        base_wall = int(clock.wall_time())
        await store.upsert_contact(
            PEER_ID,
            display_name="Alice",
            username="alice_edit",
            now=base_wall,
        )
        await store.upsert_messages(
            [
                _peer_msg(PEER_ID, 10, text="ancient text", ts=base_wall - 2000),
                _peer_msg(PEER_ID, 50, text="settled original", ts=base_wall - 60),
            ]
        )

        adapter = TelegramAdapter(
            settings,
            store,
            client=stub_client,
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
                # 1. No-op and off-screen edits via TelegramAdapter must NOT wake WebhookDispatcher.
                await stub_client.emit_message_edited(
                    _live_event(50, "settled original", ts=base_wall - 60, edit_date=int(clock.wall_time()))
                )
                await stub_client.emit_message_edited(
                    _live_event(10, "ancient edited", ts=base_wall - 2000, edit_date=int(clock.wall_time()))
                )
                await dispatcher.wait_for_idle()
                assert captured == []

                # 2. On-screen edit emits immediate peer_message with edited=True and previous_text.
                await stub_client.emit_message_edited(
                    _live_event(50, "settled edit 1", ts=base_wall - 60, edit_date=int(clock.wall_time()))
                )
                await clock.advance(0.5)
                await stub_client.emit_message_edited(
                    _live_event(50, "settled edit 2", ts=base_wall - 60, edit_date=int(clock.wall_time()))
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 2
                assert captured[0][2]["message"]["text"] == "settled edit 1"
                assert captured[0][2]["message"]["edited"] is True
                assert captured[0][2]["message"]["previous_text"] == "settled original"
                assert captured[1][2]["message"]["text"] == "settled edit 2"
                assert captured[1][2]["message"]["edited"] is True
                assert captured[1][2]["message"]["previous_text"] == "settled edit 1"

                # 3. Denylisted/outgoing guards suppress on_peer_message_edited; human takeover does NOT (v1.6).
                await dispatcher.on_peer_message_edited(
                    777000, _peer_msg(777000, 1, text="otp"), previous_text="old"
                )
                await dispatcher.on_peer_message_edited(
                    PEER_ID,
                    _peer_msg(PEER_ID, 52, text="out", is_outgoing=True, origin="human"),
                    previous_text="old",
                )
                await store.record_human_activity(PEER_ID, int(clock.wall_time()))
                await dispatcher.on_peer_message_edited(
                    PEER_ID,
                    _peer_msg(PEER_ID, 50, text="takeover edit", ts=int(clock.wall_time())),
                    previous_text="settled edit 2",
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 3
                assert captured[2][2]["message"]["text"] == "takeover edit"
                assert captured[2][2]["message"]["edited"] is True
        finally:
            await adapter.close()
    await http_client.aclose()


def test_sign_webhook_payload_v2_and_exports() -> None:
    import tg_cadence.webhook as webhook_mod
    from pydantic import SecretStr

    assert WEBHOOK_TIMESTAMP_HEADER == "X-Webhook-Timestamp"
    assert WEBHOOK_SIGNATURE_V2_HEADER == "X-Webhook-Signature-V2"
    assert WEBHOOK_TIMESTAMP_HEADER != WEBHOOK_SIGNATURE_V2_HEADER
    for name in (
        "DEFAULT_HUMAN_TAKEOVER_THROTTLE_SEC",
        "DEFAULT_PEER_TYPING_REFRESH_SEC",
        "WEBHOOK_TIMESTAMP_HEADER",
        "WEBHOOK_SIGNATURE_V2_HEADER",
        "sign_webhook_payload_v2",
    ):
        assert name in webhook_mod.__all__

    body = b'{"event":"peer_message","chat_id":100101}'
    ts = 1_795_392_600
    expected = hmac.new(
        WEBHOOK_SECRET.encode("utf-8"),
        f"{ts}.".encode("utf-8") + body,
        hashlib.sha256,
    ).hexdigest()

    sig_from_str = sign_webhook_payload_v2(WEBHOOK_SECRET, str(ts), body)
    sig_from_int = sign_webhook_payload_v2(SecretStr(WEBHOOK_SECRET), ts, body)
    sig_from_bytes = sign_webhook_payload_v2(WEBHOOK_SECRET.encode("utf-8"), ts, body)
    sig_from_bytearray = sign_webhook_payload_v2(bytearray(WEBHOOK_SECRET, "utf-8"), ts, body)

    assert sig_from_str == expected
    assert sig_from_int == expected
    assert sig_from_bytes == expected
    assert sig_from_bytearray == expected
    assert len(sig_from_str) == 64
    assert sig_from_str == sig_from_str.lower()
    assert not sig_from_str.startswith("sha256=")

    with pytest.raises(ValueError, match="WEBHOOK_SECRET"):
        sign_webhook_payload_v2("", ts, body)
    with pytest.raises(ValueError, match="WEBHOOK_SECRET"):
        sign_webhook_payload_v2(b"", ts, body)
    with pytest.raises(ValueError, match="WEBHOOK_SECRET"):
        sign_webhook_payload_v2(123, ts, body)  # type: ignore[arg-type]

    for bad_ts in ("", "   ", -1, True, False, None):
        with pytest.raises(ValueError, match="timestamp"):
            sign_webhook_payload_v2(WEBHOOK_SECRET, bad_ts, body)  # type: ignore[arg-type]


async def test_webhook_v2_fresh_timestamp_and_signature_per_retry_attempt(tmp_path: Path) -> None:
    clock = FakeClock(start_mono=1000.0, start_wall=1_795_392_600.0)
    client = StubTelethonClient()
    outcomes: list[Any] = [
        httpx.Response(503),
        httpx.ConnectError("connection reset"),
        httpx.Response(500),
        httpx.Response(200),
    ]
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []
    attempt_wall_secs: list[str] = []

    async def scripted_handler(
        req: httpx.Request, body: bytes, parsed: dict[str, Any]
    ) -> httpx.Response:
        attempt_wall_secs.append(str(int(clock.wall_time())))
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    http_client = _capture_transport(scripted_handler, captured)
    settings = _make_settings(tmp_path, default_typing_patience=1.0)

    async with SqliteStore.from_settings(settings) as store:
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
            await store.upsert_contact(PEER_ID, display_name="Alice")
            async with WebhookDispatcher(
                settings,
                store,
                adapter,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                max_retries=3,
                retry_base_delay_sec=1.0,
            ) as dispatcher:
                await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 1, text="Retry V2"))
                await clock.flush()  # attempt 1 (503) at +0.0s -> backoff 1.0s
                await clock.advance(1.0)  # attempt 2 (ConnectError) at +1.0s -> backoff 2.0s
                await clock.advance(2.0)  # attempt 3 (500) at +3.0s -> backoff 4.0s
                await clock.advance(4.0)  # attempt 4 (200) at +7.0s -> success
                await dispatcher.wait_for_idle()

                assert len(captured) == 4
                expected_timestamps = [
                    str(int(1_795_392_600.0)),
                    str(int(1_795_392_600.0 + 1.0)),
                    str(int(1_795_392_600.0 + 3.0)),
                    str(int(1_795_392_600.0 + 7.0)),
                ]
                assert attempt_wall_secs == expected_timestamps
                assert len(set(expected_timestamps)) == 4

                first_raw_body = captured[0][1]
                expected_legacy_sig = sign_webhook_payload(WEBHOOK_SECRET, first_raw_body)
                observed_timestamps: list[str] = []
                observed_v2_sigs: list[str] = []

                for req, raw_body, _ in captured:
                    assert raw_body == first_raw_body
                    assert req.headers[WEBHOOK_SIGNATURE_HEADER.lower()] == expected_legacy_sig
                    ts_header = req.headers[WEBHOOK_TIMESTAMP_HEADER.lower()]
                    v2_header = req.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()]
                    assert v2_header == sign_webhook_payload_v2(WEBHOOK_SECRET, ts_header, raw_body)
                    assert not v2_header.startswith("sha256=")
                    observed_timestamps.append(ts_header)
                    observed_v2_sigs.append(v2_header)

                assert observed_timestamps == expected_timestamps
                assert len(set(observed_v2_sigs)) == 4
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_webhook_peer_message_exposes_daemon_chat_focus(tmp_path: Path) -> None:
    from tg_cadence.humanizer import Humanizer

    clock = FakeClock(start_mono=1000.0, start_wall=1_795_393_000.0)
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(
        request: httpx.Request, raw_body: bytes, parsed: dict[str, Any]
    ) -> httpx.Response:
        del request, raw_body, parsed
        return httpx.Response(200, json={"ok": True})

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path, default_typing_patience=0.0)

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(
            PEER_ID,
            display_name="Alice",
            now=int(clock.wall_time()),
        )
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
            # 1. When humanizer is None, peer_message defaults to (False, None).
            async with WebhookDispatcher(
                settings,
                store,
                adapter,
                humanizer=None,
                http_client=http_client,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as dispatcher_no_hum:
                await dispatcher_no_hum.on_peer_message(
                    PEER_ID, _peer_msg(PEER_ID, 1, text="No humanizer", ts=int(clock.wall_time()))
                )
                await dispatcher_no_hum.wait_for_idle()
                assert len(captured) == 1
                assert captured[0][2]["daemon_in_chat"] is False
                assert captured[0][2]["last_daemon_in_chat_at"] is None

            # 2. When humanizer is wired, peer_message reflects live daemon_in_chat and last_daemon_in_chat_at.
            captured.clear()

            class _FocusStubHumanizer(Humanizer):
                pass

            humanizer = _FocusStubHumanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=random.Random(1),
            )
            await humanizer.start()
            try:
                async with WebhookDispatcher(
                    settings,
                    store,
                    adapter,
                    humanizer=humanizer,
                    http_client=http_client,
                    sleep_fn=clock.sleep,
                    monotonic_fn=clock.monotonic,
                    wall_time_fn=clock.wall_time,
                ) as dispatcher:
                    state = humanizer._get_or_create_chat(PEER_ID)
                    state.in_chat = True
                    await dispatcher.on_peer_message(
                        PEER_ID, _peer_msg(PEER_ID, 2, text="While in chat", ts=int(clock.wall_time()))
                    )
                    await dispatcher.wait_for_idle()
                    assert len(captured) == 1
                    assert captured[0][2]["daemon_in_chat"] is True
                    assert captured[0][2]["last_daemon_in_chat_at"] is None

                    await humanizer._close_in_chat(state)
                    exit_ts = int(clock.wall_time())
                    await clock.advance(5.0)
                    await dispatcher.on_peer_message(
                        PEER_ID, _peer_msg(PEER_ID, 3, text="After exit", ts=int(clock.wall_time()))
                    )
                    await dispatcher.wait_for_idle()
                    peer_events = [c for c in captured if c[2]["event"] == "peer_message"]
                    activity_events = [c for c in captured if c[2]["event"] == "daemon_activity"]
                    assert len(peer_events) == 2
                    assert peer_events[1][2]["daemon_in_chat"] is False
                    assert peer_events[1][2]["last_daemon_in_chat_at"] == exit_ts
                    assert len(activity_events) >= 1
                    assert activity_events[-1][2]["daemon_in_chat"] is False
                    assert activity_events[-1][2]["last_daemon_in_chat_at"] == exit_ts
            finally:
                await humanizer.close()
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_adr0006_webhook_suppresses_denylisted_and_non_allowed_chats(tmp_path: Path) -> None:
    clock = FakeClock(start_mono=1000.0, start_wall=1_795_392_600.0)
    client = StubTelethonClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []
    http_client = _capture_transport(lambda _r, _b, _p: httpx.Response(200), captured)

    DENIED_IN_ALLOW = 501501
    settings = _make_settings(
        tmp_path,
        denylisted_chat_ids=[DENIED_IN_ALLOW],
        allowed_chat_ids=[PEER_ID, DENIED_IN_ALLOW],
    )

    # Seed unconstrained DB first so rows exist even for 202 and 501501.
    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as seed_store:
        await seed_store.upsert_contact(PEER_ID, display_name="Allowed")
        await seed_store.upsert_contact(PEER_ID_2, display_name="Excluded")
        await seed_store.upsert_contact(DENIED_IN_ALLOW, display_name="Denied")

    async with SqliteStore.from_settings(settings) as store:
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
                for hidden_cid in (PEER_ID_2, DENIED_IN_ALLOW):
                    await dispatcher.on_peer_message(
                        hidden_cid, _peer_msg(hidden_cid, 1, text="suppressed")
                    )
                    await dispatcher.on_peer_typing(hidden_cid, True, 6.0)
                    await dispatcher.on_human_takeover(hidden_cid, "outgoing_message")
                await dispatcher.wait_for_idle()
                assert captured == []

                # Visible allowed chat still emits normally.
                await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 2, text="visible"))
                await dispatcher.wait_for_idle()
                assert len(captured) == 1
                assert captured[0][2]["chat_id"] == PEER_ID
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_v15_daemon_activity_webhook_v2_signature_suppression_latest_msg_id_and_nonblocking(
    tmp_path: Path,
) -> None:
    from tg_cadence.humanizer import Humanizer
    from tg_cadence.models import IMMUTABLE_DENYLIST_CHAT_IDS

    class _ActivityStubClient(StubTelethonClient):
        def __init__(self) -> None:
            super().__init__()
            self.sent_messages: list[int] = []

        async def __call__(self, request: Any) -> bool:
            del request
            return True

        async def send_message(self, chat_id: int, text: str, **kwargs: Any) -> Any:
            del chat_id, text, kwargs
            msg_id = len(self.sent_messages) + 1
            self.sent_messages.append(msg_id)
            return SimpleNamespace(
                id=msg_id,
                date=datetime.fromtimestamp(int(clock.wall_time()), tz=timezone.utc),
                sender_id=OWNER_ID,
            )

    clock = FakeClock(start_mono=1000.0, start_wall=1_795_975_900.0)
    client = _ActivityStubClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []
    stall_gate = asyncio.Event()
    stall_mode = False
    fail_mode = False

    async def handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        del req, body, parsed
        if stall_mode:
            await stall_gate.wait()
        if fail_mode:
            return httpx.Response(502, json={"error": "bad_gateway"})
        return httpx.Response(202, json={"status": "accepted"})

    http_client = _capture_transport(handler, captured)
    DENIED_IN_ALLOW = 501501
    settings = _make_settings(
        tmp_path,
        denylisted_chat_ids=[DENIED_IN_ALLOW],
        allowed_chat_ids=[PEER_ID, DENIED_IN_ALLOW],
        default_typing_patience=0.0,
    )

    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as seed_store:
        await seed_store.upsert_contact(
            PEER_ID,
            display_name="Alice",
            now=int(clock.wall_time()),
        )
        await seed_store.record_human_activity(PEER_ID, int(clock.wall_time()))
        await seed_store.upsert_contact(PEER_ID_2, display_name="Excluded")
        await seed_store.upsert_contact(DENIED_IN_ALLOW, display_name="Denied")

    async with SqliteStore.from_settings(settings) as store:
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
            humanizer = Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=random.Random(7),
            )
            await humanizer.start()
            try:
                async with WebhookDispatcher(
                    settings,
                    store,
                    adapter,
                    humanizer=humanizer,
                    http_client=http_client,
                    sleep_fn=clock.sleep,
                    monotonic_fn=clock.monotonic,
                    wall_time_fn=clock.wall_time,
                    max_retries=1,
                    retry_base_delay_sec=0.01,
                ) as dispatcher:
                    # 1. Pre-flight suppression: denylist / Saved Messages / outside ALLOWED_CHAT_IDS are suppressed.
                    for hidden_cid in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID, DENIED_IN_ALLOW, PEER_ID_2):
                        assert await dispatcher.emit_daemon_activity(hidden_cid, latest_msg_id=10) is False

                    # 2. human_active_in_chat_recently MUST NOT suppress daemon_activity!
                    assert adapter.human_active_in_chat_recently(PEER_ID, int(clock.wall_time())) is True
                    assert await dispatcher.emit_daemon_activity(PEER_ID, latest_msg_id=405) is True
                    await dispatcher.wait_for_idle()
                    assert len(captured) == 1
                    req0, raw0, body0 = captured[0]
                    assert body0["event"] == "daemon_activity"
                    assert body0["chat_id"] == PEER_ID
                    assert body0["latest_msg_id"] == 405
                    assert body0["motor_phase"] == "idle"
                    assert body0["daemon_in_chat"] is False
                    assert body0["daemon_typing"] is False
                    assert body0["viewport_hold_remaining_sec"] is None
                    ts0 = req0.headers[WEBHOOK_TIMESTAMP_HEADER.lower()]
                    assert req0.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()] == sign_webhook_payload_v2(
                        WEBHOOK_SECRET, ts0, raw0
                    )

                    # 3. Live Humanizer transitions emit V2-signed daemon_activity even when webhook stalls/fails.
                    # Clear human takeover timestamp in DB so send_message passes write firewall.
                    await store.connection.execute(
                        "UPDATE contacts SET last_human_activity_at = NULL WHERE chat_id = ?",
                        (PEER_ID,),
                    )
                    await store.connection.commit()

                    captured.clear()
                    stall_mode = True
                    await humanizer.enqueue_send_message(
                        PEER_ID,
                        [{"text": "hello live monitor"}],
                        mark_read=False,
                        hold_in_chat_sec=10.0,
                        offline_delay_sec=5.0,
                    )
                    # Motor execution progresses and finishes send + hold + teardown WITHOUT unblocking stall_gate!
                    await clock.advance(4.0)
                    assert len(client.sent_messages) == 1
                    assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "viewport_hold"
                    await clock.advance(10.0)
                    assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "offline_teardown"
                    await clock.advance(5.0)
                    assert humanizer.get_daemon_chat_telemetry(PEER_ID).motor_phase == "idle"

                    # Now release stall gate and verify all queued daemon_activity payloads delivered in order with V2 sigs.
                    stall_mode = False
                    stall_gate.set()
                    await dispatcher.wait_for_idle()

                    assert len(captured) >= 5
                    for req, raw, parsed in captured:
                        assert parsed["event"] == "daemon_activity"
                        assert parsed["chat_id"] == PEER_ID
                        ts = req.headers[WEBHOOK_TIMESTAMP_HEADER.lower()]
                        assert req.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()] == sign_webhook_payload_v2(
                            WEBHOOK_SECRET, ts, raw
                        )
                    phases = [p[2]["motor_phase"] for p in captured]
                    assert "typing" in phases
                    assert "viewport_hold" in phases
                    assert "offline_teardown" in phases
                    assert any(p[2]["daemon_typing"] is True for p in captured)
                    assert any(p[2]["latest_msg_id"] == 1 for p in captured)
                    hold_events = [p[2] for p in captured if p[2]["motor_phase"] == "viewport_hold"]
                    assert hold_events[0]["viewport_hold_remaining_sec"] is not None
                    assert hold_events[0]["viewport_hold_remaining_sec"] > 0.0

                    # 4. Webhook HTTP 502 failures are single-attempt best-effort (no exponential backoff retry storm).
                    captured.clear()
                    fail_mode = True
                    assert await dispatcher.emit_daemon_activity(PEER_ID, latest_msg_id=406) is True
                    await dispatcher.wait_for_idle()
                    assert len(captured) == 1  # single best-effort attempt, zero retries
            finally:
                await humanizer.close()
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_v16_draft_takeover_webhook_coalescing_upgrade_and_unsuppressed_peer_events(
    tmp_path: Path,
) -> None:
    clock = FakeClock(start_mono=3000.0, start_wall=1_795_400_000.0)
    alice = types.User(id=PEER_ID, first_name="Alice", username="alice_draft")
    client = StubTelethonClient(entities={PEER_ID: alice})
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def ok_handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        return httpx.Response(200)

    http_client = _capture_transport(ok_handler, captured)
    settings = _make_settings(tmp_path)
    assert settings.human_takeover_cooldown_sec == 5

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(PEER_ID, display_name="Alice", username="alice_draft")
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
                human_takeover_throttle_sec=5.0,
            ) as dispatcher:
                # 1. Empty draft does not emit human_takeover.
                await client.emit_update(
                    types.UpdateDraftMessage(
                        peer=types.PeerUser(PEER_ID),
                        draft=types.DraftMessageEmpty(),
                    )
                )
                await dispatcher.wait_for_idle()
                assert captured == []

                # 2. Non-empty draft emits human_takeover with trigger_reason="draft" and human_takeover_until.
                t0 = int(clock.wall_time())
                await client.emit_update(
                    types.UpdateDraftMessage(
                        peer=types.PeerUser(PEER_ID),
                        draft=types.DraftMessage(message="on my way", date=None),
                    )
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 1
                assert captured[0][2] == {
                    "event": "human_takeover",
                    "chat_id": PEER_ID,
                    "trigger_reason": "draft",
                    "last_human_activity_at": t0,
                    "human_takeover_until": t0 + 5,
                }

                # 3. Rapid follow-up draft keystroke within 5s throttle is coalesced.
                await clock.advance(1.5)
                await client.emit_update(
                    types.UpdateDraftMessage(
                        peer=types.PeerUser(PEER_ID),
                        draft=types.DraftMessage(message="on my way home", date=None),
                    )
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 1

                # 4. peer_message and peer_typing during active takeover fuse are NOT suppressed.
                await dispatcher.on_peer_typing(PEER_ID, True, 6.0)
                await dispatcher.on_peer_message(PEER_ID, _peer_msg(PEER_ID, 200, text="still coming?"))
                await dispatcher.wait_for_idle()
                events_seen = [c[2]["event"] for c in captured]
                assert events_seen == ["human_takeover", "peer_typing", "peer_message"]

                # 5. Higher-tier outgoing_message within 5s upgrades past draft throttle.
                await clock.advance(1.0)
                t_out = int(clock.wall_time())
                raw_out = SimpleNamespace(
                    id=201,
                    out=True,
                    message="on my way home!",
                    raw_text="on my way home!",
                    date=datetime.fromtimestamp(t_out, tz=timezone.utc),
                    sender_id=OWNER_ID,
                    peer_id=types.PeerUser(PEER_ID),
                    media=None,
                    reply_to=None,
                )
                await client.emit_new_message(
                    SimpleNamespace(
                        is_private=True,
                        is_group=False,
                        is_channel=False,
                        chat_id=PEER_ID,
                        chat=alice,
                        sender=None,
                        message=raw_out,
                    )
                )
                await dispatcher.wait_for_idle()
                assert len(captured) == 4
                assert captured[3][2] == {
                    "event": "human_takeover",
                    "chat_id": PEER_ID,
                    "trigger_reason": "outgoing_message",
                    "last_human_activity_at": t_out,
                    "human_takeover_until": t_out + 5,
                }
        finally:
            await adapter.close()
    await http_client.aclose()


async def test_v110_daemon_activity_choosing_sticker_webhook(tmp_path: Path) -> None:
    """Cadence Protocol v1.10: send_sticker emits V2-signed daemon_activity with motor_phase='choosing_sticker'."""
    from tg_cadence.humanizer import Humanizer
    from tg_cadence.models import StickerRecord

    class _StickerWebhookStubClient(StubTelethonClient):
        def __init__(self) -> None:
            super().__init__()
            self.sent_files: list[int] = []
            self.typing_requests: list[Any] = []

        async def __call__(self, request: Any) -> bool:
            self.typing_requests.append(request)
            return True

        async def send_file(self, chat_id: int, file: Any, **kwargs: Any) -> Any:
            del chat_id, file, kwargs
            msg_id = 700 + len(self.sent_files) + 1
            self.sent_files.append(msg_id)
            return SimpleNamespace(
                id=msg_id,
                date=datetime.fromtimestamp(int(clock.wall_time()), tz=timezone.utc),
                sender_id=OWNER_ID,
            )

    clock = FakeClock(start_mono=2000.0, start_wall=1_795_980_000.0)
    client = _StickerWebhookStubClient()
    captured: list[tuple[httpx.Request, bytes, dict[str, Any]]] = []

    async def handler(req: httpx.Request, body: bytes, parsed: dict[str, Any]) -> httpx.Response:
        del req, body, parsed
        return httpx.Response(202, json={"status": "accepted"})

    http_client = _capture_transport(handler, captured)
    settings = _make_settings(
        tmp_path,
        allowed_chat_ids=[PEER_ID],
        default_typing_patience=0.0,
    )

    async with SqliteStore.from_settings(settings) as store:
        now_ts = int(clock.wall_time())
        await store.upsert_contact(PEER_ID, display_name="Alice", now=now_ts)
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_wh_1",
                document_id=8801,
                access_hash=-8801,
                file_reference=b"ref-8801",
                sticker_emoji="😂",
                mime_type="image/webp",
                updated_at=now_ts,
            )
        )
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
            humanizer = Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=random.Random(7),
            )
            await humanizer.start()
            try:
                async with WebhookDispatcher(
                    settings,
                    store,
                    adapter,
                    humanizer=humanizer,
                    http_client=http_client,
                    sleep_fn=clock.sleep,
                    monotonic_fn=clock.monotonic,
                    wall_time_fn=clock.wall_time,
                ) as dispatcher:
                    await humanizer.enqueue_send_sticker(
                        PEER_ID,
                        "tg_doc_wh_1",
                        mark_read=False,
                        hold_in_chat_sec=0.0,
                        offline_delay_sec=1.0,
                    )
                    await clock.advance_until(lambda: len(client.sent_files) == 1, max_time=10.0)
                    await clock.advance(2.0)
                    await dispatcher.wait_for_idle()

                    choosing_events = [
                        p[2] for p in captured if p[2]["motor_phase"] == "choosing_sticker"
                    ]
                    assert len(choosing_events) >= 1
                    assert choosing_events[0]["daemon_in_chat"] is True
                    assert choosing_events[0]["daemon_typing"] is False
                    assert any(p[2]["latest_msg_id"] == 701 for p in captured)
                    for req, raw, parsed in captured:
                        ts = req.headers[WEBHOOK_TIMESTAMP_HEADER.lower()]
                        assert req.headers[WEBHOOK_SIGNATURE_V2_HEADER.lower()] == sign_webhook_payload_v2(
                            WEBHOOK_SECRET, ts, raw
                        )
                        assert parsed["event"] == "daemon_activity"
            finally:
                await humanizer.close()
        finally:
            await adapter.close()
    await http_client.aclose()
