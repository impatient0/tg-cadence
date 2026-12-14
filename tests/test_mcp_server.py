"""End-to-end ASGI, Streamable HTTP MCP, and `serve` CLI tests for M1.3."""

from __future__ import annotations

import asyncio
import contextlib
import json
import random
import time
from collections.abc import AsyncIterator, Callable
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import httpx2
import pytest
from pydantic import TypeAdapter, ValidationError
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from telethon.tl import types
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.messages import (
    ReadMessageContentsRequest,
    SendReactionRequest,
    SetTypingRequest,
)

from _clock import VirtualClock
from tg_cadence import cli
from tg_cadence.auth import mint_dialog_token, mint_token, verify_token
from tg_cadence.config import Settings, load_settings
from tg_cadence.db import SqliteStore
from tg_cadence.humanizer import Humanizer
from tg_cadence.mcp_server import create_asgi_app
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    MediaMetadata,
    MessageReaction,
    MessageRecord,
    NonNegativeFiniteFloat,
    OutboundBubble,
    OutboundJobRecord,
    PositiveFiniteFloat,
    StickerRecord,
)
from tg_cadence.tg_client import TelegramAdapter
from tg_cadence.webhook import WebhookDispatcher

MCP_SECRET = "m" * 32
ALT_SECRET = "x" * 32
OWNER_ID = 999_000


class FakeClock:
    def __init__(self, mono: float = 1000.0, wall: float = 1_700_000_000.0) -> None:
        self.mono = mono
        self.wall = wall

    def monotonic(self) -> float:
        return self.mono

    def wall_time(self) -> float:
        return self.wall

    async def sleep(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds


class DeterministicRandom(random.Random):
    """Deterministic RNG returning midpoints and zero Gaussian jitter."""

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


def _make_user(
    user_id: int,
    *,
    first_name: str = "User",
    last_name: str | None = None,
    username: str | None = None,
    is_self: bool = False,
    bot: bool = False,
    status: Any = None,
) -> types.User:
    return types.User(
        id=user_id,
        first_name=first_name,
        last_name=last_name,
        username=username,
        is_self=is_self,
        bot=bot,
        status=status,
    )


def _make_msg(
    chat_id: int,
    msg_id: int,
    *,
    out: bool = False,
    text: str = "hello",
    ts: int = 1_700_000_100,
) -> types.Message:
    return types.Message(
        id=msg_id,
        peer_id=types.PeerUser(chat_id),
        date=datetime.fromtimestamp(ts, tz=timezone.utc),
        message=text,
        out=out,
    )


def _make_dialog(
    entity: Any,
    *,
    read_inbox_max_id: int = 0,
) -> SimpleNamespace:
    return SimpleNamespace(
        id=entity.id,
        entity=entity,
        name=getattr(entity, "first_name", str(entity.id)),
        is_user=isinstance(entity, types.User),
        is_group=False,
        is_channel=False,
        dialog=SimpleNamespace(
            peer=types.PeerUser(entity.id),
            read_inbox_max_id=read_inbox_max_id,
        ),
    )


class FakeTelethonClient:
    """Minimal in-memory Telethon stub for MCP integration and serve lifecycle tests."""

    def __init__(
        self,
        *,
        me: types.User | None = None,
        authorized: bool = True,
        dialogs: list[Any] | None = None,
        entities: dict[int, Any] | None = None,
        messages_by_chat: dict[int, list[Any]] | None = None,
    ) -> None:
        self.me = me or _make_user(OWNER_ID, first_name="Owner", is_self=True)
        self.authorized = authorized
        self.dialogs = list(dialogs or [])
        self.entities: dict[int, Any] = dict(entities or {})
        self.messages_by_chat: dict[int, list[Any]] = {
            cid: sorted(msgs, key=lambda m: m.id, reverse=True)
            for cid, msgs in (messages_by_chat or {}).items()
        }
        self.handlers: list[tuple[Any, Any]] = []
        self.get_messages_calls: list[dict[str, Any]] = []
        self.send_read_acknowledge_calls: list[Any] = []
        self.read_contents_calls: list[list[int]] = []
        self.send_message_calls: list[dict[str, Any]] = []
        self.send_file_calls: list[dict[str, Any]] = []
        self.reaction_calls: list[dict[str, Any]] = []
        self.status_calls: list[bool] = []
        self.typing_calls: list[tuple[Any, Any]] = []
        self.next_msg_id: int = 500
        self.disconnected_count = 0

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        self.disconnected_count += 1

    async def is_user_authorized(self) -> bool:
        return self.authorized

    async def get_me(self) -> types.User:
        return self.me

    async def add_event_handler(self, cb: Any, builder: Any) -> None:
        self.handlers.append((cb, builder))

    async def remove_event_handler(self, cb: Any, builder: Any) -> None:
        self.handlers = [(c, b) for c, b in self.handlers if c is not cb or b is not builder]

    async def emit_update(self, update: Any) -> None:
        for cb, _ in list(self.handlers):
            await cb(update)

    async def get_entity(self, target: Any) -> Any:
        if not isinstance(target, int) and hasattr(target, "id"):
            return target
        if target in self.entities:
            return self.entities[target]
        raise ValueError(f"Unknown entity {target}")

    async def get_dialogs(self, limit: int = 50) -> list[Any]:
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
        msgs = self.messages_by_chat.get(chat_id, [])
        if offset_id and add_offset < 0:
            idx = 0
            for i, msg in enumerate(msgs):
                if msg.id < offset_id:
                    idx = i
                    break
            else:
                idx = len(msgs)
            start = max(0, idx + add_offset)
            return msgs[start : start + limit]
        if offset_id:
            filtered = [m for m in msgs if m.id < offset_id]
        else:
            filtered = list(msgs)
        return filtered[:limit]

    async def send_read_acknowledge(self, *args: Any, **kwargs: Any) -> None:
        self.send_read_acknowledge_calls.append((args, kwargs))

    async def __call__(self, request: Any) -> Any:
        if isinstance(request, UpdateStatusRequest):
            self.status_calls.append(bool(request.offline))
            return True
        if isinstance(request, SetTypingRequest):
            self.typing_calls.append((request.peer, request.action))
            return True
        if isinstance(request, SendReactionRequest):
            self.reaction_calls.append(
                {
                    "chat_id": int(request.peer),
                    "msg_id": int(request.msg_id),
                    "reaction": list(request.reaction or []),
                }
            )
            return True
        if isinstance(request, ReadMessageContentsRequest):
            self.read_contents_calls.append(list(request.id))
            return types.messages.AffectedMessages(pts=1, pts_count=len(request.id))
        raise AssertionError(f"Unexpected TL request: {request!r}")

    @contextlib.asynccontextmanager
    async def action(self, _chat_id: Any, _action_name: str) -> AsyncIterator[FakeTelethonClient]:
        yield self

    async def send_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_to: int | None = None,
    ) -> types.Message:
        self.next_msg_id += 1
        msg_id = self.next_msg_id
        self.send_message_calls.append(
            {"chat_id": chat_id, "text": text, "reply_to": reply_to, "msg_id": msg_id}
        )
        return types.Message(
            id=msg_id,
            peer_id=types.PeerUser(chat_id),
            date=datetime.fromtimestamp(1_700_005_000 + msg_id, tz=timezone.utc),
            message=text,
            out=True,
        )

    async def send_file(
        self,
        chat_id: int,
        file: Any,
        *,
        reply_to: int | None = None,
    ) -> types.Message:
        self.next_msg_id += 1
        msg_id = self.next_msg_id
        self.send_file_calls.append(
            {"chat_id": chat_id, "file": file, "reply_to": reply_to, "msg_id": msg_id}
        )
        return types.Message(
            id=msg_id,
            peer_id=types.PeerUser(chat_id),
            date=datetime.fromtimestamp(1_700_005_000 + msg_id, tz=timezone.utc),
            message="",
            out=True,
        )


def _make_settings(tmp_path: Path, **overrides: Any) -> Settings:
    defaults: dict[str, Any] = {
        "_env_file": None,
        "tg_api_id": 123456,
        "tg_api_hash": "h" * 32,
        "owner_user_id": OWNER_ID,
        "session_path": tmp_path / "telegram.session",
        "db_path": tmp_path / "messages.db",
        "mcp_secret": MCP_SECRET,
    }
    defaults.update(overrides)
    return Settings(**defaults)


@contextlib.asynccontextmanager
async def _open_mcp_session(
    app: Any,
    surface_path: str,
    token: str,
    *,
    base_url: str = "http://testserver",
) -> AsyncIterator[ClientSession]:
    headers = {"Authorization": f"Bearer {token}"}
    async with httpx2.AsyncClient(
        transport=httpx2.ASGITransport(app=app),
        base_url=base_url,
        headers=headers,
    ) as client:
        async with streamable_http_client(f"{base_url}{surface_path}", http_client=client) as (
            read_stream,
            write_stream,
        ):
            async with ClientSession(read_stream, write_stream) as session:
                await session.initialize()
                yield session


def test_create_asgi_app_requires_valid_mcp_secret(tmp_path: Path) -> None:
    store = SqliteStore(tmp_path / "messages.db")
    missing_secret_settings = _make_settings(tmp_path, mcp_secret=None)
    with pytest.raises(ValueError, match="MCP_SECRET"):
        create_asgi_app(missing_secret_settings, store)


async def test_asgi_bearer_auth_401_and_403_across_surfaces(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path, owner_user_id=None)
    # Dynamically populate owner_user_id on store/adapter even though settings.owner_user_id is None.
    fake_client = FakeTelethonClient(me=_make_user(OWNER_ID, first_name="Owner", is_self=True))

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(settings, store, client=fake_client) as adapter:
            app = create_asgi_app(settings, store, adapter=adapter)

            valid_wild = mint_token(MCP_SECRET, "*", "control")
            valid_multi = mint_token(MCP_SECRET, [101, 202], "ro")
            valid_owner = mint_token(MCP_SECRET, [OWNER_ID], "ro")
            expired_tok = mint_token(MCP_SECRET, [101], "ro", exp=1)
            wrong_secret_tok = mint_token(ALT_SECRET, "*", "control")
            payload_b64, sig_b64 = valid_wild.split(".")
            tampered_sig = f"{payload_b64}.{'A' if sig_b64[0] != 'A' else 'B'}{sig_b64[1:]}"

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://testserver",
            ) as client:
                for path in ("/mcp", "/mcp/", "/mcp/ro", "/mcp/ro/", "/mcp/dialog", "/mcp/dialog/"):
                    resp_missing = await client.post(path, json={"jsonrpc": "2.0", "id": 1})
                    assert resp_missing.status_code == 401
                    assert resp_missing.headers.get("www-authenticate") == "Bearer"

                    for bad_auth in (
                        "Basic dXNlcjpwYXNz",
                        "Bearer",
                        "Bearer not-a-jwt",
                        f"Bearer {tampered_sig}",
                        f"Bearer {wrong_secret_tok}",
                        f"Bearer {expired_tok}",
                    ):
                        for method in ("POST", "GET", "DELETE"):
                            resp = await client.request(
                                method,
                                path,
                                headers={"Authorization": bad_auth},
                                json={"jsonrpc": "2.0", "id": 1} if method == "POST" else None,
                            )
                            assert resp.status_code == 401, (method, path, bad_auth, resp.text)
                            assert resp.headers.get("www-authenticate") == "Bearer"
                            body = resp.json()
                            assert "error" in body and "detail" in body
                            assert MCP_SECRET not in resp.text
                            assert wrong_secret_tok not in resp.text
                            assert expired_tok not in resp.text

                # 403 Forbidden on /mcp/dialog (and subpaths) for wildcard or multi-chat tokens.
                for dialog_path in ("/mcp/dialog", "/mcp/dialog/", "/mcp/dialog/extra"):
                    for bad_scope_tok in (valid_wild, valid_multi):
                        for method in ("POST", "GET", "DELETE"):
                            resp = await client.request(
                                method,
                                dialog_path,
                                headers={"Authorization": f"Bearer {bad_scope_tok}"},
                                json={"jsonrpc": "2.0", "id": 1} if method == "POST" else None,
                            )
                            assert resp.status_code == 403, (method, dialog_path, resp.text)
                            assert "error" in resp.json()
                            assert bad_scope_tok not in resp.text

                # 403 Forbidden when valid token references dynamically resolved owner_user_id.
                for surface in ("/mcp", "/mcp/ro", "/mcp/dialog"):
                    resp_owner = await client.post(
                        surface,
                        headers={"Authorization": f"Bearer {valid_owner}"},
                        json={"jsonrpc": "2.0", "id": 1},
                    )
                    assert resp_owner.status_code == 403, (surface, resp_owner.text)
                    assert valid_owner not in resp_owner.text

                # Forged immutable denylist token (777000 / 42777) rejected -> 401.
                import base64
                import hashlib
                import hmac
                import json

                for denylisted_id in sorted(IMMUTABLE_DENYLIST_CHAT_IDS):
                    payload_raw = json.dumps(
                        {"chats": [denylisted_id], "mode": "control", "exp": None},
                        separators=(",", ":"),
                    ).encode("utf-8")
                    p_b64 = base64.urlsafe_b64encode(payload_raw).rstrip(b"=").decode("ascii")
                    sig = hmac.new(MCP_SECRET.encode("utf-8"), p_b64.encode("ascii"), hashlib.sha256).digest()
                    s_b64 = base64.urlsafe_b64encode(sig).rstrip(b"=").decode("ascii")
                    forged = f"{p_b64}.{s_b64}"
                    resp_deny = await client.post(
                        "/mcp",
                        headers={"Authorization": f"Bearer {forged}"},
                        json={"jsonrpc": "2.0", "id": 1},
                    )
                    assert resp_deny.status_code == 401


async def test_tools_list_schemas_and_annotations_across_all_three_surfaces(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path)
    async with SqliteStore.from_settings(settings) as store:
        app = create_asgi_app(settings, store)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        single_ro = mint_dialog_token(MCP_SECRET, 101, mode="ro")

        async with app.router.lifespan_context(app):
            # Verify both default ASGITransport host and 127.0.0.1:8765 as well as trailing slash.
            for path, base_url in (
                ("/mcp", "http://testserver"),
                ("/mcp/", "http://127.0.0.1:8765"),
            ):
                async with _open_mcp_session(app, path, wild_ro, base_url=base_url) as sess:
                    listed = await sess.list_tools()
                    by_name = {t.name: t for t in listed.tools}
                    assert set(by_name) == {
                        "get_inbox_status",
                        "read_chat",
                        "search_chat_history",
                        "get_job_status",
                        "get_style_profile",
                        "get_message_media",
                        "send_message",
                        "send_reaction",
                        "send_sticker",
                        "mark_as_read",
                        "edit_message",
                        "delete_message",
                        "leave_chat",
                        "cancel_outbound_jobs",
                        "mint_dialog_token",
                        "send_human_message",
                    }
                    assert "pause_autonomy" not in by_name
                    assert "update_contact" not in by_name
                    assert "get_pacing_history" not in by_name
                    assert "get_sticker_emoji_context" not in by_name
                    inbox_props = by_name["get_inbox_status"].input_schema["properties"]
                    assert "tags" not in inbox_props
                    assert "include_ignored" not in inbox_props
                    assert by_name["mint_dialog_token"].input_schema["properties"]["mode"].get("default") == "ro"
                    for ro_name in (
                        "get_inbox_status",
                        "read_chat",
                        "search_chat_history",
                        "get_job_status",
                        "get_style_profile",
                        "get_message_media",
                    ):
                        assert by_name[ro_name].annotations is not None
                        assert by_name[ro_name].annotations.read_only_hint is True
                    for rw_name in (
                        "send_message",
                        "send_reaction",
                        "send_sticker",
                        "mark_as_read",
                        "edit_message",
                        "delete_message",
                        "leave_chat",
                        "cancel_outbound_jobs",
                        "mint_dialog_token",
                        "send_human_message",
                    ):
                        assert by_name[rw_name].annotations is not None
                        assert by_name[rw_name].annotations.read_only_hint is False
                    for chat_scoped_name in (
                        "read_chat",
                        "search_chat_history",
                        "get_style_profile",
                        "get_message_media",
                        "send_message",
                        "send_reaction",
                        "send_sticker",
                        "mark_as_read",
                        "edit_message",
                        "delete_message",
                        "leave_chat",
                        "cancel_outbound_jobs",
                        "mint_dialog_token",
                        "send_human_message",
                    ):
                        assert "chat_id" in by_name[chat_scoped_name].input_schema["properties"]

            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                listed_ro = await sess_ro.list_tools()
                by_name_ro = {t.name: t for t in listed_ro.tools}
                assert set(by_name_ro) == {
                    "get_inbox_status",
                    "read_chat",
                    "search_chat_history",
                    "get_job_status",
                    "get_style_profile",
                    "get_message_media",
                    "get_pacing_history",
                    "get_sticker_emoji_context",
                }
                for forbidden_ro in (
                    "send_message",
                    "send_reaction",
                    "send_sticker",
                    "mark_as_read",
                    "edit_message",
                    "delete_message",
                    "leave_chat",
                    "pause_autonomy",
                    "cancel_outbound_jobs",
                    "update_contact",
                    "mint_dialog_token",
                    "send_human_message",
                ):
                    assert forbidden_ro not in by_name_ro
                for tool in listed_ro.tools:
                    assert tool.annotations is not None
                    assert tool.annotations.read_only_hint is True

            async with _open_mcp_session(app, "/mcp/dialog", single_ro) as sess_dlg:
                listed_dlg = await sess_dlg.list_tools()
                by_name_dlg = {t.name: t for t in listed_dlg.tools}
                assert set(by_name_dlg) == {
                    "read_chat",
                    "search_chat_history",
                    "get_job_status",
                    "get_message_media",
                    "send_message",
                    "send_reaction",
                    "send_sticker",
                    "mark_as_read",
                    "edit_message",
                    "delete_message",
                    "leave_chat",
                    "cancel_outbound_jobs",
                }
                assert "get_inbox_status" not in by_name_dlg
                assert "get_style_profile" not in by_name_dlg
                assert "get_pacing_history" not in by_name_dlg
                assert "get_sticker_emoji_context" not in by_name_dlg
                assert "update_contact" not in by_name_dlg
                assert "pause_autonomy" not in by_name_dlg
                assert "mint_dialog_token" not in by_name_dlg
                assert "send_human_message" not in by_name_dlg
                for ro_dlg_name in (
                    "read_chat",
                    "search_chat_history",
                    "get_job_status",
                    "get_message_media",
                ):
                    assert by_name_dlg[ro_dlg_name].annotations is not None
                    assert by_name_dlg[ro_dlg_name].annotations.read_only_hint is True
                for rw_dlg_name in (
                    "send_message",
                    "send_reaction",
                    "send_sticker",
                    "mark_as_read",
                    "edit_message",
                    "delete_message",
                    "cancel_outbound_jobs",
                ):
                    assert by_name_dlg[rw_dlg_name].annotations is not None
                    assert by_name_dlg[rw_dlg_name].annotations.read_only_hint is False
                for tool in listed_dlg.tools:
                    assert "chat_id" not in tool.input_schema.get("properties", {})
                    assert "chat_id" not in str(tool.input_schema)


async def test_multi_chat_surfaces_behavior_enrichment_backfill_and_isolation(
    tmp_path: Path,
) -> None:
    clock = FakeClock(mono=2000.0, wall=1_700_005_000.0)
    settings = _make_settings(tmp_path, startup_sync_messages=2)

    alice = _make_user(
        101,
        first_name="Alice",
        username="alice_u",
        status=types.UserStatusOnline(expires=None),
    )
    bob = _make_user(
        202,
        first_name="Bob",
        username="bob_u",
        status=types.UserStatusOffline(
            was_online=datetime.fromtimestamp(1_700_004_000, tz=timezone.utc)
        ),
    )
    charlie = _make_user(303, first_name="Charlie", username="charlie_u")

    alice_msgs = [_make_msg(101, mid, text=f"alice msg {mid}", ts=1_700_001_000 + mid) for mid in range(1, 11)]
    bob_msgs = [
        _make_msg(202, 1, out=False, text="older bob message", ts=1_700_002_001),
        _make_msg(202, 2, out=False, text="Meeting about contract Friday", ts=1_700_002_002),
        _make_msg(202, 3, out=False, text="ok", ts=1_700_002_003),
    ]

    fake_client = FakeTelethonClient(
        me=_make_user(
            OWNER_ID,
            first_name="Owner",
            is_self=True,
            status=types.UserStatusOnline(expires=None),
        ),
        dialogs=[
            _make_dialog(alice, read_inbox_max_id=8),
            _make_dialog(bob, read_inbox_max_id=1),
            _make_dialog(charlie, read_inbox_max_id=0),
        ],
        entities={101: alice, 202: bob, 303: charlie},
        messages_by_chat={101: alice_msgs, 202: bob_msgs},
    )

    async with SqliteStore.from_settings(settings) as store:
        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            await adapter.sync_startup_dialogs()

            # Outbound jobs across different chats for isolation testing.
            await store.create_outbound_job(
                OutboundJobRecord(
                    job_id="job-101",
                    chat_id=101,
                    job_type="send_message",
                    bubbles=[OutboundBubble(text="On it")],
                    status="queued",
                    created_at=1_700_004_900,
                    updated_at=1_700_004_900,
                )
            )
            await store.create_outbound_job(
                OutboundJobRecord(
                    job_id="job-202",
                    chat_id=202,
                    job_type="send_message",
                    bubbles=[OutboundBubble(text="Secret")],
                    status="in_progress",
                    created_at=1_700_004_950,
                    updated_at=1_700_004_950,
                )
            )

            # Live typing + manual activity in EphemeralState.
            await fake_client.emit_update(
                types.UpdateUserTyping(user_id=101, action=types.SendMessageTypingAction())
            )
            adapter.ephemeral.record_human_activity(202, wall_ts=1_700_005_000)

            app = create_asgi_app(settings, store, adapter=adapter)

            wild_ro = mint_token(MCP_SECRET, "*", "ro")
            wild_rw = mint_token(MCP_SECRET, "*", "rw")
            wild_control = mint_token(MCP_SECRET, "*", "control")
            scoped_101_control = mint_token(MCP_SECRET, [101], "control")
            scoped_101_ro = mint_token(MCP_SECRET, [101], "ro")

            async with app.router.lifespan_context(app):
                # 1. Wildcard /mcp/ro get_inbox_status filters + live enrichment.
                async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                    res_all = await sess_ro.call_tool("get_inbox_status", {})
                    assert not res_all.is_error
                    data_all = res_all.structured_content
                    assert data_all["owner_status"] == "online"
                    assert data_all["owner_active_recently"] is True
                    assert data_all["last_human_activity_at"] == 1_700_005_000
                    by_cid = {d["chat_id"]: d for d in data_all["dialogs"]}
                    assert set(by_cid) == {101, 202, 303}
                    for retired in ("tags", "external_peer_id", "allow_write", "autonomy_paused", "ignored", "typing_patience"):
                        assert retired not in by_cid[101]
                    assert by_cid[101]["online_status"] == "online"
                    assert by_cid[101]["is_typing"] is True
                    assert by_cid[101]["unread_count"] == 2
                    assert by_cid[202]["online_status"] == "offline"
                    assert by_cid[202]["last_seen"] == 1_700_004_000
                    assert by_cid[202]["human_active_in_chat_recently"] is True

                    # Filter by since, unread_only, chat_ids.
                    res_since = await sess_ro.call_tool(
                        "get_inbox_status", {"since": 1_700_002_000}
                    )
                    assert [d["chat_id"] for d in res_since.structured_content["dialogs"]] == [202]

                    res_unread = await sess_ro.call_tool(
                        "get_inbox_status", {"unread_only": True}
                    )
                    assert {d["chat_id"] for d in res_unread.structured_content["dialogs"]} == {101, 202}

                    # Pagination via cursor + include_preview/preview_chars.
                    page1 = await sess_ro.call_tool(
                        "get_inbox_status",
                        {"limit": 1, "preview_chars": 8},
                    )
                    assert len(page1.structured_content["dialogs"]) == 1
                    assert len(page1.structured_content["dialogs"][0]["last_message_preview"]) <= 8
                    assert page1.structured_content["next_cursor"] is not None
                    page2 = await sess_ro.call_tool(
                        "get_inbox_status",
                        {
                            "limit": 5,
                            "cursor": page1.structured_content["next_cursor"],
                            "include_preview": False,
                        },
                    )
                    assert len(page2.structured_content["dialogs"]) == 2
                    assert all(d["last_message_preview"] is None for d in page2.structured_content["dialogs"])
                    all_cids = {d["chat_id"] for d in page1.structured_content["dialogs"] + page2.structured_content["dialogs"]}
                    assert all_cids == {101, 202, 303}

                    # Search on /mcp/ro (FTS5 >=3 chars + <3 chars fallback).
                    res_fts = await sess_ro.call_tool(
                        "search_chat_history", {"chat_id": 202, "query": "contract"}
                    )
                    assert not res_fts.is_error
                    assert len(res_fts.structured_content["matches"]) == 1
                    assert res_fts.structured_content["matches"][0]["msg_id"] == 2

                    res_short = await sess_ro.call_tool(
                        "search_chat_history", {"chat_id": 202, "query": "ok"}
                    )
                    assert not res_short.is_error
                    assert [m["msg_id"] for m in res_short.structured_content["matches"]] == [3]

                    # Forward-cursor read_chat on /mcp/ro skips ensure_older_history and paginates ascending.
                    ensure_calls_ro: list[dict[str, Any]] = []
                    orig_ensure = adapter.ensure_older_history

                    async def _spy_ensure(
                        chat_id: int,
                        *,
                        before_msg_id: int | None = None,
                        around_msg_id: int | None = None,
                        limit: int = 30,
                    ) -> int:
                        ensure_calls_ro.append(
                            {
                                "chat_id": chat_id,
                                "before_msg_id": before_msg_id,
                                "around_msg_id": around_msg_id,
                                "limit": limit,
                            }
                        )
                        return await orig_ensure(
                            chat_id,
                            before_msg_id=before_msg_id,
                            around_msg_id=around_msg_id,
                            limit=limit,
                        )

                    adapter.ensure_older_history = _spy_ensure  # type: ignore[method-assign]
                    try:
                        # Startup sync only cached Bob's latest 2 messages [2, 3]; msg 1 remains unbackfilled.
                        ro_fwd_1 = await sess_ro.call_tool(
                            "read_chat", {"chat_id": 202, "limit": 1, "after_msg_id": 0}
                        )
                        assert not ro_fwd_1.is_error
                        assert ensure_calls_ro == []
                        d1 = ro_fwd_1.structured_content
                        assert [m["msg_id"] for m in d1["messages"]] == [2]
                        assert d1["has_more"] is True
                        assert d1["next_after_msg_id"] == 2
                        assert d1["next_before_msg_id"] is None

                        ro_fwd_2 = await sess_ro.call_tool(
                            "read_chat",
                            {"chat_id": 202, "limit": 2, "after_msg_id": d1["next_after_msg_id"]},
                        )
                        assert not ro_fwd_2.is_error
                        assert ensure_calls_ro == []
                        d2 = ro_fwd_2.structured_content
                        assert [m["msg_id"] for m in d2["messages"]] == [3]
                        assert d2["has_more"] is False
                        assert d2["next_after_msg_id"] is None
                        assert d2["next_before_msg_id"] is None
                    finally:
                        adapter.ensure_older_history = orig_ensure  # type: ignore[method-assign]

                # 2. Scoped token [101] cannot discover 202 via get_inbox_status or read/search/job.
                async with _open_mcp_session(app, "/mcp", scoped_101_ro) as sess_scoped:
                    res_scoped_inbox = await sess_scoped.call_tool("get_inbox_status", {})
                    assert [d["chat_id"] for d in res_scoped_inbox.structured_content["dialogs"]] == [101]

                    res_intersect = await sess_scoped.call_tool(
                        "get_inbox_status", {"chat_ids": [101, 202]}
                    )
                    assert [d["chat_id"] for d in res_intersect.structured_content["dialogs"]] == [101]

                    res_disjoint = await sess_scoped.call_tool(
                        "get_inbox_status", {"chat_ids": [202]}
                    )
                    assert res_disjoint.structured_content["dialogs"] == []

                    # read_chat(101, limit=6) triggers lazy backfill without send_read_acknowledge!
                    before_calls = len(fake_client.get_messages_calls)
                    res_read_101 = await sess_scoped.call_tool(
                        "read_chat", {"chat_id": 101, "limit": 6}
                    )
                    assert not res_read_101.is_error
                    assert len(fake_client.get_messages_calls) > before_calls
                    assert fake_client.send_read_acknowledge_calls == []
                    read_data = res_read_101.structured_content
                    assert read_data["chat_id"] == 101
                    assert read_data["online_status"] == "online"
                    assert read_data["is_typing"] is True
                    assert [m["msg_id"] for m in read_data["messages"]] == [5, 6, 7, 8, 9, 10]
                    assert read_data["has_more"] is True
                    assert read_data["next_before_msg_id"] == 5

                    # before_msg_id=5 lazy backfills the oldest messages (1..4).
                    res_before = await sess_scoped.call_tool(
                        "read_chat", {"chat_id": 101, "limit": 5, "before_msg_id": 5}
                    )
                    assert not res_before.is_error
                    assert [m["msg_id"] for m in res_before.structured_content["messages"]] == [1, 2, 3, 4]
                    assert fake_client.send_read_acknowledge_calls == []

                    # around_msg_id=5 centers window around msg 5.
                    res_around = await sess_scoped.call_tool(
                        "read_chat", {"chat_id": 101, "limit": 5, "around_msg_id": 5}
                    )
                    assert not res_around.is_error
                    assert [m["msg_id"] for m in res_around.structured_content["messages"]] == [3, 4, 5, 6, 7]
                    assert res_around.structured_content["next_after_msg_id"] is None

                    # after_msg_id forward pagination on /mcp skips ensure_older_history & RPCs.
                    ensure_calls_mcp: list[int] = []
                    orig_ensure_mcp = adapter.ensure_older_history

                    async def _spy_ensure_mcp(chat_id: int, **kwargs: Any) -> int:
                        ensure_calls_mcp.append(chat_id)
                        return await orig_ensure_mcp(chat_id, **kwargs)

                    adapter.ensure_older_history = _spy_ensure_mcp  # type: ignore[method-assign]
                    try:
                        calls_before_fwd = len(fake_client.get_messages_calls)
                        res_after_1 = await sess_scoped.call_tool(
                            "read_chat", {"chat_id": 101, "limit": 2, "after_msg_id": 6}
                        )
                        assert not res_after_1.is_error
                        assert ensure_calls_mcp == []
                        assert len(fake_client.get_messages_calls) == calls_before_fwd
                        a1 = res_after_1.structured_content
                        assert [m["msg_id"] for m in a1["messages"]] == [7, 8]
                        assert a1["has_more"] is True
                        assert a1["next_after_msg_id"] == 8
                        assert a1["next_before_msg_id"] is None

                        res_after_2 = await sess_scoped.call_tool(
                            "read_chat", {"chat_id": 101, "limit": 2, "after_msg_id": a1["next_after_msg_id"]}
                        )
                        assert not res_after_2.is_error
                        assert ensure_calls_mcp == []
                        a2 = res_after_2.structured_content
                        assert [m["msg_id"] for m in a2["messages"]] == [9, 10]
                        assert a2["has_more"] is False
                        assert a2["next_after_msg_id"] is None
                        assert a2["next_before_msg_id"] is None

                        res_after_empty = await sess_scoped.call_tool(
                            "read_chat", {"chat_id": 101, "limit": 5, "after_msg_id": 10}
                        )
                        assert not res_after_empty.is_error
                        assert ensure_calls_mcp == []
                        assert res_after_empty.structured_content["messages"] == []
                        assert res_after_empty.structured_content["has_more"] is False
                        assert res_after_empty.structured_content["next_after_msg_id"] is None
                    finally:
                        adapter.ensure_older_history = orig_ensure_mcp  # type: ignore[method-assign]

                    # Mutual-exclusion & bool guards fail cleanly as tool errors.
                    for bad_read_args in (
                        {"chat_id": 101, "before_msg_id": 5, "around_msg_id": 5},
                        {"chat_id": 101, "before_msg_id": 5, "after_msg_id": 5},
                        {"chat_id": 101, "around_msg_id": 5, "after_msg_id": 5},
                        {"chat_id": 101, "before_msg_id": 5, "around_msg_id": 5, "after_msg_id": 5},
                        {"chat_id": 101, "after_msg_id": True},
                        {"chat_id": True},
                    ):
                        err_read = await sess_scoped.call_tool("read_chat", bad_read_args)
                        assert err_read.is_error

                    # Unauthorized chat_id=202 rejected across read_chat & search_chat_history.
                    err_read_202 = await sess_scoped.call_tool("read_chat", {"chat_id": 202})
                    assert err_read_202.is_error

                    err_search_202 = await sess_scoped.call_tool(
                        "search_chat_history", {"chat_id": 202, "query": "contract"}
                    )
                    assert err_search_202.is_error

                    # get_job_status: own chat works; cross-chat and missing yield identical error.
                    res_job_101 = await sess_scoped.call_tool("get_job_status", {"job_id": "job-101"})
                    assert not res_job_101.is_error
                    assert res_job_101.structured_content["chat_id"] == 101

                    err_job_202 = await sess_scoped.call_tool("get_job_status", {"job_id": "job-202"})
                    err_job_missing = await sess_scoped.call_tool(
                        "get_job_status", {"job_id": "nonexistent-job"}
                    )
                    assert err_job_202.is_error
                    assert err_job_missing.is_error
                    assert err_job_202.content[0].text == err_job_missing.content[0].text

                    # ro token cannot call cancel_outbound_jobs.
                    err_cancel_ro = await sess_scoped.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 101}
                    )
                    assert err_cancel_ro.is_error

                # 3. rw token also cannot call cancel_outbound_jobs on /mcp; wildcard control blocks denylisted IDs.
                async with _open_mcp_session(app, "/mcp", wild_rw) as sess_rw:
                    err_cancel_rw = await sess_rw.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 101}
                    )
                    assert err_cancel_rw.is_error

                async with _open_mcp_session(app, "/mcp", wild_control) as sess_control:
                    for blocked in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID):
                        err_blocked = await sess_control.call_tool("read_chat", {"chat_id": blocked})
                        assert err_blocked.is_error

                # 4. Scoped control token acts on authorized chat 101, fails on unauthorized chat 202.
                async with _open_mcp_session(app, "/mcp", scoped_101_control) as sess_scontrol:
                    res_cancel = await sess_scontrol.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 101, "reason": "control check"}
                    )
                    assert not res_cancel.is_error
                    assert res_cancel.structured_content == {
                        "status": "cancelled",
                        "chat_id": 101,
                        "cancelled_jobs": 1,
                        "closed_viewport": False,
                    }

                    err_cancel_202 = await sess_scontrol.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 202}
                    )
                    assert err_cancel_202.is_error

                j101 = await store.get_outbound_job("job-101")
                j202 = await store.get_outbound_job("job-202")
                assert j101 is not None and j101.status == "cancelled"
                assert j202 is not None and j202.status == "in_progress"


async def test_dialog_surface_single_chat_binding_backfill_and_job_isolation(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path)
    alice = _make_user(
        101,
        first_name="Alice",
        status=types.UserStatusRecently(),
    )
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice},
        messages_by_chat={
            101: [_make_msg(101, mid, text=f"alice secret {mid}", ts=1_700_000_000 + mid) for mid in range(1, 8)]
        },
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice")
        await store.upsert_contact(202, display_name="Bob")
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=7,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="alice secret 7",
                    timestamp=1_700_000_007,
                    ingested_at=1_700_000_007,
                ),
                MessageRecord(
                    chat_id=202,
                    msg_id=1,
                    sender_id=202,
                    is_outgoing=False,
                    origin="peer",
                    text="bob secret keyword",
                    timestamp=1_700_000_010,
                    ingested_at=1_700_000_010,
                ),
            ]
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="dlg-job-101",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="Hello")],
                status="queued",
                created_at=1_700_000_020,
                updated_at=1_700_000_020,
            )
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="dlg-job-202",
                chat_id=202,
                job_type="send_message",
                bubbles=[OutboundBubble(text="Other")],
                status="queued",
                created_at=1_700_000_025,
                updated_at=1_700_000_025,
            )
        )

        async with TelegramAdapter(settings, store, client=fake_client) as adapter:
            await fake_client.emit_update(
                types.UpdateUserStatus(user_id=101, status=types.UserStatusRecently())
            )
            await fake_client.emit_update(
                types.UpdateUserTyping(user_id=101, action=types.SendMessageTypingAction())
            )
            app = create_asgi_app(settings, store, adapter=adapter)
            dlg_tok = mint_dialog_token(MCP_SECRET, 101, mode="rw")

            async with app.router.lifespan_context(app):
                async with _open_mcp_session(app, "/mcp/dialog", dlg_tok) as sess:
                    # read_chat without chat_id binds to 101 and triggers lazy backfill.
                    res_read = await sess.call_tool("read_chat", {"limit": 5})
                    assert not res_read.is_error
                    assert fake_client.send_read_acknowledge_calls == []
                    data = res_read.structured_content
                    assert data["chat_id"] == 101
                    assert data["online_status"] == "recently"
                    assert data["is_typing"] is True
                    assert [m["msg_id"] for m in data["messages"]] == [3, 4, 5, 6, 7]
                    assert data["next_after_msg_id"] is None

                    # Forward-cursor read_chat on /mcp/dialog skips ensure_older_history and stays chat_id-free.
                    listed_tools = await sess.list_tools()
                    dlg_read_schema = next(t for t in listed_tools.tools if t.name == "read_chat").input_schema
                    assert "after_msg_id" in dlg_read_schema["properties"]
                    assert "chat_id" not in dlg_read_schema["properties"]

                    ensure_calls_dlg: list[int] = []
                    orig_ensure_dlg = adapter.ensure_older_history

                    async def _spy_ensure_dlg(chat_id: int, **kwargs: Any) -> int:
                        ensure_calls_dlg.append(chat_id)
                        return await orig_ensure_dlg(chat_id, **kwargs)

                    adapter.ensure_older_history = _spy_ensure_dlg  # type: ignore[method-assign]
                    try:
                        calls_before_dlg_fwd = len(fake_client.get_messages_calls)
                        dlg_fwd_1 = await sess.call_tool("read_chat", {"limit": 2, "after_msg_id": 4})
                        assert not dlg_fwd_1.is_error
                        assert ensure_calls_dlg == []
                        assert len(fake_client.get_messages_calls) == calls_before_dlg_fwd
                        df1 = dlg_fwd_1.structured_content
                        assert df1["chat_id"] == 101
                        assert [m["msg_id"] for m in df1["messages"]] == [5, 6]
                        assert df1["has_more"] is True
                        assert df1["next_after_msg_id"] == 6
                        assert df1["next_before_msg_id"] is None

                        dlg_fwd_2 = await sess.call_tool(
                            "read_chat", {"limit": 2, "after_msg_id": df1["next_after_msg_id"]}
                        )
                        assert not dlg_fwd_2.is_error
                        assert ensure_calls_dlg == []
                        df2 = dlg_fwd_2.structured_content
                        assert [m["msg_id"] for m in df2["messages"]] == [7]
                        assert df2["has_more"] is False
                        assert df2["next_after_msg_id"] is None
                        assert df2["next_before_msg_id"] is None

                        dlg_err_mutex = await sess.call_tool(
                            "read_chat", {"before_msg_id": 5, "after_msg_id": 5}
                        )
                        assert dlg_err_mutex.is_error
                        dlg_err_bool = await sess.call_tool("read_chat", {"after_msg_id": False})
                        assert dlg_err_bool.is_error
                    finally:
                        adapter.ensure_older_history = orig_ensure_dlg  # type: ignore[method-assign]

                    # search_chat_history searches strictly within 101; never sees 202.
                    res_hit = await sess.call_tool("search_chat_history", {"query": "secret"})
                    assert not res_hit.is_error
                    assert res_hit.structured_content["chat_id"] == 101
                    assert all("alice" in m["text"] for m in res_hit.structured_content["matches"])

                    res_miss = await sess.call_tool("search_chat_history", {"query": "bob"})
                    assert not res_miss.is_error
                    assert res_miss.structured_content["matches"] == []

                    # get_job_status allows job-101 and uniformly rejects job-202 and missing.
                    res_job = await sess.call_tool("get_job_status", {"job_id": "dlg-job-101"})
                    assert not res_job.is_error
                    assert res_job.structured_content["chat_id"] == 101

                    err_cross = await sess.call_tool("get_job_status", {"job_id": "dlg-job-202"})
                    err_missing = await sess.call_tool("get_job_status", {"job_id": "unknown-id"})
                    assert err_cross.is_error
                    assert err_missing.is_error
                    assert err_cross.content[0].text == err_missing.content[0].text

                    # Passing unexpected chat_id=202 cannot access 202; server strictly binds token chat_id=101.
                    res_injected_arg = await sess.call_tool("read_chat", {"chat_id": 202})
                    assert not res_injected_arg.is_error
                    assert res_injected_arg.structured_content["chat_id"] == 101


def test_cli_serve_validation_secrets_and_fail_closed_session(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # 1. Invalid --host / --port fail closed with exit code 1.
    env_ok = tmp_path / ".env"
    session_file = tmp_path / "telegram.session"
    db_file = tmp_path / "messages.db"
    env_ok.write_text(
        "\n".join(
            [
                "TG_API_ID=123456",
                "TG_API_HASH=" + ("h" * 32),
                "OWNER_USER_ID=999000",
                f"SESSION_PATH={session_file}",
                f"DB_PATH={db_file}",
                f"MCP_SECRET={MCP_SECRET}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    assert cli.main(["--env-file", str(env_ok), "serve", "--host", "   "]) == 1
    assert "--host" in capsys.readouterr().err

    for bad_port in ("0", "65536", "-1"):
        assert cli.main(["--env-file", str(env_ok), "serve", "--port", bad_port]) == 1
        assert "--port" in capsys.readouterr().err

    # 2. Short MCP_SECRET never leaks rejected secret in stderr.
    bad_secret = "too-short-secret"
    bad_env = tmp_path / "bad.env"
    bad_env.write_text(f"MCP_SECRET={bad_secret}\n", encoding="utf-8")
    assert cli.main(["--env-file", str(bad_env), "serve"]) == 1
    err_secret = capsys.readouterr().err
    assert bad_secret not in err_secret
    assert "32 bytes" in err_secret

    # 3. Missing MCP_SECRET or missing Telethon credentials fail closed.
    no_secret_env = tmp_path / "no_secret.env"
    no_secret_env.write_text(
        "TG_API_ID=123456\nTG_API_HASH=" + ("h" * 32) + "\n",
        encoding="utf-8",
    )
    assert cli.main(["--env-file", str(no_secret_env), "serve"]) == 1
    assert "MCP_SECRET" in capsys.readouterr().err

    no_tg_env = tmp_path / "no_tg.env"
    no_tg_env.write_text(f"MCP_SECRET={MCP_SECRET}\n", encoding="utf-8")
    assert cli.main(["--env-file", str(no_tg_env), "serve"]) == 1
    assert "TG_API_ID" in capsys.readouterr().err

    # 4. Missing .session file fails closed with exit code 1.
    assert cli.main(["--env-file", str(env_ok), "serve"]) == 1
    assert "session file not found" in capsys.readouterr().err

    # 5. Unauthorized .session fails closed without calling uvicorn.Server.serve.
    session_file.write_bytes(b"session-placeholder")
    fake_unauth_client = FakeTelethonClient(authorized=False)
    monkeypatch.setattr("tg_cadence.tg_client.TelegramClient", lambda *a, **kw: fake_unauth_client)
    assert cli.main(["--env-file", str(env_ok), "serve"]) == 1
    assert "not authorized" in capsys.readouterr().err
    assert fake_unauth_client.disconnected_count == 1


def test_cli_serve_lifecycle_ordering_and_clean_teardown(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events_log: list[Any] = []
    session_file = tmp_path / "telegram.session"
    session_file.write_bytes(b"session")
    db_file = tmp_path / "messages.db"
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "TG_API_ID=123456",
                "TG_API_HASH=" + ("h" * 32),
                "OWNER_USER_ID=999000",
                f"SESSION_PATH={session_file}",
                f"DB_PATH={db_file}",
                f"MCP_SECRET={MCP_SECRET}",
                "MCP_HOST=127.0.0.1",
                "MCP_PORT=8765",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    class SpyStore:
        def __init__(self) -> None:
            self.owner_user_id: int | None = 999_000

        async def connect(self) -> None:
            events_log.append("store.connect")

        async def close(self) -> None:
            events_log.append("store.close")

    class SpyAdapter:
        def __init__(self, settings: Settings, store: Any) -> None:
            self.settings = settings
            self.store = store
            self.owner_user_id = 999_000

        async def connect(self) -> None:
            events_log.append("adapter.connect")

        async def sync_startup_dialogs(self) -> int:
            events_log.append("adapter.sync_startup_dialogs")
            return 2

        async def close(self) -> None:
            events_log.append("adapter.close")

    close_error: RuntimeError | None = None

    class SpyHumanizer:
        def __init__(self, settings: Settings, store: Any, adapter: Any) -> None:
            self.settings = settings
            self.store = store
            self.adapter = adapter

        async def start(self) -> list[Any]:
            events_log.append("humanizer.start")
            return []

        async def close(self) -> None:
            events_log.append("humanizer.close")
            if close_error is not None:
                raise close_error

    class SpyServer:
        def __init__(self, config: Any) -> None:
            self.config = config
            events_log.append(("uvicorn.Config", config.host, config.port, config.log_level))

        async def serve(self) -> None:
            events_log.append("uvicorn.serve")

    sentinel_app = object()

    def spy_create_asgi_app(
        settings: Settings,
        store: Any,
        adapter: Any = None,
        humanizer: Any = None,
        host: str | None = None,
        port: int | None = None,
    ) -> Any:
        events_log.append(("create_asgi_app", adapter is not None, humanizer is not None, host, port))
        return sentinel_app

    monkeypatch.setattr("tg_cadence.cli.SqliteStore.from_settings", lambda s: SpyStore())
    monkeypatch.setattr("tg_cadence.cli.tg_client.TelegramAdapter", SpyAdapter)
    monkeypatch.setattr("tg_cadence.cli.Humanizer", SpyHumanizer)
    monkeypatch.setattr("tg_cadence.cli.mcp_server.create_asgi_app", spy_create_asgi_app)
    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", SpyServer)

    rc = cli.main(["--env-file", str(env_file), "serve", "--host", "0.0.0.0", "--port", "9988"])
    assert rc == 0
    assert events_log == [
        "store.connect",
        "adapter.connect",
        "adapter.sync_startup_dialogs",
        "humanizer.start",
        ("create_asgi_app", True, True, "0.0.0.0", 9988),
        ("uvicorn.Config", "0.0.0.0", 9988, "info"),
        "uvicorn.serve",
        "humanizer.close",
        "adapter.close",
        "store.close",
    ]

    # Also verify fallback to Settings defaults and cleanup on CancelledError.
    events_log.clear()

    class CancellingServer:
        def __init__(self, config: Any) -> None:
            events_log.append(("uvicorn.Config", config.host, config.port, config.log_level))

        async def serve(self) -> None:
            events_log.append("uvicorn.serve")
            raise asyncio.CancelledError

    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", CancellingServer)
    settings = _make_settings(tmp_path, session_path=session_file, db_path=db_file)
    with pytest.raises(asyncio.CancelledError):
        asyncio.run(cli._run_serve(settings))

    assert events_log == [
        "store.connect",
        "adapter.connect",
        "adapter.sync_startup_dialogs",
        "humanizer.start",
        ("create_asgi_app", True, True, "127.0.0.1", 8765),
        ("uvicorn.Config", "127.0.0.1", 8765, "info"),
        "uvicorn.serve",
        "humanizer.close",
        "adapter.close",
        "store.close",
    ]

    # Verify adapter.close and store.close still run even when humanizer.close raises.
    events_log.clear()
    close_error = RuntimeError("humanizer close boom")
    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", SpyServer)
    with pytest.raises(RuntimeError, match="humanizer close boom"):
        asyncio.run(cli._run_serve(settings))

    assert events_log == [
        "store.connect",
        "adapter.connect",
        "adapter.sync_startup_dialogs",
        "humanizer.start",
        ("create_asgi_app", True, True, "127.0.0.1", 8765),
        ("uvicorn.Config", "127.0.0.1", 8765, "info"),
        "uvicorn.serve",
        "humanizer.close",
        "adapter.close",
        "store.close",
    ]


def test_cli_serve_wires_real_asgi_app_end_to_end(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session_file = tmp_path / "telegram.session"
    session_file.write_bytes(b"session")
    db_file = tmp_path / "messages.db"
    env_file = tmp_path / ".env"
    env_file.write_text(
        "\n".join(
            [
                "TG_API_ID=123456",
                "TG_API_HASH=" + ("h" * 32),
                "OWNER_USER_ID=999000",
                f"SESSION_PATH={session_file}",
                f"DB_PATH={db_file}",
                f"MCP_SECRET={MCP_SECRET}",
            ]
        )
        + "\n",
        encoding="utf-8",
    )

    alice = _make_user(101, first_name="Alice", username="alice_srv")
    fake_client = FakeTelethonClient(
        dialogs=[_make_dialog(alice, read_inbox_max_id=1)],
        entities={101: alice},
        messages_by_chat={101: [_make_msg(101, 1, text="serve boot hello", ts=1_700_000_001)]},
    )
    served_apps: list[Any] = []

    class CapturingServer:
        def __init__(self, config: Any) -> None:
            self.config = config

        async def serve(self) -> None:
            app = self.config.app
            served_apps.append(app)
            # Exercise the live Starlette app produced inside `serve` before teardown.
            tok = mint_token(MCP_SECRET, "*", "ro")
            async with app.router.lifespan_context(app):
                async with _open_mcp_session(app, "/mcp/ro", tok) as sess:
                    inbox = await sess.call_tool("get_inbox_status", {})
                    assert not inbox.is_error
                    assert [d["chat_id"] for d in inbox.structured_content["dialogs"]] == [101]

    monkeypatch.setattr("tg_cadence.tg_client.TelegramClient", lambda *a, **kw: fake_client)
    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", CapturingServer)

    assert cli.main(["--env-file", str(env_file), "serve"]) == 0
    assert len(served_apps) == 1
    assert fake_client.disconnected_count == 1


async def test_mcp_write_tools_send_message_mark_as_read_cancel_jobs_multi_and_dialog(
    tmp_path: Path,
) -> None:
    clock = VirtualClock(start_mono=5000.0, start_wall=1_700_010_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_w")
    bob = _make_user(202, first_name="Bob", username="bob_w")
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice, 202: bob},
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(
            101,
            display_name="Alice",
            read_inbox_max_id=5,
            now=int(clock.wall_time()),
        )
        await store.upsert_contact(
            202,
            display_name="Bob",
            read_inbox_max_id=10,
            now=int(clock.wall_time()),
        )
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=6,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="Ping from Alice",
                    timestamp=int(clock.wall_time()) - 20,
                    ingested_at=int(clock.wall_time()) - 20,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=7,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="Are you there?",
                    timestamp=int(clock.wall_time()) - 10,
                    ingested_at=int(clock.wall_time()) - 10,
                ),
                MessageRecord(
                    chat_id=202,
                    msg_id=11,
                    sender_id=202,
                    is_outgoing=False,
                    origin="peer",
                    text="Unread from Bob 1",
                    timestamp=int(clock.wall_time()) - 15,
                    ingested_at=int(clock.wall_time()) - 15,
                ),
                MessageRecord(
                    chat_id=202,
                    msg_id=12,
                    sender_id=202,
                    is_outgoing=False,
                    origin="peer",
                    text="Unread from Bob 2",
                    timestamp=int(clock.wall_time()) - 5,
                    ingested_at=int(clock.wall_time()) - 5,
                ),
            ]
        )

        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=rng,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_rw = mint_token(MCP_SECRET, "*", "rw")
                wild_control = mint_token(MCP_SECRET, "*", "control")
                dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")

                async with app.router.lifespan_context(app):
                    # 1. /mcp single-string send_message with patience, reply_to_msg_id, mark_read=True
                    async with _open_mcp_session(app, "/mcp", wild_rw) as sess:
                        queued = await sess.call_tool(
                            "send_message",
                            {"chat_id": 101, "bubbles": [{"text": "Yes, right here!", "reply_to_msg_id": 7}], "mark_read": True, "patience": 0.25},
                        )
                        assert not queued.is_error
                        q_data = queued.structured_content
                        assert q_data["status"] == "queued"
                        assert q_data["queue_position"] == 1
                        job_id_1 = q_data["job_id"]

                        # Reflected in get_job_status and read_chat.active_outbound_job immediately.
                        job_now = await sess.call_tool("get_job_status", {"job_id": job_id_1})
                        assert not job_now.is_error
                        assert job_now.structured_content["status"] in {"queued", "in_progress"}
                        assert job_now.structured_content["patience"] == 0.25
                        assert "reply_to_msg_id" not in job_now.structured_content
                        assert job_now.structured_content["bubbles"] == [
                            {"text": "Yes, right here!", "reply_to_msg_id": 7}
                        ]

                        read_now = await sess.call_tool("read_chat", {"chat_id": 101})
                        assert not read_now.is_error
                        assert read_now.structured_content["active_outbound_job"]["job_id"] == job_id_1

                        # Advance virtual clock until send_message finishes.
                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_message_calls) == 1
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        await clock.flush()

                        assert fake_client.send_message_calls[0]["chat_id"] == 101
                        assert fake_client.send_message_calls[0]["text"] == "Yes, right here!"
                        assert fake_client.send_message_calls[0]["reply_to"] == 7
                        assert len(fake_client.send_read_acknowledge_calls) == 1
                        ack_args, ack_kwargs = fake_client.send_read_acknowledge_calls[0]
                        assert ack_args == (101,)
                        assert ack_kwargs == {"max_id": 7}

                        job_done = await sess.call_tool("get_job_status", {"job_id": job_id_1})
                        assert job_done.structured_content["status"] == "sent"
                        assert len(job_done.structured_content["sent_msg_ids"]) == 1

                        # mark_as_read on /mcp advances read_inbox_max_id and decreases unread_count.
                        read_before_202 = await sess.call_tool("read_chat", {"chat_id": 202})
                        assert read_before_202.structured_content["unread_count"] == 2

                        mar_res = await sess.call_tool(
                            "mark_as_read",
                            {"chat_id": 202, "up_to_msg_id": 12},
                        )
                        assert not mar_res.is_error
                        assert mar_res.structured_content["status"] == "queued"
                        mar_job_id = mar_res.structured_content["job_id"]

                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_read_acknowledge_calls) == 2
                                and humanizer._chats[202].active_job is None
                            )
                        )
                        await clock.flush()

                        mar_done = await sess.call_tool("get_job_status", {"job_id": mar_job_id})
                        assert mar_done.structured_content["status"] == "completed"
                        c202 = await store.get_contact(202)
                        assert c202 is not None and c202.read_inbox_max_id == 12
                        read_after_202 = await sess.call_tool("read_chat", {"chat_id": 202})
                        assert read_after_202.structured_content["unread_count"] == 0

                    # 2. /mcp/dialog multi-bubble send_message, partial abort -> last_aborted_draft, mark_as_read, pause_autonomy
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg:
                        # mark_as_read on /mcp/dialog (no chat_id)
                        await store.upsert_message(
                            MessageRecord(
                                chat_id=101,
                                msg_id=8,
                                sender_id=101,
                                is_outgoing=False,
                                origin="peer",
                                text="One more message",
                                timestamp=int(clock.wall_time()),
                                ingested_at=int(clock.wall_time()),
                            )
                        )
                        dlg_mar = await sess_dlg.call_tool("mark_as_read", {"up_to_msg_id": 8})
                        assert not dlg_mar.is_error
                        assert dlg_mar.structured_content["status"] == "queued"
                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_read_acknowledge_calls) == 3
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        await clock.flush()
                        c101_mar = await store.get_contact(101)
                        assert c101_mar is not None and c101_mar.read_inbox_max_id == 8

                        # Multi-bubble send_message on /mcp/dialog -> abort after bubble 1 on peer message
                        dlg_send = await sess_dlg.call_tool(
                            "send_message",
                            {"bubbles": [{"text": "First bubble"}, {"text": "Second bubble"}], "mark_read": False, "patience": 1.0},
                        )
                        assert not dlg_send.is_error
                        dlg_job_id = dlg_send.structured_content["job_id"]

                        # Wait until bubble 1 is sent, then emit a new incoming message from Alice.
                        await clock.advance_until(lambda: len(fake_client.send_message_calls) == 2)
                        assert fake_client.send_message_calls[1]["text"] == "First bubble"

                        await fake_client.emit_update(
                            types.UpdateNewMessage(
                                message=_make_msg(
                                    101,
                                    9,
                                    out=False,
                                    text="Wait, hold on!",
                                    ts=int(clock.wall_time()),
                                ),
                                pts=1,
                                pts_count=1,
                            )
                        )
                        await clock.advance(0.1)

                        dlg_aborted_job = await sess_dlg.call_tool(
                            "get_job_status", {"job_id": dlg_job_id}
                        )
                        assert dlg_aborted_job.structured_content["status"] == "aborted_new_message"

                        dlg_read_aborted = await sess_dlg.call_tool("read_chat", {})
                        draft = dlg_read_aborted.structured_content["last_aborted_draft"]
                        assert draft is not None
                        assert draft["job_id"] == dlg_job_id
                        assert draft["status"] == "aborted_new_message"
                        assert draft["sent_bubbles"] == ["First bubble"]
                        assert draft["unsent_bubbles"] == ["Second bubble"]

                        # Enqueue another job, then cancel_outbound_jobs on /mcp/dialog -> cancels active job without blocking future writes
                        queued_before_cancel = await sess_dlg.call_tool(
                            "send_message", {"bubbles": [{"text": "Should be cancelled"}], "mark_read": False}
                        )
                        assert not queued_before_cancel.is_error
                        cancel_job_id = queued_before_cancel.structured_content["job_id"]
                        await clock.flush()

                        cancelled_dlg = await sess_dlg.call_tool(
                            "cancel_outbound_jobs",
                            {"reason": "  Manual review requested  "},
                        )
                        assert not cancelled_dlg.is_error
                        assert cancelled_dlg.structured_content == {
                            "status": "cancelled",
                            "chat_id": 101,
                            "cancelled_jobs": 1,
                            "closed_viewport": True,
                        }

                        cancelled_job = await sess_dlg.call_tool(
                            "get_job_status", {"job_id": cancel_job_id}
                        )
                        assert cancelled_job.structured_content["status"] == "cancelled"

                    # 3. cancel_outbound_jobs on /mcp (with control token) also cancels queued jobs on 202.
                    async with _open_mcp_session(app, "/mcp", wild_control) as sess:
                        q202 = await sess.call_tool(
                            "send_message", {"chat_id": 202, "bubbles": [{"text": "Cancel me on 202"}]}
                        )
                        assert not q202.is_error
                        job_202_id = q202.structured_content["job_id"]
                        await clock.flush()

                        cancelled_202 = await sess.call_tool(
                            "cancel_outbound_jobs",
                            {"chat_id": 202, "reason": "Handoff to owner"},
                        )
                        assert not cancelled_202.is_error
                        assert cancelled_202.structured_content == {
                            "status": "cancelled",
                            "chat_id": 202,
                            "cancelled_jobs": 1,
                            "closed_viewport": True,
                        }
                        j202_status = await sess.call_tool("get_job_status", {"job_id": job_202_id})
                        assert j202_status.structured_content["status"] == "cancelled"

                        # Subsequent writes remain unblocked (no persistent pause state in tg-cadence).
                        after_202_send = await sess.call_tool(
                            "send_message", {"chat_id": 202, "bubbles": [{"text": "Follow-up works"}]}
                        )
                        assert not after_202_send.is_error


async def test_mcp_write_tools_dual_layer_enforcement_and_validation(tmp_path: Path) -> None:
    clock = VirtualClock(start_mono=5000.0, start_wall=1_700_020_000.0)
    settings = _make_settings(tmp_path, human_takeover_cooldown_sec=300)
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={
            101: _make_user(101, first_name="Allowed"),
            105: _make_user(105, first_name="TakeoverDbContact"),
            106: _make_user(106, first_name="TakeoverAdapterContact"),
            202: _make_user(202, first_name="OutOfScope"),
        },
    )

    async with SqliteStore.from_settings(settings) as store:
        now = int(clock.wall_time())
        await store.upsert_contact(101, display_name="Allowed", now=now)
        await store.upsert_contact(105, display_name="TakeoverDB", now=now)
        await store.record_human_activity(105, now - 30, now=now)
        await store.upsert_contact(106, display_name="TakeoverAdapter", now=now)
        await store.upsert_contact(202, display_name="OutOfScope", now=now)

        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            adapter.ephemeral.record_human_activity(106, wall_ts=now - 10)
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)

                wild_ro = mint_token(MCP_SECRET, "*", "ro")
                wild_control = mint_token(MCP_SECRET, "*", "control")
                scoped_101_rw = mint_token(MCP_SECRET, [101], "rw")
                dlg_101_ro = mint_dialog_token(MCP_SECRET, 101, mode="ro")
                dlg_999_rw = mint_dialog_token(MCP_SECRET, 999_888, mode="rw")
                dlg_101_control = mint_token(MCP_SECRET, [101], "control")

                async with app.router.lifespan_context(app):
                    # 1. ro token rejected on all write tools on both /mcp and /mcp/dialog
                    async with _open_mcp_session(app, "/mcp", wild_ro) as sess_ro:
                        assert (
                            await sess_ro.call_tool(
                                "send_message", {"chat_id": 101, "bubbles": [{"text": "hi"}]}
                            )
                        ).is_error
                        assert (
                            await sess_ro.call_tool(
                                "mark_as_read", {"chat_id": 101, "up_to_msg_id": 1}
                            )
                        ).is_error
                        assert (
                            await sess_ro.call_tool(
                                "cancel_outbound_jobs", {"chat_id": 101, "reason": "stop"}
                            )
                        ).is_error

                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_ro) as sess_dlg_ro:
                        assert (await sess_dlg_ro.call_tool("send_message", {"bubbles": [{"text": "hi"}]})).is_error
                        assert (
                            await sess_dlg_ro.call_tool("mark_as_read", {"up_to_msg_id": 1})
                        ).is_error
                        assert (
                            await sess_dlg_ro.call_tool("cancel_outbound_jobs", {"reason": "stop"})
                        ).is_error

                    # 2. rw token rejected by token scope and /mcp control-only tools
                    async with _open_mcp_session(app, "/mcp", scoped_101_rw) as sess_scoped_rw:
                        assert (
                            await sess_scoped_rw.call_tool(
                                "send_message", {"chat_id": 202, "bubbles": [{"text": "unauth"}]}
                            )
                        ).is_error
                        assert (
                            await sess_scoped_rw.call_tool(
                                "mark_as_read", {"chat_id": 202, "up_to_msg_id": 1}
                            )
                        ).is_error
                        assert (
                            await sess_scoped_rw.call_tool(
                                "cancel_outbound_jobs", {"chat_id": 101, "reason": "needs control"}
                            )
                        ).is_error

                    # 3. control token still rejected by DB/humanizer firewall & denylist & validation
                    async with _open_mcp_session(app, "/mcp", wild_control) as sess_control:
                        blocked_reasons = [
                            (105, "human_takeover_active"),
                            (106, "human_takeover_active"),
                            (999_888, "contact_not_found"),
                            (0, "denylisted_chat"),
                            (-100, "denylisted_chat"),
                        ]
                        for blocked_cid, expected_reason in blocked_reasons:
                            err_send = await sess_control.call_tool(
                                "send_message", {"chat_id": blocked_cid, "bubbles": [{"text": "blocked"}]}
                            )
                            assert err_send.is_error, f"send_message unexpectedly succeeded for {blocked_cid}"
                            assert err_send.content[0].text.startswith(
                                f"Error executing tool send_message: [{expected_reason}] "
                            )
                            err_read = await sess_control.call_tool(
                                "mark_as_read", {"chat_id": blocked_cid, "up_to_msg_id": 5}
                            )
                            assert err_read.is_error, f"mark_as_read unexpectedly succeeded for {blocked_cid}"
                            assert err_read.content[0].text.startswith(
                                f"Error executing tool mark_as_read: [{expected_reason}] "
                            )

                        for deny_cid in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID):
                            err_send_deny = await sess_control.call_tool(
                                "send_message", {"chat_id": deny_cid, "bubbles": [{"text": "blocked"}]}
                            )
                            assert err_send_deny.is_error
                            assert (
                                err_send_deny.content[0].text
                                == f"Error executing tool send_message: Token is not authorized for chat_id={deny_cid}"
                            )
                            err_read_deny = await sess_control.call_tool(
                                "mark_as_read", {"chat_id": deny_cid, "up_to_msg_id": 5}
                            )
                            assert err_read_deny.is_error
                            assert (
                                err_read_deny.content[0].text
                                == f"Error executing tool mark_as_read: Token is not authorized for chat_id={deny_cid}"
                            )
                            err_cancel_auth = await sess_control.call_tool(
                                "cancel_outbound_jobs", {"chat_id": deny_cid, "reason": "test"}
                            )
                            assert err_cancel_auth.is_error
                            assert (
                                err_cancel_auth.content[0].text
                                == f"Error executing tool cancel_outbound_jobs: Token is not authorized for chat_id={deny_cid}"
                            )

                        for non_positive_cid in (0, -100):
                            err_cancel_policy = await sess_control.call_tool(
                                "cancel_outbound_jobs", {"chat_id": non_positive_cid, "reason": "test"}
                            )
                            assert err_cancel_policy.is_error
                            assert err_cancel_policy.content[0].text.startswith(
                                "Error executing tool cancel_outbound_jobs: [denylisted_chat] "
                            )

                        # Input validation errors
                        for bad_send in (
                            {"chat_id": 101, "text": ""},
                            {"chat_id": 101, "text": "   "},
                            {"chat_id": 101, "text": []},
                            {"chat_id": 101, "text": ["ok", "  "]},
                            {"chat_id": 101, "text": "hi", "patience": 1.5},
                            {"chat_id": 101, "text": "hi", "patience": True},
                            {"chat_id": 101, "text": "hi", "reply_to_msg_id": 0},
                        ):
                            assert (await sess_control.call_tool("send_message", bad_send)).is_error

                        assert (
                            await sess_control.call_tool(
                                "mark_as_read", {"chat_id": 101, "up_to_msg_id": 0}
                            )
                        ).is_error

                    # 4. /mcp/dialog with rw token fails closed when contact row is absent
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_999_rw) as sess_dlg_rw:
                        err_dlg_send = await sess_dlg_rw.call_tool(
                            "send_message", {"bubbles": [{"text": "blocked by DB"}]}
                        )
                        assert err_dlg_send.is_error
                        assert err_dlg_send.content[0].text.startswith(
                            "Error executing tool send_message: [contact_not_found] "
                        )
                        err_dlg_mar = await sess_dlg_rw.call_tool(
                            "mark_as_read", {"up_to_msg_id": 5}
                        )
                        assert err_dlg_mar.is_error
                        assert err_dlg_mar.content[0].text.startswith(
                            "Error executing tool mark_as_read: [contact_not_found] "
                        )

                    # 5. /mcp/dialog accepts control-mode single-chat token for cancel_outbound_jobs
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_control) as sess_dlg_control:
                        res_c = await sess_dlg_control.call_tool(
                            "cancel_outbound_jobs", {"reason": "control cancel on dialog"}
                        )
                        assert not res_c.is_error
                        assert res_c.structured_content["status"] == "cancelled"


async def test_mcp_write_tools_fail_closed_without_humanizer_or_when_unstarted(
    tmp_path: Path,
) -> None:
    settings = _make_settings(tmp_path)
    fake_client = FakeTelethonClient(me=_make_user(OWNER_ID, first_name="Owner", is_self=True))

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice")
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="pending-101",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="Pending")],
                status="queued",
                created_at=1_700_000_000,
                updated_at=1_700_000_000,
            )
        )

        # Case A: humanizer=None
        app_no_hum = create_asgi_app(settings, store, adapter=None, humanizer=None)
        wild_control = mint_token(MCP_SECRET, "*", "control")
        wild_rw = mint_token(MCP_SECRET, "*", "rw")
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")

        async with app_no_hum.router.lifespan_context(app_no_hum):
            async with _open_mcp_session(app_no_hum, "/mcp", wild_rw) as sess_rw:
                err_send = await sess_rw.call_tool(
                    "send_message", {"chat_id": 101, "bubbles": [{"text": "hello"}]}
                )
                assert err_send.is_error
                assert "Humanizer is not configured for outbound writes" in err_send.content[0].text

                err_mar = await sess_rw.call_tool(
                    "mark_as_read", {"chat_id": 101, "up_to_msg_id": 10}
                )
                assert err_mar.is_error
                assert "Humanizer is not configured for outbound writes" in err_mar.content[0].text

                assert (
                    await sess_rw.call_tool("cancel_outbound_jobs", {"chat_id": 101, "reason": "nope"})
                ).is_error

            async with _open_mcp_session(app_no_hum, "/mcp", wild_control) as sess_control:
                # Denylist still fails on cancel_outbound_jobs even when humanizer is None.
                assert (
                    await sess_control.call_tool("cancel_outbound_jobs", {"chat_id": -1, "reason": "bad"})
                ).is_error

                # cancel_outbound_jobs succeeds when humanizer=None, cancelling DB jobs.
                cancelled_res = await sess_control.call_tool(
                    "cancel_outbound_jobs", {"chat_id": 101, "reason": "  Emergency stop  "}
                )
                assert not cancelled_res.is_error
                assert cancelled_res.structured_content == {
                    "status": "cancelled",
                    "chat_id": 101,
                    "cancelled_jobs": 1,
                    "closed_viewport": False,
                }
                cancelled_job = await store.get_outbound_job("pending-101")
                assert cancelled_job is not None
                assert cancelled_job.status == "cancelled"
                assert cancelled_job.error == "Cancelled outbound jobs: Emergency stop"

            async with _open_mcp_session(app_no_hum, "/mcp", wild_ro) as sess_ro:
                assert (
                    await sess_ro.call_tool("cancel_outbound_jobs", {"chat_id": 101, "reason": "nope"})
                ).is_error

            async with _open_mcp_session(app_no_hum, "/mcp/dialog", dlg_101_rw) as sess_dlg:
                err_dlg_send = await sess_dlg.call_tool("send_message", {"bubbles": [{"text": "hello"}]})
                assert err_dlg_send.is_error
                assert (
                    "Humanizer is not configured for outbound writes"
                    in err_dlg_send.content[0].text
                )
                err_dlg_mar = await sess_dlg.call_tool("mark_as_read", {"up_to_msg_id": 10})
                assert err_dlg_mar.is_error
                assert (
                    "Humanizer is not configured for outbound writes"
                    in err_dlg_mar.content[0].text
                )

        # Case B: unstarted Humanizer (HumanizerLifecycleError -> ToolError)
        async with TelegramAdapter(settings, store, client=fake_client) as adapter:
            unstarted_humanizer = Humanizer(settings, store, adapter)
            app_unstarted = create_asgi_app(
                settings, store, adapter=adapter, humanizer=unstarted_humanizer
            )
            async with app_unstarted.router.lifespan_context(app_unstarted):
                async with _open_mcp_session(app_unstarted, "/mcp", wild_rw) as sess_unstarted:
                    err_unstarted = await sess_unstarted.call_tool(
                        "send_message", {"chat_id": 101, "bubbles": [{"text": "hello"}]}
                    )
                    assert err_unstarted.is_error
                    assert "not running" in err_unstarted.content[0].text


async def test_mcp_send_reaction_multi_dialog_ro_and_enforcement(tmp_path: Path) -> None:
    clock = VirtualClock(start_mono=6000.0, start_wall=1_700_030_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_react")
    bob = _make_user(202, first_name="Bob", username="bob_react")

    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice, 202: bob},
    )

    async with SqliteStore.from_settings(settings) as store:
        now = int(clock.wall_time())
        await store.upsert_contact(101, display_name="Alice", username="alice_react", now=now)
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=15,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="Check this out",
                timestamp=now - 10,
                ingested_at=now - 10,
            )
        )

        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=rng,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_rw = mint_token(MCP_SECRET, "*", "rw")
                wild_ro = mint_token(MCP_SECRET, "*", "ro")
                scoped_101_rw = mint_token(MCP_SECRET, [101], "rw")
                dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")
                dlg_101_ro = mint_dialog_token(MCP_SECRET, 101, mode="ro")

                async with app.router.lifespan_context(app):
                    # 1. /mcp set reaction -> completes, zero typing RPCs, surfaced in read_chat.
                    async with _open_mcp_session(app, "/mcp", wild_rw) as sess:
                        res = await sess.call_tool(
                            "send_reaction",
                            {"chat_id": 101, "msg_id": 15, "emoji": "🔥", "mark_read": True},
                        )
                        assert not res.is_error
                        job_id = res.structured_content["job_id"]
                        await clock.advance_until(
                            lambda: (
                                len(fake_client.reaction_calls) == 1
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        await clock.flush()
                        assert fake_client.reaction_calls[0] == {
                            "chat_id": 101,
                            "msg_id": 15,
                            "reaction": [types.ReactionEmoji(emoticon="🔥")],
                        }
                        assert fake_client.typing_calls == []

                        job_res = await sess.call_tool("get_job_status", {"job_id": job_id})
                        assert job_res.structured_content["status"] == "completed"

                        rc = await sess.call_tool("read_chat", {"chat_id": 101})
                        assert rc.structured_content["messages"][0]["reactions"] == [
                            {"emoji": "🔥", "count": 1, "chosen": True}
                        ]

                        # Validation & DB firewall errors on /mcp
                        assert (
                            await sess.call_tool("send_reaction", {"chat_id": 202, "msg_id": 1, "emoji": "👍"})
                        ).is_error
                        assert (
                            await sess.call_tool("send_reaction", {"chat_id": 101, "msg_id": 0, "emoji": "👍"})
                        ).is_error
                        assert (
                            await sess.call_tool("send_reaction", {"chat_id": 777000, "msg_id": 1, "emoji": "👍"})
                        ).is_error

                    # 2. /mcp/dialog clear reaction with emoji=None (no chat_id parameter).
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg:
                        res_clear = await sess_dlg.call_tool(
                            "send_reaction",
                            {"msg_id": 15, "emoji": None, "mark_read": False},
                        )
                        assert not res_clear.is_error
                        clear_job_id = res_clear.structured_content["job_id"]
                        await clock.advance_until(
                            lambda: (
                                len(fake_client.reaction_calls) == 2
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        await clock.flush()
                        assert fake_client.reaction_calls[1] == {
                            "chat_id": 101,
                            "msg_id": 15,
                            "reaction": [],
                        }
                        assert fake_client.typing_calls == []

                        j_clear = await sess_dlg.call_tool("get_job_status", {"job_id": clear_job_id})
                        assert j_clear.structured_content["status"] == "completed"

                        rc_dlg = await sess_dlg.call_tool("read_chat", {})
                        assert rc_dlg.structured_content["messages"][0]["reactions"] == []

                    # 3. Authorization & surface isolation checks:
                    # - ro tokens rejected on /mcp and /mcp/dialog
                    # - scoped rw token rejected for out-of-scope chat_id=202
                    # - /mcp/ro does not expose send_reaction
                    async with _open_mcp_session(app, "/mcp", wild_ro) as sess_ro:
                        assert (
                            await sess_ro.call_tool(
                                "send_reaction", {"chat_id": 101, "msg_id": 15, "emoji": "👍"}
                            )
                        ).is_error
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_ro) as sess_dlg_ro:
                        assert (
                            await sess_dlg_ro.call_tool("send_reaction", {"msg_id": 15, "emoji": "👍"})
                        ).is_error
                    async with _open_mcp_session(app, "/mcp", scoped_101_rw) as sess_scoped:
                        assert (
                            await sess_scoped.call_tool(
                                "send_reaction", {"chat_id": 202, "msg_id": 1, "emoji": "👍"}
                            )
                        ).is_error
                    async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro_surface:
                        ro_tools = {t.name for t in (await sess_ro_surface.list_tools()).tools}
                        assert "send_reaction" not in ro_tools


async def test_mcp_write_policy_error_reason_tags_across_surfaces(tmp_path: Path) -> None:
    clock = VirtualClock(start_mono=7000.0, start_wall=1_700_040_000.0)
    settings = _make_settings(
        tmp_path,
        human_takeover_cooldown_sec=300,
        daemon_mutation_window_sec=300,
    )
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={
            101: _make_user(101, first_name="Writable"),
            102: _make_user(102, first_name="ReadOnly"),
            103: _make_user(103, first_name="Ignored"),
            104: _make_user(104, first_name="Paused"),
            105: _make_user(105, first_name="Takeover"),
        },
    )

    async with SqliteStore.from_settings(settings) as store:
        now = int(clock.wall_time())
        await store.upsert_contact(101, display_name="Writable", now=now)
        await store.upsert_contact(105, display_name="Takeover", now=now)
        await store.record_human_activity(105, now - 15, now=now)

        # Seed messages for mutation firewall checks on writable chat 101
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="human",
                text="human message",
                timestamp=now - 5,
                ingested_at=now - 5,
            )
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=11,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="daemon",
                text="expired daemon message",
                timestamp=now - 400,
                ingested_at=now - 400,
            )
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=12,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="daemon",
                text="deleted daemon message",
                timestamp=now - 5,
                ingested_at=now - 5,
                deleted_at=now - 2,
            )
        )

        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_rw = mint_token(MCP_SECRET, "*", "rw")
                wild_ro = mint_token(MCP_SECRET, "*", "ro")

                async with app.router.lifespan_context(app):
                    # 1. /mcp write tools preserve exact [<reason>] prefix for WritePolicyError
                    async with _open_mcp_session(app, "/mcp", wild_rw) as sess_mcp:
                        for cid, expected_reason in (
                            (999_888, "contact_not_found"),
                            (105, "human_takeover_active"),
                        ):
                            for tool_name, args in (
                                ("send_message", {"chat_id": cid, "bubbles": [{"text": "hi"}]}),
                                ("mark_as_read", {"chat_id": cid, "up_to_msg_id": 1}),
                                ("send_reaction", {"chat_id": cid, "msg_id": 1, "emoji": "👍"}),
                                ("edit_message", {"chat_id": cid, "msg_id": 1, "text": "edit"}),
                                ("delete_message", {"chat_id": cid, "msg_id": 1}),
                            ):
                                res = await sess_mcp.call_tool(tool_name, args)
                                assert res.is_error
                                assert res.content[0].text.startswith(
                                    f"Error executing tool {tool_name}: [{expected_reason}] "
                                ), f"{tool_name} on /mcp returned {res.content[0].text!r}"

                        # Mutation firewall reasons on /mcp
                        for msg_id, expected_reason in (
                            (10, "message_not_daemon_origin"),
                            (11, "mutation_window_expired"),
                            (12, "message_already_deleted"),
                            (999, "message_not_found"),
                        ):
                            res_edit = await sess_mcp.call_tool(
                                "edit_message", {"chat_id": 101, "msg_id": msg_id, "text": "new"}
                            )
                            assert res_edit.is_error
                            assert res_edit.content[0].text.startswith(
                                f"Error executing tool edit_message: [{expected_reason}] "
                            )

                            res_del = await sess_mcp.call_tool(
                                "delete_message", {"chat_id": 101, "msg_id": msg_id}
                            )
                            assert res_del.is_error
                            assert res_del.content[0].text.startswith(
                                f"Error executing tool delete_message: [{expected_reason}] "
                            )

                        # Non-WritePolicyError exceptions keep plain ToolError(str(exc)) & uniform job error
                        res_val = await sess_mcp.call_tool(
                            "mark_as_read", {"chat_id": 101, "up_to_msg_id": 0}
                        )
                        assert res_val.is_error
                        assert not (
                            res_val.content[0].text.removeprefix("Error executing tool mark_as_read: ")
                        ).startswith("[")

                        res_job = await sess_mcp.call_tool(
                            "get_job_status", {"job_id": "nonexistent-job"}
                        )
                        assert res_job.is_error
                        assert (
                            res_job.content[0].text
                            == "Error executing tool get_job_status: Outbound job not found or not authorized"
                        )

                    async with _open_mcp_session(app, "/mcp", wild_ro) as sess_ro:
                        res_auth = await sess_ro.call_tool(
                            "send_message", {"chat_id": 101, "bubbles": [{"text": "hi"}]}
                        )
                        assert res_auth.is_error
                        assert res_auth.content[0].text.startswith("Error executing tool send_message: ")
                        assert not (
                            res_auth.content[0].text.removeprefix("Error executing tool send_message: ")
                        ).startswith("[")

                    # 2. /mcp/dialog write tools preserve exact [<reason>] prefix
                    for cid, expected_reason in (
                        (999_888, "contact_not_found"),
                        (105, "human_takeover_active"),
                    ):
                        dlg_tok = mint_dialog_token(MCP_SECRET, cid, mode="rw")
                        async with _open_mcp_session(app, "/mcp/dialog", dlg_tok) as sess_dlg:
                            for tool_name, args in (
                                ("send_message", {"bubbles": [{"text": "hi"}]}),
                                ("mark_as_read", {"up_to_msg_id": 1}),
                                ("send_reaction", {"msg_id": 1, "emoji": "👍"}),
                                ("edit_message", {"msg_id": 1, "text": "edit"}),
                                ("delete_message", {"msg_id": 1}),
                            ):
                                res = await sess_dlg.call_tool(tool_name, args)
                                assert res.is_error
                                assert res.content[0].text.startswith(
                                    f"Error executing tool {tool_name}: [{expected_reason}] "
                                ), f"{tool_name} on /mcp/dialog returned {res.content[0].text!r}"

                    dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg_101:
                        for msg_id, expected_reason in (
                            (10, "message_not_daemon_origin"),
                            (11, "mutation_window_expired"),
                        ):
                            res_edit = await sess_dlg_101.call_tool(
                                "edit_message", {"msg_id": msg_id, "text": "new"}
                            )
                            assert res_edit.is_error
                            assert res_edit.content[0].text.startswith(
                                f"Error executing tool edit_message: [{expected_reason}] "
                            )

                            res_del = await sess_dlg_101.call_tool(
                                "delete_message", {"msg_id": msg_id}
                            )
                            assert res_del.is_error
                            assert res_del.content[0].text.startswith(
                                f"Error executing tool delete_message: [{expected_reason}] "
                            )


async def test_control_mint_dialog_token_e2e_auth_contacts_ttl_and_url(
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import io
    import logging
    import time as time_mod

    settings = _make_settings(tmp_path)
    clock = VirtualClock()

    alice = _make_user(101, first_name="Alice", username="alice")
    bob = _make_user(202, first_name="Bob", username="bob")
    carol = _make_user(303, first_name="Carol", username="carol")
    dave = _make_user(404, first_name="Dave", username="dave")
    eve = _make_user(505, first_name="Eve", username="eve")

    photo_msg_101 = types.Message(
        id=1,
        peer_id=types.PeerUser(101),
        date=datetime.fromtimestamp(1_700_000_010, tz=timezone.utc),
        message="alice photo",
        out=False,
        media=types.MessageMediaPhoto(
            photo=types.Photo(
                id=9001,
                access_hash=1,
                file_reference=b"ref",
                date=datetime.fromtimestamp(1_700_000_010, tz=timezone.utc),
                sizes=[types.PhotoSize(type="x", w=100, h=100, size=10)],
                dc_id=1,
            )
        ),
    )
    photo_msg_202 = types.Message(
        id=2,
        peer_id=types.PeerUser(202),
        date=datetime.fromtimestamp(1_700_000_020, tz=timezone.utc),
        message="bob photo",
        out=False,
        media=types.MessageMediaPhoto(
            photo=types.Photo(
                id=9002,
                access_hash=2,
                file_reference=b"ref2",
                date=datetime.fromtimestamp(1_700_000_020, tz=timezone.utc),
                sizes=[types.PhotoSize(type="x", w=100, h=100, size=10)],
                dc_id=1,
            )
        ),
    )

    class MediaFakeClient(FakeTelethonClient):
        async def get_messages(
            self,
            entity: Any,
            limit: int = 30,
            *,
            offset_id: int = 0,
            add_offset: int = 0,
            ids: int | None = None,
        ) -> Any:
            if ids is not None:
                chat_id = entity if isinstance(entity, int) else entity.id
                for msg in self.messages_by_chat.get(chat_id, []):
                    if msg.id == ids:
                        return msg
                return None
            return await super().get_messages(
                entity, limit=limit, offset_id=offset_id, add_offset=add_offset
            )

        async def download_media(
            self,
            message: Any,
            file: Any = None,
            *,
            thumb: Any = None,
            progress_callback: Any = None,
        ) -> Any:
            del thumb, progress_callback
            payload = b"jpeg-alice-101" if message.id == 1 else b"jpeg-bob-202"
            if isinstance(file, io.BytesIO):
                file.write(payload)
                return file
            return payload

    fake_client = MediaFakeClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        dialogs=[
            _make_dialog(alice),
            _make_dialog(bob),
            _make_dialog(carol),
            _make_dialog(dave),
            _make_dialog(eve),
        ],
        entities={101: alice, 202: bob, 303: carol, 404: dave, 505: eve},
        messages_by_chat={101: [photo_msg_101], 202: [photo_msg_202]},
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice")
        await store.upsert_contact(202, display_name="Bob")
        await store.upsert_contact(303, display_name="Carol")
        await store.upsert_contact(404, display_name="Dave")
        await store.upsert_contact(505, display_name="Eve")
        await store.record_human_activity(
            505, int(clock.wall_time()) - 2, now=int(clock.wall_time())
        )
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="alice photo",
                    media_type="photo",
                    timestamp=1_700_000_010,
                    ingested_at=1_700_000_010,
                ),
                MessageRecord(
                    chat_id=202,
                    msg_id=2,
                    sender_id=202,
                    is_outgoing=False,
                    origin="peer",
                    text="bob photo",
                    media_type="photo",
                    timestamp=1_700_000_020,
                    ingested_at=1_700_000_020,
                ),
                MessageRecord(
                    chat_id=404,
                    msg_id=3,
                    sender_id=404,
                    is_outgoing=False,
                    origin="peer",
                    text="dave msg",
                    timestamp=1_700_000_030,
                    ingested_at=1_700_000_030,
                ),
                MessageRecord(
                    chat_id=505,
                    msg_id=4,
                    sender_id=505,
                    is_outgoing=False,
                    origin="peer",
                    text="eve msg",
                    timestamp=1_700_000_040,
                    ingested_at=1_700_000_040,
                ),
            ]
        )

        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=DeterministicRandom(),
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_control = mint_token(MCP_SECRET, "*", "control")
                wild_rw = mint_token(MCP_SECRET, "*", "rw")
                wild_ro = mint_token(MCP_SECRET, "*", "ro")
                scoped_control_101 = mint_token(MCP_SECRET, [101], "control")

                caplog.set_level(logging.DEBUG)
                async with app.router.lifespan_context(app):
                    # 1. Mode rejections: ro and rw tokens rejected
                    for low_tok in (wild_ro, wild_rw):
                        async with _open_mcp_session(app, "/mcp", low_tok) as sess_low:
                            err_low = await sess_low.call_tool(
                                "mint_dialog_token", {"chat_id": 101}
                            )
                            assert err_low.is_error
                            assert "requires 'control'" in err_low.content[0].text

                    # 2. Scoped control token works for authorized chat 101, rejects 202
                    async with _open_mcp_session(app, "/mcp", scoped_control_101) as sess_scontrol:
                        ok_scoped = await sess_scontrol.call_tool(
                            "mint_dialog_token", {"chat_id": 101}
                        )
                        assert not ok_scoped.is_error
                        err_oob = await sess_scontrol.call_tool(
                            "mint_dialog_token", {"chat_id": 202}
                        )
                        assert err_oob.is_error

                    # 3. Wildcard control defaults fail-closed to 'ro' and honors explicit mode='rw'|'ro'
                    async with _open_mcp_session(app, "/mcp", wild_control) as sess_control:
                        now_before = int(time_mod.time())
                        res_101 = await sess_control.call_tool(
                            "mint_dialog_token", {"chat_id": 101, "mode": "rw"}
                        )
                        now_after = int(time_mod.time())
                        assert not res_101.is_error
                        d101 = res_101.structured_content
                        assert d101["chat_id"] == 101
                        assert d101["mode"] == "rw"
                        assert d101["dialog_mcp_url"] == "http://127.0.0.1:8765/mcp/dialog"
                        assert now_before + 900 <= d101["exp"] <= now_after + 900
                        claims_101 = verify_token(
                            d101["dialog_mcp_token"], MCP_SECRET, owner_user_id=OWNER_ID
                        )
                        assert claims_101.chats == [101]
                        assert claims_101.mode == "rw"
                        assert claims_101.exp == d101["exp"]

                        # Default mode when omitted is fail-closed 'ro'.
                        res_202 = await sess_control.call_tool(
                            "mint_dialog_token", {"chat_id": 202, "ttl_sec": 3600}
                        )
                        assert not res_202.is_error
                        d202 = res_202.structured_content
                        assert d202["chat_id"] == 202
                        assert d202["mode"] == "ro"
                        claims_202 = verify_token(
                            d202["dialog_mcp_token"], MCP_SECRET, owner_user_id=OWNER_ID
                        )
                        assert claims_202.chats == [202]
                        assert claims_202.mode == "ro"
                        assert claims_202.exp == d202["exp"]

                        # Rejects 'control' or 'admin' mode on mint_dialog_token.
                        for bad_mode in ("control", "admin"):
                            err_mode = await sess_control.call_tool(
                                "mint_dialog_token", {"chat_id": 101, "mode": bad_mode}
                            )
                            assert err_mode.is_error

                        # Boundary TTLs: 1 and 86400 succeed
                        for boundary_ttl in (1, 86400):
                            res_b = await sess_control.call_tool(
                                "mint_dialog_token", {"chat_id": 101, "ttl_sec": boundary_ttl}
                            )
                            assert not res_b.is_error
                            cb = verify_token(
                                res_b.structured_content["dialog_mcp_token"],
                                MCP_SECRET,
                                owner_user_id=OWNER_ID,
                            )
                            assert cb.exp == res_b.structured_content["exp"]

                        # Invalid TTLs rejected
                        for bad_ttl in (0, -1, 86401, True):
                            err_ttl = await sess_control.call_tool(
                                "mint_dialog_token", {"chat_id": 101, "ttl_sec": bad_ttl}
                            )
                            assert err_ttl.is_error

                        # Denylisted & invalid chat_ids rejected
                        for bad_cid in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID, 0, -5, True):
                            err_cid = await sess_control.call_tool(
                                "mint_dialog_token", {"chat_id": bad_cid}
                            )
                            assert err_cid.is_error

                        # Fail-closed unknown contact with [contact_not_found] prefix
                        err_missing = await sess_control.call_tool(
                            "mint_dialog_token", {"chat_id": 999888}
                        )
                        assert err_missing.is_error
                        assert "[contact_not_found]" in err_missing.content[0].text

                        # Allowed for existing mirror contacts including human_active_in_chat_recently=True (505)
                        res_human = await sess_control.call_tool(
                            "mint_dialog_token", {"chat_id": 505, "mode": "rw"}
                        )
                        assert not res_human.is_error
                        assert res_human.structured_content["mode"] == "rw"

                    # 4. Minted tokens work end-to-end on /mcp/dialog and GET /media/dialog/{msg_id}
                    async with _open_mcp_session(
                        app, "/mcp/dialog", d101["dialog_mcp_token"]
                    ) as sess_dlg_101:
                        read_101 = await sess_dlg_101.call_tool("read_chat", {})
                        assert not read_101.is_error
                        assert read_101.structured_content["chat_id"] == 101
                        send_101 = await sess_dlg_101.call_tool(
                            "send_message", {"bubbles": [{"text": "minted rw works"}]}
                        )
                        assert not send_101.is_error
                        assert send_101.structured_content["status"] == "queued"

                    async with _open_mcp_session(
                        app, "/mcp/dialog", d202["dialog_mcp_token"]
                    ) as sess_dlg_202:
                        read_202 = await sess_dlg_202.call_tool("read_chat", {})
                        assert not read_202.is_error
                        assert read_202.structured_content["chat_id"] == 202
                        send_202 = await sess_dlg_202.call_tool(
                            "send_message", {"bubbles": [{"text": "should fail"}]}
                        )
                        assert send_202.is_error

                    # Human-takeover token can read on /mcp/dialog, writes still fail closed
                    async with _open_mcp_session(
                        app, "/mcp/dialog", res_human.structured_content["dialog_mcp_token"]
                    ) as sess_dlg_505:
                        assert not (await sess_dlg_505.call_tool("read_chat", {})).is_error
                        w_505 = await sess_dlg_505.call_tool("send_message", {"bubbles": [{"text": "blocked"}]})
                        assert w_505.is_error
                        assert "[human_takeover_active]" in w_505.content[0].text

                    # Media HTTP route accepts minted dialog token
                    async with httpx.AsyncClient(
                        transport=httpx.ASGITransport(app=app),
                        base_url="http://testserver",
                    ) as http:
                        r_media_101 = await http.get(
                            "/media/dialog/1",
                            headers={"Authorization": f"Bearer {d101['dialog_mcp_token']}"},
                        )
                        assert r_media_101.status_code == 200
                        assert r_media_101.content == b"jpeg-alice-101"

                        r_media_202 = await http.get(
                            "/media/dialog/2",
                            headers={"Authorization": f"Bearer {d202['dialog_mcp_token']}"},
                        )
                        assert r_media_202.status_code == 200
                        assert r_media_202.content == b"jpeg-bob-202"

                    # 5. Secret hygiene: tg_cadence never logs minted tokens or MCP_SECRET at any level
                    tg_log_text = "\n".join(
                        rec.getMessage()
                        for rec in caplog.records
                        if rec.name.startswith("tg_cadence")
                    )
                    assert MCP_SECRET not in caplog.text
                    assert MCP_SECRET not in tg_log_text
                    assert d101["dialog_mcp_token"] not in tg_log_text
                    assert d202["dialog_mcp_token"] not in tg_log_text


async def test_mint_dialog_token_url_overrides_and_excessive_default_ttl(
    tmp_path: Path,
) -> None:
    wild_control = mint_token(MCP_SECRET, "*", "control")

    # 1. create_asgi_app host/port overrides (including 0.0.0.0 and :: normalization)
    settings_default = _make_settings(tmp_path / "s1")
    async with SqliteStore.from_settings(settings_default) as store:
        await store.upsert_contact(101, display_name="Alice")

        app_v4 = create_asgi_app(settings_default, store, host="0.0.0.0", port=9988)
        async with app_v4.router.lifespan_context(app_v4):
            async with _open_mcp_session(app_v4, "/mcp", wild_control) as sess:
                res = await sess.call_tool("mint_dialog_token", {"chat_id": 101})
                assert not res.is_error
                assert res.structured_content["dialog_mcp_url"] == "http://127.0.0.1:9988/mcp/dialog"

        app_v6 = create_asgi_app(settings_default, store, host="::", port=9989)
        async with app_v6.router.lifespan_context(app_v6):
            async with _open_mcp_session(app_v6, "/mcp", wild_control) as sess:
                res = await sess.call_tool("mint_dialog_token", {"chat_id": 101})
                assert not res.is_error
                assert res.structured_content["dialog_mcp_url"] == "http://[::1]:9989/mcp/dialog"

    # 2. DIALOG_MCP_URL override beats host/port overrides
    settings_url = _make_settings(
        tmp_path / "s2",
        dialog_mcp_url="https://tg.internal:8443/mcp/dialog",
    )
    async with SqliteStore.from_settings(settings_url) as store_url:
        await store_url.upsert_contact(101, display_name="Alice")
        app_url = create_asgi_app(settings_url, store_url, host="0.0.0.0", port=9988)
        async with app_url.router.lifespan_context(app_url):
            async with _open_mcp_session(app_url, "/mcp", wild_control) as sess:
                res = await sess.call_tool("mint_dialog_token", {"chat_id": 101})
                assert not res.is_error
                assert (
                    res.structured_content["dialog_mcp_url"]
                    == "https://tg.internal:8443/mcp/dialog"
                )

    # 3. Excessive configured dialog_token_ttl_sec (> 86400) fails cleanly when ttl_sec is None
    settings_bad_ttl = _make_settings(tmp_path / "s3", dialog_token_ttl_sec=90000)
    async with SqliteStore.from_settings(settings_bad_ttl) as store_bad:
        await store_bad.upsert_contact(101, display_name="Alice")
        app_bad = create_asgi_app(settings_bad_ttl, store_bad)
        async with app_bad.router.lifespan_context(app_bad):
            async with _open_mcp_session(app_bad, "/mcp", wild_control) as sess:
                err_default = await sess.call_tool("mint_dialog_token", {"chat_id": 101})
                assert err_default.is_error
                assert "86400" in err_default.content[0].text
                # Explicit valid ttl_sec still works
                ok_override = await sess.call_tool(
                    "mint_dialog_token", {"chat_id": 101, "ttl_sec": 600}
                )
                assert not ok_override.is_error


async def test_mcp_read_chat_exposes_daemon_chat_focus_on_multi_and_dialog(
    tmp_path: Path,
) -> None:
    clock = VirtualClock(start_mono=7000.0, start_wall=1_700_060_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_focus")
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice},
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(
            101,
            display_name="Alice",
            now=int(clock.wall_time()),
        )
        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=rng,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_rw = mint_token(MCP_SECRET, "*", "rw")
                dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")

                async with app.router.lifespan_context(app):
                    async with (
                        _open_mcp_session(app, "/mcp", wild_rw) as sess_multi,
                        _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg,
                    ):
                        # 1. Default (False, None) before any outbound job runs.
                        r0_multi = await sess_multi.call_tool("read_chat", {"chat_id": 101})
                        r0_dlg = await sess_dlg.call_tool("read_chat", {})
                        assert r0_multi.structured_content["daemon_in_chat"] is False
                        assert r0_multi.structured_content["last_daemon_in_chat_at"] is None
                        assert r0_dlg.structured_content["daemon_in_chat"] is False
                        assert r0_dlg.structured_content["last_daemon_in_chat_at"] is None

                        # 2. Enqueue send_message, advance past noticing_delay (2.75s midpoint) -> daemon_in_chat is True.
                        queued = await sess_multi.call_tool(
                            "send_message",
                            {"chat_id": 101, "bubbles": [{"text": "Checking viewport focus"}], "mark_read": False},
                        )
                        assert not queued.is_error
                        await clock.advance(3.0)

                        r1_multi = await sess_multi.call_tool("read_chat", {"chat_id": 101})
                        r1_dlg = await sess_dlg.call_tool("read_chat", {})
                        assert r1_multi.structured_content["daemon_in_chat"] is True
                        assert r1_multi.structured_content["last_daemon_in_chat_at"] is None
                        assert r1_dlg.structured_content["daemon_in_chat"] is True
                        assert r1_dlg.structured_content["last_daemon_in_chat_at"] is None

                        # 3. Complete send_message -> daemon_in_chat is False, last_daemon_in_chat_at stamped.
                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_message_calls) == 1
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        await clock.flush()
                        expected_exit_ts = int(clock.wall_time())

                        r2_multi = await sess_multi.call_tool("read_chat", {"chat_id": 101})
                        r2_dlg = await sess_dlg.call_tool("read_chat", {})
                        assert r2_multi.structured_content["daemon_in_chat"] is False
                        assert r2_multi.structured_content["last_daemon_in_chat_at"] == expected_exit_ts
                        assert r2_dlg.structured_content["daemon_in_chat"] is False
                        assert r2_dlg.structured_content["last_daemon_in_chat_at"] == expected_exit_ts

                # 4. Humanizer enrichment still works when adapter=None.
                app_no_adapter = create_asgi_app(settings, store, adapter=None, humanizer=humanizer)
                async with app_no_adapter.router.lifespan_context(app_no_adapter):
                    async with _open_mcp_session(app_no_adapter, "/mcp", wild_rw) as sess_na:
                        r3 = await sess_na.call_tool("read_chat", {"chat_id": 101})
                        assert r3.structured_content["daemon_in_chat"] is False
                        assert r3.structured_content["last_daemon_in_chat_at"] == expected_exit_ts


async def test_mcp_v15_read_chat_exposes_live_motor_telemetry_on_ro_and_dialog(
    tmp_path: Path,
) -> None:
    clock = VirtualClock(start_mono=8000.0, start_wall=1_700_070_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_telemetry")
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice},
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(
            101,
            display_name="Alice",
            read_inbox_max_id=0,
            now=int(clock.wall_time()),
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=1,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="x" * 120,
                timestamp=int(clock.wall_time()),
                ingested_at=int(clock.wall_time()),
            )
        )
        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=rng,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_ro = mint_token(MCP_SECRET, "*", "ro")
                dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")

                async with app.router.lifespan_context(app):
                    async with (
                        _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro,
                        _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg,
                    ):
                        # 1. Idle defaults on both /mcp/ro and /mcp/dialog
                        r_idle_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_idle_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_idle_ro, r_idle_dlg):
                            assert res.structured_content["daemon_typing"] is False
                            assert res.structured_content["motor_phase"] == "idle"
                            assert res.structured_content["viewport_hold_remaining_sec"] is None

                        # 2. mark_as_read(start_typing=True, typing_delay_sec=1.0, hold_in_chat_sec=10.0)
                        mark_res = await sess_dlg.call_tool(
                            "mark_as_read",
                            {
                                "up_to_msg_id": 1,
                                "hold_in_chat_sec": 10.0,
                                "offline_delay_sec": 2.0,
                                "start_typing": True,
                                "typing_delay_sec": 1.0,
                            },
                        )
                        assert not mark_res.is_error
                        await clock.advance_until(
                            lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "pre_typing_delay"
                        )
                        r_pre_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_pre_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_pre_ro, r_pre_dlg):
                            assert res.structured_content["daemon_in_chat"] is True
                            assert res.structured_content["daemon_typing"] is False
                            assert res.structured_content["motor_phase"] == "pre_typing_delay"
                            assert res.structured_content["viewport_hold_remaining_sec"] > 8.0

                        await clock.advance(1.1)
                        r_pt_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_pt_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_pt_ro, r_pt_dlg):
                            assert res.structured_content["daemon_in_chat"] is True
                            assert res.structured_content["daemon_typing"] is True
                            assert res.structured_content["motor_phase"] == "typing"
                            assert res.structured_content["viewport_hold_remaining_sec"] > 7.0

                        # 3. send_message with hold_in_chat_sec=5.0 -> typing -> viewport_hold -> offline_teardown -> idle
                        send_res = await sess_dlg.call_tool(
                            "send_message",
                            {"bubbles": [{"text": "Here is a longer reply so typing runs cleanly"}], "mark_read": True, "hold_in_chat_sec": 5.0, "offline_delay_sec": 2.0},
                        )
                        assert not send_res.is_error
                        await clock.advance_until(
                            lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "typing"
                        )
                        r_type_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_type_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_type_ro, r_type_dlg):
                            assert res.structured_content["daemon_in_chat"] is True
                            assert res.structured_content["daemon_typing"] is True
                            assert res.structured_content["motor_phase"] == "typing"
                            assert res.structured_content["viewport_hold_remaining_sec"] is None

                        await clock.advance_until(
                            lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "viewport_hold"
                        )
                        r_hold_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_hold_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_hold_ro, r_hold_dlg):
                            assert res.structured_content["daemon_in_chat"] is True
                            assert res.structured_content["daemon_typing"] is False
                            assert res.structured_content["motor_phase"] == "viewport_hold"
                            assert 4.0 <= res.structured_content["viewport_hold_remaining_sec"] <= 5.0

                        await clock.advance(5.2)
                        await clock.advance_until(
                            lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "offline_teardown"
                        )
                        r_td_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_td_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_td_ro, r_td_dlg):
                            assert res.structured_content["daemon_in_chat"] is False
                            assert res.structured_content["daemon_typing"] is False
                            assert res.structured_content["motor_phase"] == "offline_teardown"
                            assert res.structured_content["viewport_hold_remaining_sec"] is None

                        await clock.advance(2.5)
                        r_end_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_end_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_end_ro, r_end_dlg):
                            assert res.structured_content["motor_phase"] == "idle"
                            assert res.structured_content["daemon_typing"] is False
                            assert res.structured_content["viewport_hold_remaining_sec"] is None

                        # 4. send_message with unread_chars > 0 exposes reading_pause on read_chat
                        await store.upsert_message(
                            MessageRecord(
                                chat_id=101,
                                msg_id=2,
                                sender_id=101,
                                is_outgoing=False,
                                origin="peer",
                                text="y" * 160,
                                timestamp=int(clock.wall_time()),
                                ingested_at=int(clock.wall_time()),
                            )
                        )
                        send2_res = await sess_dlg.call_tool(
                            "send_message",
                            {"bubbles": [{"text": "reading pause check"}], "mark_read": True, "hold_in_chat_sec": 0.0, "offline_delay_sec": 1.0},
                        )
                        assert not send2_res.is_error
                        await clock.advance_until(
                            lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "reading_pause"
                        )
                        r_rp_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_rp_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_rp_ro, r_rp_dlg):
                            assert res.structured_content["daemon_in_chat"] is True
                            assert res.structured_content["daemon_typing"] is False
                            assert res.structured_content["motor_phase"] == "reading_pause"
                            assert res.structured_content["viewport_hold_remaining_sec"] is None


async def test_mcp_get_style_profile_v17_args_validation_and_surfaces(
    tmp_path: Path,
) -> None:
    settings = Settings(
        _env_file=None,
        db_path=tmp_path / "mcp_v17_style.db",
        session_path=tmp_path / "telegram.session",
        owner_user_id=OWNER_ID,
        mcp_secret=MCP_SECRET,
        style_lookback_days=180,
    )
    now_ts = int(datetime.now(tz=timezone.utc).timestamp())
    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=now_ts)
        msgs: list[MessageRecord] = []
        mid = 1
        for idx in range(15):
            ts = now_ts - (15 - idx) * 3700
            msgs.append(
                MessageRecord(
                    chat_id=101,
                    msg_id=mid,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text=f"ping {idx}",
                    timestamp=ts - 10,
                    ingested_at=ts - 10,
                )
            )
            mid += 1
            msgs.append(
                MessageRecord(
                    chat_id=101,
                    msg_id=mid,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    text=f"reply {idx}",
                    timestamp=ts,
                    ingested_at=ts,
                )
            )
            mid += 1
        # Add older turns at 60d ago so lookback_days=30 vs 180 changes sample_size_turns
        for old_idx in range(3):
            old_ts = now_ts - (60 + old_idx) * 86400
            msgs.append(
                MessageRecord(
                    chat_id=101,
                    msg_id=mid,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    text=f"older opener {old_idx}",
                    timestamp=old_ts,
                    ingested_at=old_ts,
                )
            )
            mid += 1
        # Add a recent turn 120s after peer prompt so max_prompt_gap_sec=60 vs 1800 changes attachment
        gap_peer_id = mid
        msgs.append(
            MessageRecord(
                chat_id=101,
                msg_id=gap_peer_id,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="delayed prompt",
                timestamp=now_ts - 200,
                ingested_at=now_ts - 200,
            )
        )
        mid += 1
        msgs.append(
            MessageRecord(
                chat_id=101,
                msg_id=mid,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="human",
                text="delayed reply",
                timestamp=now_ts - 80,
                ingested_at=now_ts - 80,
            )
        )
        last_human_id = mid
        mid += 1
        msgs.append(
            MessageRecord(
                chat_id=101,
                msg_id=mid,
                sender_id=OWNER_ID,
                is_outgoing=True,
                origin="daemon",
                text="daemon reply",
                timestamp=now_ts - 20,
                ingested_at=now_ts - 20,
            )
        )
        await store.upsert_messages(msgs)

        app = create_asgi_app(settings, store)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        dialog_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")

        async with app.router.lifespan_context(app):
            for surface in ("/mcp", "/mcp/ro"):
                async with _open_mcp_session(app, surface, wild_ro) as sess:
                    tools = {t.name: t for t in (await sess.list_tools()).tools}
                    props = tools["get_style_profile"].input_schema["properties"]
                    assert {
                        "chat_id",
                        "lookback_days",
                        "max_candidates",
                        "max_prompt_gap_sec",
                        "max_exchange_turns",
                    } <= set(props)
                    assert "max_samples" not in props

                    default_res = await sess.call_tool("get_style_profile", {"chat_id": 101})
                    assert not default_res.is_error
                    assert default_res.structured_content is not None
                    default_profile = default_res.structured_content["result"]
                    assert default_profile["sample_size_turns"] == 19
                    assert default_profile["latest_owner_msg_id"] == last_human_id
                    assert len(default_profile["candidates"]) == 19
                    assert "descriptors" not in default_profile
                    assert "sample_turns" not in default_profile
                    assert "metrics" in default_profile

                    res_30d = await sess.call_tool(
                        "get_style_profile",
                        {
                            "chat_id": 101,
                            "lookback_days": 30,
                            "max_candidates": 5,
                            "max_prompt_gap_sec": 60,
                            "max_exchange_turns": 1,
                        },
                    )
                    assert not res_30d.is_error
                    p30 = res_30d.structured_content["result"]
                    assert p30["sample_size_turns"] == 16
                    assert len(p30["candidates"]) == 5

                    # Explicit null optional parameters fall back cleanly to defaults
                    res_nulls = await sess.call_tool(
                        "get_style_profile",
                        {
                            "chat_id": 101,
                            "lookback_days": None,
                            "max_candidates": None,
                            "max_prompt_gap_sec": None,
                            "max_exchange_turns": None,
                        },
                    )
                    assert not res_nulls.is_error
                    assert res_nulls.structured_content["result"]["sample_size_turns"] == 19

                    # Validation bounds enforcement (including bool rejection)
                    for bad_args in (
                        {"chat_id": 101, "lookback_days": 0},
                        {"chat_id": 101, "lookback_days": 366},
                        {"chat_id": 101, "lookback_days": True},
                        {"chat_id": 101, "max_candidates": 0},
                        {"chat_id": 101, "max_candidates": 101},
                        {"chat_id": 101, "max_candidates": True},
                        {"chat_id": 101, "max_prompt_gap_sec": 59},
                        {"chat_id": 101, "max_prompt_gap_sec": 86401},
                        {"chat_id": 101, "max_prompt_gap_sec": False},
                        {"chat_id": 101, "max_exchange_turns": 0},
                        {"chat_id": 101, "max_exchange_turns": 13},
                        {"chat_id": 101, "max_exchange_turns": True},
                        {"chat_id": 101, "max_exchange_turns": False},
                    ):
                        err_res = await sess.call_tool("get_style_profile", bad_args)
                        assert err_res.is_error, f"Expected error for {bad_args}"

            async with _open_mcp_session(app, "/mcp/dialog", dialog_rw) as sess_dlg:
                dlg_tools = {t.name for t in (await sess_dlg.list_tools()).tools}
                assert "get_style_profile" not in dlg_tools





async def test_mcp_viewport_hold_and_leave_chat_on_multi_and_dialog(tmp_path: Path) -> None:
    """ADR 0005 §2: verify hold_in_chat_sec, offline_delay_sec, and leave_chat on /mcp and /mcp/dialog."""
    import json

    clock = VirtualClock(start_mono=9000.0, start_wall=1_700_050_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_h")
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice},
    )

    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_contact(
            101,
            username="alice_h",
            display_name="Alice",
            now=1_700_049_000,
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="hey there",
                timestamp=1_700_049_500,
                ingested_at=1_700_049_500,
            )
        )
        adapter = TelegramAdapter(
            settings,
            store,
            client=fake_client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
            sleep_fn=clock.sleep,
        )
        await adapter.connect()
        humanizer = Humanizer(
            settings,
            store,
            adapter,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
            rng=rng,
        )
        await humanizer.start()
        try:
            app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
            single_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")
            single_ro = mint_dialog_token(MCP_SECRET, 101, mode="ro")

            async with app.router.lifespan_context(app):
                # 1. Verify schema exposure on /mcp/dialog (no chat_id, includes hold/offline/typing_delay_sec/leave_chat).
                async with _open_mcp_session(app, "/mcp/dialog", single_rw) as sess:
                    tools = {t.name: t for t in (await sess.list_tools()).tools}
                    for tool_name in ("send_message", "send_reaction", "mark_as_read"):
                        props = tools[tool_name].input_schema["properties"]
                        assert "hold_in_chat_sec" in props
                        assert "offline_delay_sec" in props
                        assert "chat_id" not in props
                    assert "start_typing" in tools["mark_as_read"].input_schema["properties"]
                    assert "typing_delay_sec" in tools["mark_as_read"].input_schema["properties"]
                    leave_props = tools["leave_chat"].input_schema["properties"]
                    assert "after_sec" in leave_props
                    assert "offline_delay_sec" in leave_props
                    assert "chat_id" not in leave_props

                    # 2. mark_as_read with hold_in_chat_sec keeps daemon_in_chat=True until leave_chat.
                    res_read = await sess.call_tool(
                        "mark_as_read",
                        {"up_to_msg_id": 10, "hold_in_chat_sec": 30.0, "offline_delay_sec": 2.0},
                    )
                    assert not res_read.is_error
                    await clock.advance_until(
                        lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "viewport_hold"
                    )
                    await clock.advance(0.1)

                    res_chat = await sess.call_tool("read_chat", {})
                    assert not res_chat.is_error
                    chat_payload = json.loads(res_chat.content[0].text)
                    assert chat_payload["daemon_in_chat"] is True

                    res_leave = await sess.call_tool(
                        "leave_chat",
                        {"after_sec": 0.0, "offline_delay_sec": 1.0},
                    )
                    assert not res_leave.is_error
                    leave_payload = json.loads(res_leave.content[0].text)
                    assert leave_payload == {"status": "closed", "chat_id": 101, "in_chat": False}

                    res_chat_after = await sess.call_tool("read_chat", {})
                    assert not res_chat_after.is_error
                    assert json.loads(res_chat_after.content[0].text)["daemon_in_chat"] is False

                    # 2b. mark_as_read forwards typing_delay_sec and rejects invalid typing_delay_sec on /mcp/dialog.
                    fake_client.typing_calls.clear()
                    res_typed = await sess.call_tool(
                        "mark_as_read",
                        {
                            "up_to_msg_id": 10,
                            "hold_in_chat_sec": 30.0,
                            "start_typing": True,
                            "typing_delay_sec": 1.5,
                        },
                    )
                    assert not res_typed.is_error
                    await clock.advance_until(
                        lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "pre_typing_delay"
                    )
                    await clock.advance(1.0)
                    assert fake_client.typing_calls == []
                    await clock.advance(0.6)
                    assert len(fake_client.typing_calls) == 1
                    assert fake_client.typing_calls[0][0] == 101
                    await sess.call_tool("leave_chat", {"after_sec": 0.0, "offline_delay_sec": 1.0})

                    for bad_delay in (-0.5, True, "NaN"):
                        res_bad = await sess.call_tool(
                            "mark_as_read",
                            {
                                "up_to_msg_id": 10,
                                "hold_in_chat_sec": 10.0,
                                "start_typing": True,
                                "typing_delay_sec": bad_delay,
                            },
                        )
                        assert res_bad.is_error

                # 3. Read-only token is rejected on leave_chat.
                async with _open_mcp_session(app, "/mcp/dialog", single_ro) as sess_ro:
                    res_ro = await sess_ro.call_tool("leave_chat", {"after_sec": 0.0})
                    assert res_ro.is_error

                # 4. /mcp exposes and forwards typing_delay_sec on mark_as_read as well.
                mcp_rw = mint_token(MCP_SECRET, chats="*", mode="rw")
                async with _open_mcp_session(app, "/mcp", mcp_rw) as sess_mcp:
                    mcp_tools = {t.name: t for t in (await sess_mcp.list_tools()).tools}
                    assert "typing_delay_sec" in mcp_tools["mark_as_read"].input_schema["properties"]

                    fake_client.typing_calls.clear()
                    res_mcp_typed = await sess_mcp.call_tool(
                        "mark_as_read",
                        {
                            "chat_id": 101,
                            "up_to_msg_id": 10,
                            "hold_in_chat_sec": 30.0,
                            "start_typing": True,
                            "typing_delay_sec": 0.0,
                        },
                    )
                    assert not res_mcp_typed.is_error
                    await clock.advance_until(lambda: len(fake_client.typing_calls) == 1)
                    await clock.advance(0.05)
                    assert len(fake_client.typing_calls) == 1
                    assert fake_client.typing_calls[0][0] == 101
                    await sess_mcp.call_tool(
                        "leave_chat", {"chat_id": 101, "after_sec": 0.0, "offline_delay_sec": 1.0}
                    )

                    res_mcp_bad = await sess_mcp.call_tool(
                        "mark_as_read",
                        {
                            "chat_id": 101,
                            "up_to_msg_id": 10,
                            "hold_in_chat_sec": 10.0,
                            "start_typing": True,
                            "typing_delay_sec": -1.0,
                        },
                    )
                    assert res_mcp_bad.is_error
        finally:
            await humanizer.close()
            await adapter.close()


async def test_adr0006_mcp_static_fuses_read_only_and_media_403(tmp_path: Path) -> None:
    clock = VirtualClock(start_mono=1000.0, start_wall=1_700_050_000.0)
    rng = DeterministicRandom(random_value=0.0)
    DENIED_IN_ALLOW = 501
    settings = _make_settings(
        tmp_path,
        denylisted_chat_ids=[DENIED_IN_ALLOW],
        allowed_chat_ids=[101, DENIED_IN_ALLOW],
        read_only_mode=True,
    )

    # Seed unconstrained DB first so rows exist for 101, 202 (outside allowed), and 501 (denylisted).
    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as seed_store:
        for cid, name in ((101, "Alice"), (202, "Bob"), (DENIED_IN_ALLOW, "Denied")):
            await seed_store.upsert_contact(cid, display_name=name, now=100)
            await seed_store.upsert_message(
                MessageRecord(
                    chat_id=cid,
                    msg_id=10,
                    sender_id=cid,
                    is_outgoing=False,
                    origin="peer",
                    text="photo",
                    media_type="photo",
                    timestamp=1000,
                    ingested_at=1000,
                )
            )

    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: _make_user(101, first_name="Alice")},
    )
    async with SqliteStore.from_settings(settings) as store:
        adapter = TelegramAdapter(
            settings,
            store,
            client=fake_client,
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
            rng=rng,
        )
        await humanizer.start()
        try:
            app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
            wild_control = mint_token(MCP_SECRET, "*", "control")
            wild_ro = mint_token(MCP_SECRET, "*", "ro")
            scoped_denied = mint_token(MCP_SECRET, [DENIED_IN_ALLOW], "rw")
            scoped_not_allowed = mint_token(MCP_SECRET, [202], "rw")
            dlg_denied = mint_dialog_token(MCP_SECRET, DENIED_IN_ALLOW, mode="rw")
            dlg_not_allowed = mint_dialog_token(MCP_SECRET, 202, mode="rw")
            dlg_101 = mint_dialog_token(MCP_SECRET, 101, mode="rw")

            async with app.router.lifespan_context(app):
                # 1. Middleware and /media/* return HTTP 403 for denylisted and outside-allowed tokens.
                async with httpx2.AsyncClient(
                    transport=httpx2.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as http_client:
                    for bad_tok in (scoped_denied, scoped_not_allowed, dlg_denied, dlg_not_allowed):
                        r_mcp = await http_client.post(
                            "/mcp/dialog",
                            headers={"Authorization": f"Bearer {bad_tok}"},
                            json={"jsonrpc": "2.0", "id": 1, "method": "tools/list"},
                        )
                        assert r_mcp.status_code == 403

                    r_media_deny = await http_client.get(
                        f"/media/{DENIED_IN_ALLOW}/10",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_media_deny.status_code == 403
                    assert r_media_deny.json()["error"] == "denylisted_chat"

                    r_media_na = await http_client.get(
                        "/media/202/10",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_media_na.status_code == 403
                    assert r_media_na.json()["error"] == "chat_not_allowed"

                    r_media_dlg_na = await http_client.get(
                        "/media/dialog/10",
                        headers={"Authorization": f"Bearer {dlg_not_allowed}"},
                    )
                    assert r_media_dlg_na.status_code == 403

                # 2. Wildcard /mcp and /mcp/ro enforce visibility and READ_ONLY_MODE.
                async with _open_mcp_session(app, "/mcp", wild_control) as sess_control:
                    inbox = await sess_control.call_tool("get_inbox_status", {})
                    assert [d["chat_id"] for d in inbox.structured_content["dialogs"]] == [101]

                    for tool_name, args, prefix in (
                        ("read_chat", {"chat_id": DENIED_IN_ALLOW}, "[denylisted_chat]"),
                        ("read_chat", {"chat_id": 202}, "[chat_not_allowed]"),
                        ("mint_dialog_token", {"chat_id": DENIED_IN_ALLOW}, "[denylisted_chat]"),
                        ("mint_dialog_token", {"chat_id": 202}, "[chat_not_allowed]"),
                        ("cancel_outbound_jobs", {"chat_id": DENIED_IN_ALLOW}, "[denylisted_chat]"),
                        ("cancel_outbound_jobs", {"chat_id": 202}, "[chat_not_allowed]"),
                        ("send_message", {"chat_id": DENIED_IN_ALLOW, "bubbles": [{"text": "x"}]}, "[denylisted_chat]"),
                        ("send_message", {"chat_id": 202, "bubbles": [{"text": "x"}]}, "[chat_not_allowed]"),
                        ("send_message", {"chat_id": 101, "bubbles": [{"text": "x"}]}, "[read_only_mode]"),
                        ("mark_as_read", {"chat_id": 101, "up_to_msg_id": 10}, "[read_only_mode]"),
                        ("send_reaction", {"chat_id": 101, "msg_id": 10, "emoji": "👍"}, "[read_only_mode]"),
                    ):
                        err = await sess_control.call_tool(tool_name, args)
                        assert err.is_error, f"Expected error for {tool_name}({args})"
                        assert prefix in err.content[0].text

                    # cancel_outbound_jobs succeeds even when READ_ONLY_MODE=True.
                    cancel_ok = await sess_control.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 101, "reason": "ro check"}
                    )
                    assert not cancel_ok.is_error
                    assert cancel_ok.structured_content == {
                        "status": "cancelled",
                        "chat_id": 101,
                        "cancelled_jobs": 0,
                        "closed_viewport": False,
                    }

                async with _open_mcp_session(app, "/mcp/dialog", dlg_101) as sess_dlg:
                    err_dlg_ro = await sess_dlg.call_tool("send_message", {"bubbles": [{"text": "blocked"}]})
                    assert err_dlg_ro.is_error
                    assert "[read_only_mode]" in err_dlg_ro.content[0].text
        finally:
            await humanizer.close()
            await adapter.close()


async def test_adr0006_mcp_mint_mode_cancel_outbound_jobs_and_last_human_message_at(
    tmp_path: Path,
) -> None:
    clock = VirtualClock(start_mono=2000.0, start_wall=1_700_060_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_m")
    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice},
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_contact(102, display_name="Bob", now=100)
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=10,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="ping",
                timestamp=int(clock.wall_time()) - 20,
                ingested_at=int(clock.wall_time()) - 20,
            )
        )
        adapter = TelegramAdapter(
            settings,
            store,
            client=fake_client,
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
            rng=rng,
        )
        await humanizer.start()
        try:
            app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
            wild_control = mint_token(MCP_SECRET, "*", "control")
            wild_rw = mint_token(MCP_SECRET, "*", "rw")
            wild_ro = mint_token(MCP_SECRET, "*", "ro")

            async with app.router.lifespan_context(app):
                # 1. mint_dialog_token honors explicit mode='ro'|'rw' and defaults fail-closed to 'ro'.
                async with _open_mcp_session(app, "/mcp", wild_control) as sess_control:
                    mint_ro = await sess_control.call_tool(
                        "mint_dialog_token", {"chat_id": 101, "mode": "ro"}
                    )
                    assert not mint_ro.is_error
                    assert mint_ro.structured_content["mode"] == "ro"
                    ro_tok = mint_ro.structured_content["dialog_mcp_token"]
                    assert verify_token(ro_tok, MCP_SECRET).mode == "ro"

                    mint_rw = await sess_control.call_tool(
                        "mint_dialog_token", {"chat_id": 102, "mode": "rw"}
                    )
                    assert not mint_rw.is_error
                    assert mint_rw.structured_content["mode"] == "rw"
                    rw_tok_102 = mint_rw.structured_content["dialog_mcp_token"]
                    assert verify_token(rw_tok_102, MCP_SECRET).mode == "rw"

                    mint_default = await sess_control.call_tool(
                        "mint_dialog_token", {"chat_id": 102}
                    )
                    assert not mint_default.is_error
                    assert mint_default.structured_content["mode"] == "ro"

                    # Mint an rw token for 101 to test /mcp/dialog cancel_outbound_jobs.
                    mint_101_rw = await sess_control.call_tool(
                        "mint_dialog_token", {"chat_id": 101, "mode": "rw"}
                    )
                    dlg_101_rw = mint_101_rw.structured_content["dialog_mcp_token"]

                # 2. Mode enforcement: /mcp cancel_outbound_jobs requires control; /mcp/dialog requires rw/control.
                async with _open_mcp_session(app, "/mcp", wild_rw) as sess_rw:
                    err_rw_cancel = await sess_rw.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 101}
                    )
                    assert err_rw_cancel.is_error

                async with _open_mcp_session(app, "/mcp/dialog", ro_tok) as sess_dlg_ro:
                    err_dlg_ro_cancel = await sess_dlg_ro.call_tool("cancel_outbound_jobs", {})
                    assert err_dlg_ro_cancel.is_error

                # 3. /mcp/dialog cancel_outbound_jobs aborts active + queued jobs and closes viewport.
                async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg_rw:
                    tools_dlg = {t.name: t for t in (await sess_dlg_rw.list_tools()).tools}
                    assert "chat_id" not in tools_dlg["cancel_outbound_jobs"].input_schema.get("properties", {})

                    q1 = await sess_dlg_rw.call_tool(
                        "send_message", {"bubbles": [{"text": "queued first bubble in dialog"}]}
                    )
                    q2 = await sess_dlg_rw.call_tool(
                        "send_message", {"bubbles": [{"text": "queued second bubble in dialog"}]}
                    )
                    assert not q1.is_error and not q2.is_error
                    await clock.advance(0.2)

                    cancel_dlg = await sess_dlg_rw.call_tool(
                        "cancel_outbound_jobs", {"reason": "escalation"}
                    )
                    assert not cancel_dlg.is_error
                    assert cancel_dlg.structured_content == {
                        "status": "cancelled",
                        "chat_id": 101,
                        "cancelled_jobs": 2,
                        "closed_viewport": True,
                    }

                # 4. /mcp control cancel_outbound_jobs preempts held viewport and exposes last_human_message_at.
                async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg_rw:
                    mar = await sess_dlg_rw.call_tool(
                        "mark_as_read", {"up_to_msg_id": 10, "hold_in_chat_sec": 30.0}
                    )
                    assert not mar.is_error
                    await clock.advance(0.1)

                async with _open_mcp_session(app, "/mcp", wild_control) as sess_control:
                    cancel_control = await sess_control.call_tool(
                        "cancel_outbound_jobs", {"chat_id": 101, "reason": "owner pause"}
                    )
                    assert not cancel_control.is_error
                    assert cancel_control.structured_content == {
                        "status": "cancelled",
                        "chat_id": 101,
                        "cancelled_jobs": 0,
                        "closed_viewport": True,
                    }

                    rc_before = await sess_control.call_tool("read_chat", {"chat_id": 101})
                    assert "autonomy_paused" not in rc_before.structured_content
                    assert rc_before.structured_content["last_human_message_at"] is None

                # Read receipt does not set last_human_message_at; manual owner message does.
                await clock.advance(5.0)
                await fake_client.emit_update(
                    types.UpdateReadHistoryInbox(
                        peer=types.PeerUser(101),
                        max_id=10,
                        still_unread_count=0,
                        pts=1,
                        pts_count=1,
                    )
                )
                async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                    rc_after_read = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                    assert rc_after_read.structured_content["last_human_message_at"] is None

                await clock.advance(5.0)
                manual_ts = int(clock.wall_time())
                await adapter._on_new_message_event(
                    SimpleNamespace(
                        is_private=True,
                        chat_id=101,
                        message=SimpleNamespace(
                            id=200,
                            chat_id=101,
                            sender_id=OWNER_ID,
                            out=True,
                            raw_text="manual owner msg",
                            date=datetime.fromtimestamp(manual_ts, tz=timezone.utc),
                            media=None,
                            reply_to=None,
                            edit_date=None,
                            reactions=None,
                        ),
                    )
                )
                async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                    rc_after_msg = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                    assert rc_after_msg.structured_content["last_human_message_at"] == manual_ts
                    inbox_after = await sess_ro.call_tool("get_inbox_status", {})
                    by_id = {d["chat_id"]: d for d in inbox_after.structured_content["dialogs"]}
                    assert by_id[101]["last_human_message_at"] == manual_ts
                    assert by_id[102]["last_human_message_at"] is None
        finally:
            await humanizer.close()
            await adapter.close()


@pytest.mark.asyncio
async def test_mcp_ro_get_pacing_history_end_to_end(tmp_path: Path) -> None:
    """Verify /mcp/ro get_pacing_history: surface isolation, zero MTProto/read receipts, privacy, bounds, and token scope."""
    settings = _make_settings(
        tmp_path,
        denylisted_chat_ids=[202],
        allowed_chat_ids=[101, 102, 202],
    )
    class _SpyNoIoAdapter:
        owner_user_id = OWNER_ID

        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"get_pacing_history must not touch adapter.{name}")

    spy_adapter = _SpyNoIoAdapter()

    # Seed denylisted contact 202 before opening with denylisted_chat_ids=[202]
    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as seed_store:
        await seed_store.upsert_contact(202, display_name="Denied", username="denied_secret", now=1000)

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", username="alice_secret", now=1000)
        await store.upsert_contact(102, display_name="Bob", username="bob_secret", now=1000)

        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=idx,
                    sender_id=OWNER_ID if is_out else 101,
                    is_outgoing=is_out,
                    origin=origin,
                    text=text,
                    timestamp=ts,
                    ingested_at=ts,
                )
                for idx, (is_out, origin, text, ts) in enumerate(
                    [
                        (False, "peer", "PRIVATE_TEXT_1?", 1000),
                        (True, "human", "PRIVATE_TEXT_2", 1020),
                        (True, "daemon", "PRIVATE_TEXT_3？ ", 1040),
                        (True, "unknown", "PRIVATE_TEXT_4", 1060),
                    ],
                    start=1,
                )
            ]
        )
        await store.create_outbound_job(
            OutboundJobRecord(
                job_id="job_norm_4",
                chat_id=101,
                job_type="send_message",
                bubbles=[OutboundBubble(text="PRIVATE_TEXT_4")],
                status="sent",
                sent_msg_ids=[4],
                created_at=1055,
                updated_at=1060,
            )
        )
        await store.upsert_message(
            MessageRecord(
                chat_id=102,
                msg_id=1,
                sender_id=102,
                is_outgoing=False,
                origin="peer",
                text="BOB_SECRET_MSG",
                timestamp=2000,
                ingested_at=2000,
            )
        )

        app = create_asgi_app(settings, store, adapter=spy_adapter)  # type: ignore[arg-type]
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        scoped_ro = mint_token(MCP_SECRET, [101], "ro")

        async with app.router.lifespan_context(app):
            # 1. Wildcard /mcp/ro call with explicit chat_ids including denylisted, out-of-allowlist, and unknown
            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                res = await sess_ro.call_tool(
                    "get_pacing_history",
                    {
                        "chat_ids": [101, 202, 303, 777000, 999999],
                        "since": 1000,
                        "until": 1060,
                        "max_messages_per_chat": 3,
                    },
                )
                assert not res.is_error
                raw_text = res.content[0].text
                for secret_val in (
                    "PRIVATE_TEXT_1",
                    "PRIVATE_TEXT_2",
                    "PRIVATE_TEXT_3",
                    "PRIVATE_TEXT_4",
                    "alice_secret",
                    "bob_secret",
                    "denied_secret",
                    "BOB_SECRET_MSG",
                ):
                    assert secret_val not in raw_text

                payload = res.structured_content
                assert payload["since"] == 1000
                assert payload["until"] == 1060
                assert payload["truncated"] is True
                assert len(payload["chats"]) == 1
                chat = payload["chats"][0]
                assert chat["chat_id"] == 101
                assert chat["display_name"] == "Alice"
                assert chat["total_messages_in_window"] == 4
                assert chat["truncated"] is True
                assert [m["msg_id"] for m in chat["messages"]] == [2, 3, 4]
                assert [m["origin"] for m in chat["messages"]] == ["human", "daemon", "daemon"]
                assert [m["ends_with_question"] for m in chat["messages"]] == [False, True, False]

                # 2. Validation error returns MCP tool error
                for bad_args in (
                    {"chat_ids": [0]},
                    {"chat_ids": list(range(1, 102))},
                    {"since": -1},
                    {"since": 2000, "until": 1000},
                    {"max_chats": 0},
                    {"max_chats": 101},
                    {"max_messages_per_chat": 2001},
                    {"max_total_messages": 25001},
                ):
                    err = await sess_ro.call_tool("get_pacing_history", bad_args)
                    assert err.is_error

            # 3. Scoped /mcp/ro token sees only its authorized chat
            async with _open_mcp_session(app, "/mcp/ro", scoped_ro) as sess_scoped:
                scoped_res = await sess_scoped.call_tool("get_pacing_history", {})
                assert not scoped_res.is_error
                assert [c["chat_id"] for c in scoped_res.structured_content["chats"]] == [101]

    # 4. Zero MTProto calls / zero backfill / zero read receipts (enforced by _SpyNoIoAdapter)


async def test_mcp_ro_get_inbox_status_volume_window_days(tmp_path: Path) -> None:
    """Verify /mcp/ro get_inbox_status volume_window_days opt-in aggregation and bounds validation."""
    settings = _make_settings(tmp_path)
    now = int(time.time())

    class _StubPresenceAdapter:
        owner_user_id = OWNER_ID
        owner_status = "offline"
        owner_active_recently = False

        def get_peer_presence(self, chat_id: int) -> tuple[str, int | None]:
            return ("online", now) if chat_id == 101 else ("offline", None)

        def is_typing(self, chat_id: int) -> bool:
            return False

        def human_active_in_chat_recently(self, chat_id: int) -> bool:
            return False

    adapter = _StubPresenceAdapter()

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=now - 20_000)
        await store.upsert_contact(102, display_name="QuietBob", now=now - 20_000)

        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="too old",
                    timestamp=now - 10 * 86400,
                    ingested_at=now - 10 * 86400,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="hello",
                    timestamp=now - 500,
                    ingested_at=now - 500,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    text="hi!",
                    timestamp=now - 400,
                    ingested_at=now - 400,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="daemon",
                    text="yo",
                    timestamp=now - 300,
                    ingested_at=now - 300,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=5,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="unknown",
                    text="ok",
                    timestamp=now - 200,
                    ingested_at=now - 200,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=6,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="gone",
                    timestamp=now - 100,
                    deleted_at=now - 50,
                    ingested_at=now - 100,
                ),
                MessageRecord(
                    chat_id=102,
                    msg_id=1,
                    sender_id=102,
                    is_outgoing=False,
                    origin="peer",
                    text="stale bob",
                    timestamp=now - 20 * 86400,
                    ingested_at=now - 20 * 86400,
                ),
            ]
        )

        app = create_asgi_app(settings, store, adapter=adapter)  # type: ignore[arg-type]
        wild_ro = mint_token(MCP_SECRET, "*", "ro")

        async with app.router.lifespan_context(app):
            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                listed = await sess_ro.list_tools()
                by_name = {t.name: t for t in listed.tools}
                assert "volume_window_days" in by_name["get_inbox_status"].input_schema["properties"]

                # Omitted / null volume_window_days skips aggregation and returns null fields.
                for args in ({}, {"volume_window_days": None}):
                    res_none = await sess_ro.call_tool("get_inbox_status", args)
                    assert not res_none.is_error
                    for dialog in res_none.structured_content["dialogs"]:
                        assert dialog["volume_chars"] is None
                        assert dialog["volume_min_msg_id"] is None

                # Valid volume_window_days=7 aggregates all non-deleted origins in window.
                res_7 = await sess_ro.call_tool(
                    "get_inbox_status", {"volume_window_days": 7}
                )
                assert not res_7.is_error
                by_id = {d["chat_id"]: d for d in res_7.structured_content["dialogs"]}
                assert by_id[101]["online_status"] == "online"
                assert by_id[101]["last_seen"] == now
                assert by_id[101]["volume_chars"] == 12
                assert by_id[101]["volume_min_msg_id"] == 2
                assert by_id[102]["volume_chars"] == 0
                assert by_id[102]["volume_min_msg_id"] is None

                # Boundary valid values (1 and 90).
                res_1 = await sess_ro.call_tool(
                    "get_inbox_status", {"volume_window_days": 1}
                )
                assert not res_1.is_error
                res_90 = await sess_ro.call_tool(
                    "get_inbox_status", {"volume_window_days": 90}
                )
                assert not res_90.is_error
                by_id_90 = {d["chat_id"]: d for d in res_90.structured_content["dialogs"]}
                assert by_id_90[101]["volume_chars"] == 19
                assert by_id_90[101]["volume_min_msg_id"] == 1
                assert by_id_90[102]["volume_chars"] == 9
                assert by_id_90[102]["volume_min_msg_id"] == 1

                # Invalid values rejected with MCP tool error.
                for bad_val in (0, -1, 91, True, False, 7.5, "7"):
                    err = await sess_ro.call_tool(
                        "get_inbox_status", {"volume_window_days": bad_val}
                    )
                    assert err.is_error


@pytest.mark.asyncio
async def test_v15_send_human_message_surface_isolation_fuses_and_validation(tmp_path: Path) -> None:
    """Verify send_human_message isolation, token mode checks, safety fuses, and arg validation."""
    clock = VirtualClock(start_mono=3000.0, start_wall=1_795_975_000.0)
    rng = DeterministicRandom(random_value=0.0)
    DENIED_IN_ALLOW = 501501

    alice = _make_user(101, first_name="Alice", username="alice_v15")
    bob = _make_user(202, first_name="Bob", username="bob_v15")
    denied_user = _make_user(DENIED_IN_ALLOW, first_name="Denied")
    fake_client = FakeTelethonClient(
        entities={101: alice, 202: bob, DENIED_IN_ALLOW: denied_user},
    )

    ro_settings = _make_settings(
        tmp_path,
        denylisted_chat_ids=[DENIED_IN_ALLOW],
        allowed_chat_ids=[101, DENIED_IN_ALLOW],
        read_only_mode=True,
    )
    async with SqliteStore(ro_settings.db_path, owner_user_id=OWNER_ID) as seed_store:
        await seed_store.upsert_contact(101, display_name="Alice", now=int(clock.wall_time()))
        await seed_store.upsert_contact(DENIED_IN_ALLOW, display_name="Denied", now=int(clock.wall_time()))

    async with SqliteStore.from_settings(ro_settings) as store:
        adapter = TelegramAdapter(
            ro_settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        )
        await adapter.connect()
        humanizer = Humanizer(
            ro_settings,
            store,
            adapter,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
            rng=rng,
        )
        await humanizer.start()
        try:
            app = create_asgi_app(ro_settings, store, adapter=adapter, humanizer=humanizer)
            wild_control = mint_token(MCP_SECRET, "*", "control")
            wild_rw = mint_token(MCP_SECRET, "*", "rw")
            wild_ro = mint_token(MCP_SECRET, "*", "ro")
            dlg_101_rw = mint_token(MCP_SECRET, [101], "rw")
            dlg_101_control = mint_token(MCP_SECRET, [101], "control")

            async with app.router.lifespan_context(app):
                # 1. Surface isolation: exposed ONLY on /mcp, NEVER on /mcp/ro or /mcp/dialog.
                async with _open_mcp_session(app, "/mcp", wild_control) as sess_ctrl:
                    ctrl_tools = {t.name for t in (await sess_ctrl.list_tools()).tools}
                    assert "send_human_message" in ctrl_tools
                async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                    ro_tools = {t.name for t in (await sess_ro.list_tools()).tools}
                    assert "send_human_message" not in ro_tools
                async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg:
                    dlg_tools = {t.name for t in (await sess_dlg.list_tools()).tools}
                    assert "send_human_message" not in dlg_tools
                async with _open_mcp_session(app, "/mcp/dialog", dlg_101_control) as sess_dlg_ctrl:
                    dlg_ctrl_tools = {t.name for t in (await sess_dlg_ctrl.list_tools()).tools}
                    assert "send_human_message" not in dlg_ctrl_tools

                # 2. Mode enforcement on /mcp: reject 'ro' and 'rw' tokens.
                for non_ctrl_tok in (wild_ro, wild_rw):
                    async with _open_mcp_session(app, "/mcp", non_ctrl_tok) as sess_non_ctrl:
                        err = await sess_non_ctrl.call_tool(
                            "send_human_message", {"chat_id": 101, "text": "nope"}
                        )
                        assert err.is_error
                        assert "control" in err.content[0].text

                # 3. Safety fuses & invalid arguments on /mcp.
                async with _open_mcp_session(app, "/mcp", wild_control) as sess_ctrl:
                    for args, prefix in (
                        ({"chat_id": 0, "text": "x"}, "[denylisted_chat]"),
                        ({"chat_id": -5, "text": "x"}, "[denylisted_chat]"),
                        ({"chat_id": 777000, "text": "x"}, "[denylisted_chat]"),
                        ({"chat_id": 42777, "text": "x"}, "[denylisted_chat]"),
                        ({"chat_id": OWNER_ID, "text": "x"}, "[denylisted_chat]"),
                        ({"chat_id": DENIED_IN_ALLOW, "text": "x"}, "[denylisted_chat]"),
                        ({"chat_id": 202, "text": "x"}, "[chat_not_allowed]"),
                        ({"chat_id": 101, "text": "x"}, "[read_only_mode]"),
                    ):
                        err = await sess_ctrl.call_tool("send_human_message", args)
                        assert err.is_error, f"Expected error for {args}"
                        assert prefix in err.content[0].text

                    for bad_args in (
                        {"chat_id": 101, "text": ""},
                        {"chat_id": 101, "text": "   \n "},
                        {"chat_id": 101, "text": "hi", "reply_to_msg_id": 0},
                        {"chat_id": 101, "text": "hi", "reply_to_msg_id": -3},
                        {"chat_id": 101, "text": "hi", "reply_to_msg_id": True},
                        {"chat_id": True, "text": "hi"},
                    ):
                        err_arg = await sess_ctrl.call_tool("send_human_message", bad_args)
                        assert err_arg.is_error, f"Expected validation error for {bad_args}"
                    assert fake_client.send_message_calls == []
        finally:
            await humanizer.close()
            await adapter.close()

    # 4. Missing contact fails closed with [contact_not_found] when READ_ONLY_MODE=False.
    rw_settings = _make_settings(tmp_path / "rw", read_only_mode=False)
    async with SqliteStore.from_settings(rw_settings) as rw_store:
        rw_adapter = TelegramAdapter(
            rw_settings,
            rw_store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        )
        await rw_adapter.connect()
        try:
            app_rw = create_asgi_app(rw_settings, rw_store, adapter=rw_adapter)
            wild_control = mint_token(MCP_SECRET, "*", "control")
            async with app_rw.router.lifespan_context(app_rw):
                async with _open_mcp_session(app_rw, "/mcp", wild_control) as sess_ctrl:
                    err_missing = await sess_ctrl.call_tool(
                        "send_human_message", {"chat_id": 101, "text": "hi"}
                    )
                    assert err_missing.is_error
                    assert "[contact_not_found]" in err_missing.content[0].text
                    assert fake_client.send_message_calls == []
        finally:
            await rw_adapter.close()


@pytest.mark.asyncio
async def test_v15_send_human_message_preempts_jobs_echo_suppression_and_webhooks(
    tmp_path: Path,
) -> None:
    """Verify send_human_message end-to-end execution: preemption, takeover bypass, echo suppression, and webhooks."""
    clock = VirtualClock(start_mono=4000.0, start_wall=1_700_005_000.0)
    rng = DeterministicRandom(random_value=0.0)
    webhook_secret = "whsec-v15-send-human-message-secret"
    webhook_url = "https://envoy.example.com/webhooks/tg-cadence"

    captured_webhooks: list[dict[str, Any]] = []
    fail_webhooks = False

    async def _mock_wh_handler(request: httpx.Request) -> httpx.Response:
        parsed = json.loads(request.content.decode("utf-8"))
        captured_webhooks.append(parsed)
        if fail_webhooks:
            return httpx.Response(503, json={"error": "unavailable"})
        return httpx.Response(202, json={"status": "accepted"})

    wh_http = httpx.AsyncClient(transport=httpx.MockTransport(_mock_wh_handler))

    alice = _make_user(101, first_name="Alice", username="alice_v15")
    bob = _make_user(102, first_name="Bob", username="bob_v15")
    fake_client = FakeTelethonClient(entities={101: alice, 102: bob})
    fake_client.next_msg_id = 404  # First sent msg_id will be 405

    settings = _make_settings(
        tmp_path,
        webhook_url=webhook_url,
        webhook_secret=webhook_secret,
        default_typing_patience=0.0,
    )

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
                text="hey are you free?",
                timestamp=int(clock.wall_time()) - 20,
                ingested_at=int(clock.wall_time()) - 20,
            )
        )
        # Seed pre-existing human takeover cooldown on 102 to verify send_human_message does NOT self-lockout.
        takeover_seed_ts = int(clock.wall_time()) - 30
        await store.record_human_activity(102, takeover_seed_ts, is_human_message=False, now=takeover_seed_ts)

        adapter = TelegramAdapter(
            settings,
            store,
            client=fake_client,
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
            rng=rng,
        )
        await humanizer.start()
        dispatcher = WebhookDispatcher(
            settings,
            store,
            adapter,
            humanizer=humanizer,
            http_client=wh_http,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
            max_retries=0,
        )
        await dispatcher.start()

        try:
            app = create_asgi_app(
                settings,
                store,
                adapter=adapter,
                humanizer=humanizer,
                webhook_dispatcher=dispatcher,
            )
            wild_control = mint_token(MCP_SECRET, "*", "control")
            dlg_101_rw = mint_token(MCP_SECRET, [101], "rw")

            async with app.router.lifespan_context(app):
                # 1. Queue 2 daemon jobs and open viewport hold on chat 101.
                async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg:
                    j1 = await sess_dlg.call_tool(
                        "send_message", {"bubbles": [{"text": "daemon bubble 1"}], "hold_in_chat_sec": 30.0}
                    )
                    j2 = await sess_dlg.call_tool("send_message", {"bubbles": [{"text": "daemon bubble 2"}]})
                    assert not j1.is_error and not j2.is_error
                    await clock.advance(0.1)
                    assert humanizer.get_daemon_chat_telemetry(101).daemon_in_chat is True

                await dispatcher.wait_for_idle()
                captured_webhooks.clear()

                # 2. Control-surface send_human_message cancels both jobs, closes viewport, acks unread,
                #    sends immediately with reply_to, mirrors origin='human', updates last_human_message_at,
                #    suppresses takeover cooldown, and emits daemon_activity(latest_msg_id=405).
                async with _open_mcp_session(app, "/mcp", wild_control) as sess_ctrl:
                    res1 = await sess_ctrl.call_tool(
                        "send_human_message",
                        {
                            "chat_id": 101,
                            "text": "hey! just saw this, hopping on a call",
                            "reply_to_msg_id": 15,
                            "mark_read": True,
                            "suppress_takeover_cooldown": True,
                        },
                    )
                    assert not res1.is_error
                    payload1 = res1.structured_content
                    assert payload1["status"] == "sent"
                    assert payload1["chat_id"] == 101
                    assert payload1["msg_id"] == 405
                    assert payload1["origin"] == "human"
                    assert payload1["cancelled_jobs"] == 2
                    sent_ts1 = payload1["timestamp"]

                    # Verify MTProto calls and viewport closed immediately.
                    assert fake_client.send_message_calls[-1] == {
                        "chat_id": 101,
                        "text": "hey! just saw this, hopping on a call",
                        "reply_to": 15,
                        "msg_id": 405,
                    }
                    assert ((), {"max_id": 15}) in [
                        (args[1:], kw) for args, kw in fake_client.send_read_acknowledge_calls
                    ] or ((101,), {"max_id": 15}) in fake_client.send_read_acknowledge_calls
                    assert humanizer.get_daemon_chat_telemetry(101).daemon_in_chat is False

                    # Verify SQLite mirror + contact state + read_chat response.
                    rc1 = await sess_ctrl.call_tool("read_chat", {"chat_id": 101})
                    assert not rc1.is_error
                    rc1_data = rc1.structured_content
                    assert rc1_data["human_active_in_chat_recently"] is False
                    assert rc1_data["last_human_message_at"] == sent_ts1
                    assert rc1_data["unread_count"] == 0
                    mirrored = [m for m in rc1_data["messages"] if m["msg_id"] == 405][0]
                    assert mirrored["origin"] == "human"
                    assert mirrored["is_outgoing"] is True
                    assert mirrored["reply_to_msg_id"] == 15
                    assert mirrored["text"] == "hey! just saw this, hopping on a call"

                    # 3. Simulate MTProto outgoing-message echo and read-receipt echo for msg_id=405;
                    #    MUST NOT flip human_active_in_chat_recently or emit human_takeover!
                    await adapter._on_new_message_event(
                        SimpleNamespace(
                            is_private=True,
                            chat_id=101,
                            message=_make_msg(
                                101,
                                405,
                                out=True,
                                text="hey! just saw this, hopping on a call",
                                ts=sent_ts1,
                            ),
                        )
                    )
                    await adapter._on_read_history_inbox(
                        types.UpdateReadHistoryInbox(
                            peer=types.PeerUser(101),
                            max_id=15,
                            still_unread_count=0,
                            pts=1,
                            pts_count=1,
                        )
                    )
                    await clock.flush()
                    await dispatcher.wait_for_idle()

                    assert adapter.human_active_in_chat_recently(101) is False
                    rc_after_echo = await sess_ctrl.call_tool("read_chat", {"chat_id": 101})
                    assert rc_after_echo.structured_content["human_active_in_chat_recently"] is False
                    assert not any(ev["event"] == "human_takeover" for ev in captured_webhooks)
                    daemon_events = [
                        ev for ev in captured_webhooks if ev["event"] == "daemon_activity"
                    ]
                    assert any(ev.get("latest_msg_id") == 405 for ev in daemon_events)

                    # 4. Succeeds when human_active_in_chat_recently == True (chat 102):
                    #    4a. suppress_takeover_cooldown=True succeeds without advancing last_human_activity_at or emitting human_takeover.
                    captured_webhooks.clear()
                    res2_sup = await sess_ctrl.call_tool(
                        "send_human_message",
                        {
                            "chat_id": 102,
                            "text": "override while takeover active",
                            "mark_read": False,
                            "suppress_takeover_cooldown": True,
                        },
                    )
                    assert not res2_sup.is_error
                    assert res2_sup.structured_content["msg_id"] == 406
                    await clock.flush()
                    await dispatcher.wait_for_idle()
                    c102_sup = await store.get_contact(102)
                    assert c102_sup is not None
                    assert c102_sup.last_human_activity_at == takeover_seed_ts
                    assert c102_sup.last_human_message_at == res2_sup.structured_content["timestamp"]
                    assert not any(ev["event"] == "human_takeover" for ev in captured_webhooks)

                    #    4b. suppress_takeover_cooldown=False DOES apply cooldown & emit human_takeover.
                    captured_webhooks.clear()
                    await clock.advance(10.0)
                    res2 = await sess_ctrl.call_tool(
                        "send_human_message",
                        {
                            "chat_id": 102,
                            "text": "follow-up with cooldown",
                            "mark_read": False,
                            "suppress_takeover_cooldown": False,
                        },
                    )
                    assert not res2.is_error
                    assert res2.structured_content["msg_id"] == 407
                    assert res2.structured_content["cancelled_jobs"] == 0
                    await clock.flush()
                    await dispatcher.wait_for_idle()

                    assert adapter.human_active_in_chat_recently(102) is True
                    c102 = await store.get_contact(102)
                    assert c102 is not None
                    assert c102.last_human_activity_at == res2.structured_content["timestamp"]
                    assert c102.last_human_message_at == res2.structured_content["timestamp"]
                    assert [ev["event"] for ev in captured_webhooks if ev["event"] == "human_takeover"] == [
                        "human_takeover"
                    ]
                    assert any(
                        ev["event"] == "daemon_activity" and ev.get("latest_msg_id") == 407
                        for ev in captured_webhooks
                    )

                    # 5. Best-effort webhook failure does not fail send_human_message.
                    fail_webhooks = True
                    captured_webhooks.clear()
                    res3 = await sess_ctrl.call_tool(
                        "send_human_message",
                        {"chat_id": 101, "text": "still succeeds on 503 webhook"},
                    )
                    assert not res3.is_error
                    assert res3.structured_content["msg_id"] == 408
                    await dispatcher.wait_for_idle()
        finally:
            await dispatcher.close()
            await humanizer.close()
            await adapter.close()
            await wh_http.aclose()


@pytest.mark.asyncio
async def test_cli_run_serve_wires_webhook_dispatcher_to_asgi_app(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify cli._run_serve passes webhook_dispatcher into mcp_server.create_asgi_app."""
    session_file = tmp_path / "serve_wire.session"
    session_file.write_bytes(b"session")
    settings = _make_settings(
        tmp_path,
        session_path=session_file,
        db_path=tmp_path / "serve_wire.db",
        webhook_url="https://envoy.example.com/hooks",
        webhook_secret="whsec-cli-wire-secret",
    )
    fake_client = FakeTelethonClient()
    captured_create_kwargs: dict[str, Any] = {}

    class SpyWebhook:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            del args, kwargs

        async def start(self) -> None:
            return None

        async def close(self) -> None:
            return None

    orig_create = create_asgi_app

    def spy_create(*args: Any, **kwargs: Any) -> Any:
        captured_create_kwargs.update(kwargs)
        return orig_create(*args, **kwargs)

    class SpyServer:
        def __init__(self, config: Any) -> None:
            del config

        async def serve(self) -> None:
            return None

    monkeypatch.setattr("tg_cadence.tg_client.TelegramClient", lambda *a, **kw: fake_client)
    monkeypatch.setattr("tg_cadence.cli.WebhookDispatcher", SpyWebhook)
    monkeypatch.setattr("tg_cadence.mcp_server.create_asgi_app", spy_create)
    monkeypatch.setattr("tg_cadence.cli.uvicorn.Server", SpyServer)

    await cli._run_serve(settings, host="127.0.0.1", port=8765)
    assert isinstance(captured_create_kwargs.get("webhook_dispatcher"), SpyWebhook)


async def test_v16_mcp_per_bubble_send_message_and_read_chat_human_takeover_until(
    tmp_path: Path,
) -> None:
    clock = VirtualClock()
    settings = _make_settings(tmp_path)
    assert settings.human_takeover_cooldown_sec == 5

    fake_client = FakeTelethonClient()
    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=int(clock.wall_time()))
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=10,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="first question",
                    timestamp=int(clock.wall_time()) - 10,
                    ingested_at=int(clock.wall_time()) - 10,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=12,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="second question",
                    timestamp=int(clock.wall_time()) - 5,
                    ingested_at=int(clock.wall_time()) - 5,
                ),
            ]
        )
        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=DeterministicRandom(),
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                ro_tok = mint_token(MCP_SECRET, "*", "ro")
                dlg_tok = mint_dialog_token(MCP_SECRET, 101, mode="rw")

                async with app.router.lifespan_context(app):
                    async with (
                        _open_mcp_session(app, "/mcp/ro", ro_tok) as sess_ro,
                        _open_mcp_session(app, "/mcp/dialog", dlg_tok) as sess_dlg,
                    ):
                        # 1. Validation rejections on /mcp/dialog send_message
                        for bad_args in (
                            {"bubbles": []},
                            {"bubbles": [{"text": "   "}]},
                            {"bubbles": [{"text": "ok", "reply_to_msg_id": 0}]},
                            {"bubbles": [{"text": "ok", "reply_to_msg_id": -2}]},
                            {"text": "legacy field rejected"},
                        ):
                            assert (await sess_dlg.call_tool("send_message", bad_args)).is_error

                        # 2. Valid multi-bubble send_message with per-bubble reply_to_msg_id
                        queued = await sess_dlg.call_tool(
                            "send_message",
                            {
                                "bubbles": [
                                    {"text": "ans 1", "reply_to_msg_id": 10},
                                    {"text": "extra note"},
                                    {"text": "ans 2", "reply_to_msg_id": 12},
                                ],
                                "mark_read": False,
                            },
                        )
                        assert not queued.is_error
                        job_id = queued.structured_content["job_id"]

                        # get_job_status & read_chat.active_outbound_job expose structured bubbles without top-level reply_to_msg_id
                        status = await sess_dlg.call_tool("get_job_status", {"job_id": job_id})
                        assert not status.is_error
                        assert "reply_to_msg_id" not in status.structured_content
                        assert status.structured_content["bubbles"] == [
                            {"text": "ans 1", "reply_to_msg_id": 10},
                            {"text": "extra note", "reply_to_msg_id": None},
                            {"text": "ans 2", "reply_to_msg_id": 12},
                        ]

                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_message_calls) == 3
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        assert [c["reply_to"] for c in fake_client.send_message_calls] == [10, None, 12]

                        # 3. human_takeover_until on /mcp/ro and /mcp/dialog read_chat via UpdateDraftMessage
                        r_idle_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_idle_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_idle_ro, r_idle_dlg):
                            assert res.structured_content["human_active_in_chat_recently"] is False
                            assert res.structured_content["human_takeover_until"] is None

                        draft_ts = int(clock.wall_time())
                        await adapter._on_draft_message(
                            types.UpdateDraftMessage(
                                peer=types.PeerUser(101),
                                draft=types.DraftMessage(message="manual draft", date=None),
                            )
                        )
                        r_act_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_act_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_act_ro, r_act_dlg):
                            assert res.structured_content["human_active_in_chat_recently"] is True
                            assert res.structured_content["human_takeover_until"] == draft_ts + 5

                        # Write fails with [human_takeover_active] while fuse is active, then succeeds after 5s
                        blocked = await sess_dlg.call_tool(
                            "send_message", {"bubbles": [{"text": "blocked"}]}
                        )
                        assert blocked.is_error
                        assert "[human_takeover_active]" in blocked.content[0].text

                        await clock.advance(5.0)
                        r_exp_ro = await sess_ro.call_tool("read_chat", {"chat_id": 101})
                        r_exp_dlg = await sess_dlg.call_tool("read_chat", {})
                        for res in (r_exp_ro, r_exp_dlg):
                            assert res.structured_content["human_active_in_chat_recently"] is False
                            assert res.structured_content["human_takeover_until"] is None


async def test_mcp_ro_get_sticker_emoji_context_end_to_end(tmp_path: Path) -> None:
    """Verify /mcp/ro get_sticker_emoji_context: surface isolation, zero MTProto/read receipts, fuses, bounds, and hygiene."""
    settings = _make_settings(
        tmp_path,
        denylisted_chat_ids=[202],
        allowed_chat_ids=[101, 102, 202],
    )

    class _SpyNoIoAdapter:
        owner_user_id = OWNER_ID

        def __getattr__(self, name: str) -> Any:
            raise AssertionError(f"get_sticker_emoji_context must not touch adapter.{name}")

    spy_adapter = _SpyNoIoAdapter()
    now_ts = int(time.time())

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=now_ts)
        await store.upsert_contact(102, display_name="Bob", now=now_ts)
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_cat",
                document_id=777111,
                access_hash=888222,
                file_reference=b"secret-file-ref",
                sticker_set_id=42,
                sticker_set_name="cat_memes_pack",
                sticker_emoji="💀",
                mime_type="application/x-tgsticker",
                animated=True,
                source_chat_id=101,
                source_msg_id=2,
                updated_at=now_ts,
            )
        )
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="deployed straight to prod",
                    timestamp=now_ts - 400,
                    ingested_at=now_ts - 400,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    media_type="sticker",
                    media_meta=MediaMetadata(
                        sticker_id="tg_doc_cat",
                        sticker_set_name="cat_memes_pack",
                        sticker_emoji="💀",
                        sticker_animated=True,
                    ),
                    timestamp=now_ts - 390,
                    ingested_at=now_ts - 390,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="daemon",
                    media_type="sticker",
                    media_meta=MediaMetadata(sticker_id="tg_doc_cat"),
                    timestamp=now_ts - 380,
                    ingested_at=now_ts - 380,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    text="love that ✨",
                    timestamp=now_ts - 200,
                    ingested_at=now_ts - 200,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=5,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    text="really ✨",
                    timestamp=now_ts - 100,
                    ingested_at=now_ts - 100,
                ),
            ]
        )

        app = create_asgi_app(settings, store, adapter=spy_adapter)  # type: ignore[arg-type]
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        scoped_ro = mint_token(MCP_SECRET, [101], "ro")
        dialog_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")

        async with app.router.lifespan_context(app):
            # Omitted from /mcp and /mcp/dialog
            async with _open_mcp_session(app, "/mcp", wild_ro) as sess_ctrl:
                ctrl_tools = {t.name for t in (await sess_ctrl.list_tools()).tools}
                assert "get_sticker_emoji_context" not in ctrl_tools
            async with _open_mcp_session(app, "/mcp/dialog", dialog_rw) as sess_dlg:
                dlg_tools = {t.name for t in (await sess_dlg.list_tools()).tools}
                assert "get_sticker_emoji_context" not in dlg_tools

            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                res = await sess_ro.call_tool("get_sticker_emoji_context", {"chat_id": 101})
                assert not res.is_error
                raw_text = res.content[0].text
                for secret in ("document_id", "access_hash", "file_reference", "secret-file-ref"):
                    assert secret not in raw_text

                payload = res.structured_content
                assert payload["chat_id"] == 101
                assert payload["sample_size_sticker_msgs"] == 1
                assert payload["sample_size_reaction_msgs"] == 0
                assert payload["latest_owner_msg_id"] == 5
                assert payload["reactions"] == []
                assert len(payload["stickers"]) == 1
                assert payload["stickers"][0]["sticker_id"] == "tg_doc_cat"
                assert payload["stickers"][0]["sticker_set_name"] == "cat_memes_pack"
                assert payload["stickers"][0]["animated"] is True
                assert payload["stickers"][0]["owner_send_count"] == 1
                assert payload["stickers"][0]["sample_msg_id"] == 2
                assert [m["msg_id"] for m in payload["stickers"][0]["samples"][0]["messages"]] == [1, 2]

                assert len(payload["emojis"]) == 1
                assert payload["emojis"][0]["emoji"] == "✨"
                assert payload["emojis"][0]["owner_send_count"] == 2

                # Explicit null lookback_days falls back cleanly
                res_null = await sess_ro.call_tool(
                    "get_sticker_emoji_context", {"chat_id": 101, "lookback_days": None}
                )
                assert not res_null.is_error

                # Visibility fuses & validation bounds (including booleans)
                for bad_args in (
                    {"chat_id": 0},
                    {"chat_id": -1},
                    {"chat_id": True},
                    {"chat_id": 202},
                    {"chat_id": 303},
                    {"chat_id": 777000},
                    {"chat_id": OWNER_ID},
                    {"chat_id": 101, "lookback_days": 0},
                    {"chat_id": 101, "lookback_days": 366},
                    {"chat_id": 101, "lookback_days": True},
                    {"chat_id": 101, "max_stickers": 0},
                    {"chat_id": 101, "max_stickers": 51},
                    {"chat_id": 101, "max_stickers": False},
                    {"chat_id": 101, "max_emojis": 0},
                    {"chat_id": 101, "max_emojis": 31},
                    {"chat_id": 101, "max_emojis": True},
                    {"chat_id": 101, "max_reactions": 0},
                    {"chat_id": 101, "max_reactions": 31},
                    {"chat_id": 101, "max_reactions": True},
                    {"chat_id": 101, "max_reactions": False},
                    {"chat_id": 101, "samples_per_item": 0},
                    {"chat_id": 101, "samples_per_item": 11},
                    {"chat_id": 101, "samples_per_item": False},
                    {"chat_id": 101, "context_messages_before": -1},
                    {"chat_id": 101, "context_messages_before": 11},
                    {"chat_id": 101, "context_messages_before": True},
                ):
                    err = await sess_ro.call_tool("get_sticker_emoji_context", bad_args)
                    assert err.is_error, f"Expected error for {bad_args}"

            async with _open_mcp_session(app, "/mcp/ro", scoped_ro) as sess_scoped:
                denied = await sess_scoped.call_tool("get_sticker_emoji_context", {"chat_id": 102})
                assert denied.is_error


async def test_mcp_send_sticker_multi_dialog_ro_and_enforcement(tmp_path: Path) -> None:
    clock = VirtualClock(start_mono=8000.0, start_wall=1_700_050_000.0)
    rng = DeterministicRandom(random_value=0.0)
    settings = _make_settings(tmp_path)
    alice = _make_user(101, first_name="Alice", username="alice_stk")
    bob = _make_user(202, first_name="Bob", username="bob_stk")

    fake_client = FakeTelethonClient(
        me=_make_user(OWNER_ID, first_name="Owner", is_self=True),
        entities={101: alice, 202: bob},
    )

    async with SqliteStore.from_settings(settings) as store:
        now = int(clock.wall_time())
        await store.upsert_contact(101, display_name="Alice", username="alice_stk", now=now)
        await store.upsert_message(
            MessageRecord(
                chat_id=101,
                msg_id=15,
                sender_id=101,
                is_outgoing=False,
                origin="peer",
                text="send a meme",
                timestamp=now - 10,
                ingested_at=now - 10,
            )
        )
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="tg_doc_cat_1",
                document_id=9101,
                access_hash=-777,
                file_reference=b"ref-cat-1",
                sticker_set_id=50,
                sticker_set_name="cat_memes",
                sticker_emoji="💀",
                mime_type="image/webp",
                animated=False,
                source_chat_id=101,
                source_msg_id=15,
                updated_at=now,
            )
        )

        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
                rng=rng,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                wild_rw = mint_token(MCP_SECRET, "*", "rw")
                wild_ctrl = mint_token(MCP_SECRET, "*", "control")
                wild_ro = mint_token(MCP_SECRET, "*", "ro")
                scoped_101_rw = mint_token(MCP_SECRET, [101], "rw")
                dlg_101_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")
                dlg_101_ro = mint_dialog_token(MCP_SECRET, 101, mode="ro")

                async with app.router.lifespan_context(app):
                    # 1. /mcp/dialog send_sticker (no chat_id) -> choosing_sticker telemetry + SendMessageChooseStickerAction, status='sent', surfaced in read_chat.
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_rw) as sess_dlg:
                        res = await sess_dlg.call_tool(
                            "send_sticker",
                            {"sticker_id": "tg_doc_cat_1", "reply_to_msg_id": 15, "mark_read": True},
                        )
                        assert not res.is_error
                        job_id = res.structured_content["job_id"]
                        await clock.advance_until(
                            lambda: humanizer.get_daemon_chat_telemetry(101).motor_phase == "choosing_sticker"
                        )
                        rc_choosing = await sess_dlg.call_tool("read_chat", {})
                        assert rc_choosing.structured_content["motor_phase"] == "choosing_sticker"
                        assert rc_choosing.structured_content["daemon_in_chat"] is True
                        assert rc_choosing.structured_content["daemon_typing"] is False

                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_file_calls) == 1
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        await clock.flush()
                        assert fake_client.typing_calls == [
                            (101, types.SendMessageChooseStickerAction())
                        ]
                        assert fake_client.send_file_calls[0]["chat_id"] == 101
                        assert fake_client.send_file_calls[0]["reply_to"] == 15

                        job_res = await sess_dlg.call_tool("get_job_status", {"job_id": job_id})
                        assert job_res.structured_content["status"] == "sent"
                        assert job_res.structured_content["sent_msg_ids"] == [501]

                        rc = await sess_dlg.call_tool("read_chat", {})
                        sent_msg = rc.structured_content["messages"][-1]
                        assert sent_msg["msg_id"] == 501
                        assert sent_msg["origin"] == "daemon"
                        assert sent_msg["media_type"] == "sticker"
                        assert sent_msg["media_meta"]["sticker_id"] == "tg_doc_cat_1"
                        assert sent_msg["reply_to_msg_id"] == 15

                        # Unknown sticker -> [sticker_not_found] ToolError
                        err_missing = await sess_dlg.call_tool(
                            "send_sticker", {"sticker_id": "tg_doc_missing"}
                        )
                        assert err_missing.is_error
                        assert "[sticker_not_found]" in err_missing.content[0].text

                        # Invalid sticker_id / reply_to_msg_id -> ToolError
                        assert (await sess_dlg.call_tool("send_sticker", {"sticker_id": "   "})).is_error
                        assert (
                            await sess_dlg.call_tool(
                                "send_sticker", {"sticker_id": "tg_doc_cat_1", "reply_to_msg_id": 0}
                            )
                        ).is_error

                    # 2. /mcp with control token also works; missing contact & denylisted chat return bracketed errors.
                    async with _open_mcp_session(app, "/mcp", wild_ctrl) as sess_ctrl:
                        res_ctrl = await sess_ctrl.call_tool(
                            "send_sticker",
                            {"chat_id": 101, "sticker_id": "tg_doc_cat_1", "mark_read": False},
                        )
                        assert not res_ctrl.is_error
                        await clock.advance_until(
                            lambda: (
                                len(fake_client.send_file_calls) == 2
                                and humanizer._chats[101].active_job is None
                            )
                        )
                        err_contact = await sess_ctrl.call_tool(
                            "send_sticker", {"chat_id": 202, "sticker_id": "tg_doc_cat_1"}
                        )
                        assert err_contact.is_error
                        assert "[contact_not_found]" in err_contact.content[0].text
                        assert (
                            await sess_ctrl.call_tool(
                                "send_sticker", {"chat_id": 777000, "sticker_id": "tg_doc_cat_1"}
                            )
                        ).is_error

                    # 3. Authorization & surface isolation:
                    # - ro tokens rejected on /mcp and /mcp/dialog
                    # - scoped rw token rejected on out-of-scope chat_id=202
                    # - /mcp/ro strictly omits send_sticker
                    async with _open_mcp_session(app, "/mcp", wild_ro) as sess_ro:
                        assert (
                            await sess_ro.call_tool(
                                "send_sticker", {"chat_id": 101, "sticker_id": "tg_doc_cat_1"}
                            )
                        ).is_error
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_101_ro) as sess_dlg_ro:
                        assert (
                            await sess_dlg_ro.call_tool(
                                "send_sticker", {"sticker_id": "tg_doc_cat_1"}
                            )
                        ).is_error
                    async with _open_mcp_session(app, "/mcp", scoped_101_rw) as sess_scoped:
                        assert (
                            await sess_scoped.call_tool(
                                "send_sticker", {"chat_id": 202, "sticker_id": "tg_doc_cat_1"}
                            )
                        ).is_error
                    async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro_surface:
                        ro_tools = {t.name for t in (await sess_ro_surface.list_tools()).tools}
                        assert "send_sticker" not in ro_tools

                    # 4. READ_ONLY_MODE surfaces [read_only_mode]
                    humanizer.settings = humanizer.settings.model_copy(update={"read_only_mode": True})
                    async with _open_mcp_session(app, "/mcp", wild_rw) as sess_rw:
                        ro_err = await sess_rw.call_tool(
                            "send_sticker", {"chat_id": 101, "sticker_id": "tg_doc_cat_1"}
                        )
                        assert ro_err.is_error
                        assert "[read_only_mode]" in ro_err.content[0].text


async def test_mcp_ro_v19_reaction_pragmatics_and_style_profile(tmp_path: Path) -> None:
    """Verify /mcp/ro v1.9 get_sticker_emoji_context reactions[] and get_style_profile kind='reaction'."""
    settings = _make_settings(tmp_path)
    now_ts = int(time.time())

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=now_ts)
        await store.upsert_contact(102, display_name="Bob", now=now_ts)

        # Chat 101: 3 base text turns + reaction-only turns + daemon send_reaction exclusion ('sent' + 'completed')
        await store.upsert_messages(
            [
                MessageRecord(chat_id=101, msg_id=1, sender_id=101, is_outgoing=False, origin="peer", text="hey", timestamp=now_ts - 10_000, ingested_at=now_ts - 10_000),
                MessageRecord(chat_id=101, msg_id=2, sender_id=OWNER_ID, is_outgoing=True, origin="human", text="hi there", timestamp=now_ts - 9_990, ingested_at=now_ts - 9_990),
                MessageRecord(chat_id=101, msg_id=3, sender_id=101, is_outgoing=False, origin="peer", text="free?", timestamp=now_ts - 8_000, ingested_at=now_ts - 8_000),
                MessageRecord(chat_id=101, msg_id=4, sender_id=OWNER_ID, is_outgoing=True, origin="human", text="yep", timestamp=now_ts - 7_990, ingested_at=now_ts - 7_990),
                MessageRecord(chat_id=101, msg_id=5, sender_id=101, is_outgoing=False, origin="peer", text="cool", timestamp=now_ts - 6_000, ingested_at=now_ts - 6_000),
                MessageRecord(chat_id=101, msg_id=6, sender_id=OWNER_ID, is_outgoing=True, origin="human", text="on my way", timestamp=now_ts - 5_990, ingested_at=now_ts - 5_990),
                # Reaction-only peer burst (msg 7 + msg 8 with authentic 🔥)
                MessageRecord(chat_id=101, msg_id=7, sender_id=101, is_outgoing=False, origin="peer", text="guess what", timestamp=now_ts - 2_000, ingested_at=now_ts - 2_000),
                MessageRecord(
                    chat_id=101,
                    msg_id=8,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="booked ramen for 8pm",
                    timestamp=now_ts - 1_990,
                    reactions=[MessageReaction(emoji="🔥", count=1, chosen=True)],
                    ingested_at=now_ts - 1_990,
                ),
                # Daemon 'sent' reaction on msg 9 -> must be excluded from both endpoints
                MessageRecord(
                    chat_id=101,
                    msg_id=9,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="daemon reacted only",
                    timestamp=now_ts - 500,
                    reactions=[MessageReaction(emoji="🚀", count=1, chosen=True)],
                    ingested_at=now_ts - 500,
                ),
                # Chat 102: reaction-only chat (zero owner messages!)
                MessageRecord(chat_id=102, msg_id=1, sender_id=102, is_outgoing=False, origin="peer", text="before", timestamp=now_ts - 300, ingested_at=now_ts - 300),
                MessageRecord(
                    chat_id=102,
                    msg_id=2,
                    sender_id=102,
                    is_outgoing=False,
                    origin="peer",
                    text="only reaction here",
                    timestamp=now_ts - 290,
                    reactions=[MessageReaction(emoji="❤️", count=1, chosen=True)],
                    ingested_at=now_ts - 290,
                ),
            ]
        )
        await store.connection.execute(
            """
            INSERT INTO outbound_jobs (
                job_id, chat_id, job_type, payload_json, status, sent_msg_ids_json, created_at, updated_at
            ) VALUES (?, ?, 'send_reaction', ?, 'sent', '[]', ?, ?)
            """,
            ("mcp-rxn-sent", 101, json.dumps({"msg_id": 9, "emoji": "🚀"}), now_ts - 500, now_ts - 500),
        )
        await store.connection.commit()

        app = create_asgi_app(settings, store)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")

        async with app.router.lifespan_context(app):
            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess_ro:
                # 1. get_sticker_emoji_context on chat 101
                ctx_101 = await sess_ro.call_tool(
                    "get_sticker_emoji_context",
                    {"chat_id": 101, "max_reactions": 5, "context_messages_before": 1},
                )
                assert not ctx_101.is_error
                p101 = ctx_101.structured_content
                assert p101["sample_size_reaction_msgs"] == 1
                assert len(p101["reactions"]) == 1
                assert p101["reactions"][0]["emoji"] == "🔥"
                assert p101["reactions"][0]["owner_reaction_count"] == 1
                assert [m["msg_id"] for m in p101["reactions"][0]["samples"][0]["messages"]] == [7, 8]
                assert p101["reactions"][0]["samples"][0]["messages"][-1]["reactions"] == [
                    {"emoji": "🔥", "count": 1, "chosen": True}
                ]

                # 2. get_sticker_emoji_context on reaction-only chat 102
                ctx_102 = await sess_ro.call_tool(
                    "get_sticker_emoji_context",
                    {"chat_id": 102, "max_reactions": 10},
                )
                assert not ctx_102.is_error
                p102 = ctx_102.structured_content
                assert p102["sample_size_sticker_msgs"] == 0
                assert p102["sample_size_reaction_msgs"] == 1
                assert p102["latest_owner_msg_id"] is None
                assert [r["emoji"] for r in p102["reactions"]] == ["❤️"]

                # 3. get_style_profile on chat 101 includes kind='reaction' and excludes daemon 'sent' 🚀
                sp_101 = await sess_ro.call_tool(
                    "get_style_profile",
                    {"chat_id": 101, "max_exchange_turns": 1},
                )
                assert not sp_101.is_error
                sp_result = sp_101.structured_content["result"]
                rxn_cands = [c for c in sp_result["candidates"] if c["kind"] == "reaction"]
                assert len(rxn_cands) == 1
                assert [m["msg_id"] for m in rxn_cands[0]["messages"]] == [7, 8]
                assert rxn_cands[0]["messages"][-1]["reactions"] == [
                    {"emoji": "🔥", "count": 1, "chosen": True}
                ]
                assert "🚀" not in sp_result["top_reactions"]
                assert sp_result["metrics"]["reaction_rate"] == pytest.approx(1 / 6, abs=1e-4)

                # 4. get_style_profile on reaction-only chat 102 stays null (cold start)
                sp_102 = await sess_ro.call_tool("get_style_profile", {"chat_id": 102})
                assert not sp_102.is_error
                assert sp_102.structured_content == {"result": None}


@pytest.mark.asyncio
async def test_mcp_dialog_v111_reading_pause_and_media_ingestion_speed(tmp_path: Path) -> None:
    """Verify /mcp/dialog v1.11 validation & forwarding for reading_pause_sec and media_ingestion_speed."""
    clock = VirtualClock()
    settings = _make_settings(tmp_path)
    fake_client = FakeTelethonClient()

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", read_inbox_max_id=0, now=1000)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=2.0),
                    timestamp=1000,
                    ingested_at=1000,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="hi",
                    timestamp=1001,
                    ingested_at=1001,
                ),
            ]
        )
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="stk_v111",
                document_id=777,
                access_hash=-777,
                file_reference=b"ref",
                updated_at=1000,
            )
        )
        async with TelegramAdapter(
            settings,
            store,
            client=fake_client,
            sleep_fn=clock.sleep,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            async with Humanizer(
                settings,
                store,
                adapter,
                sleep_fn=clock.sleep,
                monotonic_fn=clock.monotonic,
                wall_time_fn=clock.wall_time,
            ) as humanizer:
                app = create_asgi_app(settings, store, adapter=adapter, humanizer=humanizer)
                dlg_rw = mint_dialog_token(MCP_SECRET, 101, "rw")

                async with app.router.lifespan_context(app):
                    async with _open_mcp_session(app, "/mcp/dialog", dlg_rw) as sess:
                        # 1. Invalid reading_pause_sec values are rejected as MCP tool errors (and NaN/inf at schema level).
                        pause_adapter = TypeAdapter(NonNegativeFiniteFloat)
                        for bad_py in (-0.5, float("nan"), float("inf"), float("-inf"), True):
                            with pytest.raises(ValidationError):
                                pause_adapter.validate_python(bad_py)
                        for bad_pause in (-0.5, "nan", "inf", True):
                            for tool_name, base_args in (
                                ("send_message", {"bubbles": [{"text": "yo"}]}),
                                ("send_reaction", {"msg_id": 2, "emoji": "👍"}),
                                ("send_sticker", {"sticker_id": "stk_v111"}),
                            ):
                                err = await sess.call_tool(
                                    tool_name, {**base_args, "reading_pause_sec": bad_pause}
                                )
                                assert err.is_error

                        # 2. Invalid media_ingestion_speed values are rejected as MCP tool errors (and NaN/inf at schema level).
                        speed_adapter = TypeAdapter(PositiveFiniteFloat)
                        for bad_py in (0.0, -1.5, float("nan"), float("inf"), float("-inf"), True):
                            with pytest.raises(ValidationError):
                                speed_adapter.validate_python(bad_py)
                        for bad_speed in (0.0, -1.5, "nan", "inf", True):
                            for tool_name, base_args in (
                                ("mark_as_read", {"up_to_msg_id": 2}),
                                ("send_message", {"bubbles": [{"text": "yo"}]}),
                                ("send_reaction", {"msg_id": 2, "emoji": "👍"}),
                                ("send_sticker", {"sticker_id": "stk_v111"}),
                            ):
                                err = await sess.call_tool(
                                    tool_name, {**base_args, "media_ingestion_speed": bad_speed}
                                )
                                assert err.is_error

                        # 3. Valid mark_as_read with media_ingestion_speed triggers async ReadMessageContentsRequest while held open.
                        res_read = await sess.call_tool(
                            "mark_as_read",
                            {
                                "up_to_msg_id": 2,
                                "hold_in_chat_sec": 10.0,
                                "media_ingestion_speed": 2.0,
                            },
                        )
                        assert not res_read.is_error
                        await clock.advance_until(
                            lambda: len(fake_client.read_contents_calls) == 1, max_time=5.0
                        )
                        assert fake_client.read_contents_calls == [[1]]

                        # 4. Valid send_message, send_reaction, send_sticker with reading_pause_sec=0.0 & media_ingestion_speed=1.5 succeed.
                        res_msg = await sess.call_tool(
                            "send_message",
                            {
                                "bubbles": [{"text": "ok"}],
                                "mark_read": False,
                                "reading_pause_sec": 0.0,
                                "media_ingestion_speed": 1.5,
                            },
                        )
                        assert not res_msg.is_error
                        res_rxn = await sess.call_tool(
                            "send_reaction",
                            {
                                "msg_id": 2,
                                "emoji": "🔥",
                                "mark_read": False,
                                "reading_pause_sec": 0.0,
                                "media_ingestion_speed": 1.5,
                            },
                        )
                        assert not res_rxn.is_error
                        res_stk = await sess.call_tool(
                            "send_sticker",
                            {
                                "sticker_id": "stk_v111",
                                "mark_read": False,
                                "reading_pause_sec": 0.0,
                                "media_ingestion_speed": 1.5,
                            },
                        )
                        assert not res_stk.is_error
                        await clock.advance_until(
                            lambda: len(fake_client.send_message_calls) == 1
                            and len(fake_client.reaction_calls) == 1
                            and len(fake_client.send_file_calls) == 1,
                            max_time=10.0,
                        )


@pytest.mark.asyncio
async def test_mcp_ro_get_pacing_history_v111_media_fields(tmp_path: Path) -> None:
    """Verify /mcp/ro get_pacing_history emits privacy-safe media_type & media_duration_sec without raw media_meta."""
    settings = _make_settings(tmp_path)
    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=1000)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=42.0, file_name="private_note.ogg"),
                    timestamp=1010,
                    ingested_at=1010,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=OWNER_ID,
                    is_outgoing=True,
                    origin="human",
                    text="heard it!",
                    timestamp=1020,
                    ingested_at=1020,
                ),
            ]
        )
        app = create_asgi_app(settings, store)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        async with app.router.lifespan_context(app):
            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess:
                res = await sess.call_tool("get_pacing_history", {"chat_ids": [101]})
                assert not res.is_error
                raw = res.content[0].text
                assert "private_note.ogg" not in raw
                assert "heard it!" not in raw
                msgs = res.structured_content["chats"][0]["messages"]
                assert [(m["msg_id"], m["media_type"], m["media_duration_sec"]) for m in msgs] == [
                    (1, "voice", 42.0),
                    (2, None, None),
                ]
