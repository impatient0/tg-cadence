"""Deterministic unit and ASGI tests for on-demand media download, cache, HTTP routes, and MCP tool."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import stat
from collections.abc import AsyncIterator
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import httpx2
import pytest
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client
from mcp.types import AudioContent, BlobResourceContents, EmbeddedResource, ImageContent, TextContent
from pydantic import ValidationError
from telethon import errors, events
from telethon.tl import types

from tg_cadence.auth import mint_dialog_token, mint_token
from tg_cadence.config import Settings, load_settings
from tg_cadence.db import SqliteStore
from tg_cadence.mcp_server import create_asgi_app
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    DownloadedMedia,
    MediaDownloadError,
    MediaMetadata,
    MessageRecord,
    StickerRecord,
)
from tg_cadence.tg_client import TelegramAdapter

MCP_SECRET = "m" * 32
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

    def advance(self, seconds: float) -> None:
        self.mono += seconds
        self.wall += seconds


def _make_user(
    user_id: int,
    *,
    first_name: str = "User",
    username: str | None = None,
    is_self: bool = False,
    bot: bool = False,
) -> types.User:
    return types.User(
        id=user_id,
        first_name=first_name,
        username=username,
        is_self=is_self,
        bot=bot,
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


def _make_photo_message(
    chat_id: int,
    msg_id: int,
    *,
    size: int = 128,
    ts: int = 1_700_000_100,
    with_sizes: bool = True,
) -> types.Message:
    sizes = (
        [
            types.PhotoSize(type="m", w=320, h=240, size=size),
        ]
        if with_sizes
        else []
    )
    return types.Message(
        id=msg_id,
        peer_id=types.PeerUser(chat_id),
        date=datetime.fromtimestamp(ts, tz=timezone.utc),
        message="look",
        out=False,
        media=types.MessageMediaPhoto(
            photo=types.Photo(
                id=10_000 + msg_id,
                access_hash=1,
                file_reference=b"ref",
                date=datetime.fromtimestamp(ts, tz=timezone.utc),
                sizes=sizes,
                dc_id=1,
            )
        ),
    )


def _make_document_message(
    chat_id: int,
    msg_id: int,
    *,
    mime_type: str,
    size: int,
    attributes: list[Any],
    thumbs: list[Any] | None = None,
    video_thumbs: list[Any] | None = None,
    ts: int = 1_700_000_100,
) -> types.Message:
    return types.Message(
        id=msg_id,
        peer_id=types.PeerUser(chat_id),
        date=datetime.fromtimestamp(ts, tz=timezone.utc),
        message="",
        out=False,
        media=types.MessageMediaDocument(
            document=types.Document(
                id=20_000 + msg_id,
                access_hash=2,
                file_reference=b"docref",
                date=datetime.fromtimestamp(ts, tz=timezone.utc),
                mime_type=mime_type,
                size=size,
                dc_id=1,
                attributes=attributes,
                thumbs=thumbs,
                video_thumbs=video_thumbs,
            )
        ),
    )


class FakeMediaClient:
    """In-memory Telethon stub supporting get_messages(ids=...) and download_media(..., thumb=...)."""

    def __init__(
        self,
        *,
        me: types.User | None = None,
        entities: dict[int, Any] | None = None,
    ) -> None:
        self.me = me or _make_user(OWNER_ID, first_name="Owner", is_self=True)
        self.entities: dict[int, Any] = dict(entities or {})
        self.messages: dict[tuple[int, int], Any] = {}
        self.full_blobs: dict[tuple[int, int], bytes] = {}
        self.thumb_blobs: dict[tuple[int, int], bytes] = {}
        self.download_exceptions: dict[tuple[int, int], Exception] = {}
        self.get_messages_calls: list[dict[str, Any]] = []
        self.download_media_calls: list[dict[str, Any]] = []
        self.send_read_acknowledge_calls: list[Any] = []
        self.handlers: list[tuple[Any, Any]] = []
        self.active_downloads = 0
        self.max_concurrent_downloads = 0
        self.download_gate: asyncio.Event | None = None
        self.download_started_event: asyncio.Event | None = None
        self.expected_parallel_starts: int = 0
        self._started_count = 0

    async def connect(self) -> None:
        return None

    async def disconnect(self) -> None:
        return None

    async def is_user_authorized(self) -> bool:
        return True

    async def get_me(self) -> types.User:
        return self.me

    async def get_entity(self, target: Any) -> Any:
        if isinstance(target, int) and target in self.entities:
            return self.entities[target]
        raise ValueError(f"Unknown entity {target}")

    def add_event_handler(self, callback: Any, event: Any = None) -> None:
        self.handlers.append((callback, event))

    def remove_event_handler(self, callback: Any, event: Any = None) -> int:
        self.handlers = [(cb, ev) for cb, ev in self.handlers if cb != callback or ev != event]
        return 1

    async def emit(self, builder_type: type[Any], payload: Any) -> None:
        for cb, builder in list(self.handlers):
            if type(builder) is builder_type:
                await cb(payload)

    async def send_read_acknowledge(self, *args: Any, **kwargs: Any) -> None:
        self.send_read_acknowledge_calls.append((args, kwargs))
        raise AssertionError("send_read_acknowledge must NEVER be called during media download")

    async def get_messages(
        self,
        entity: Any,
        limit: int = 30,
        *,
        ids: int | None = None,
        offset_id: int = 0,
        add_offset: int = 0,
    ) -> Any:
        chat_id = entity if isinstance(entity, int) else entity.id
        self.get_messages_calls.append({"chat_id": chat_id, "ids": ids, "limit": limit})
        if ids is not None:
            return self.messages.get((chat_id, ids))
        return []

    async def download_media(
        self,
        message: Any,
        file: Any = None,
        *,
        thumb: Any = None,
        progress_callback: Any = None,
    ) -> bytes | None:
        chat_id = getattr(getattr(message, "peer_id", None), "user_id", 0)
        msg_id = getattr(message, "id", 0)
        key = (chat_id, msg_id)
        self.download_media_calls.append(
            {"chat_id": chat_id, "msg_id": msg_id, "file": file, "thumb": thumb}
        )

        self.active_downloads += 1
        self.max_concurrent_downloads = max(self.max_concurrent_downloads, self.active_downloads)
        try:
            self._started_count += 1
            if (
                self.download_started_event is not None
                and self._started_count >= self.expected_parallel_starts
            ):
                self.download_started_event.set()
            if self.download_gate is not None:
                await self.download_gate.wait()

            if key in self.download_exceptions:
                raise self.download_exceptions[key]

            if thumb is not None:
                blob = self.thumb_blobs.get(key)
            else:
                blob = self.full_blobs.get(key)
            if blob is None:
                return None
            if progress_callback is not None:
                chunk_size = max(1, len(blob) // 2)
                progress_callback(min(chunk_size, len(blob)), len(blob))
                progress_callback(len(blob), len(blob))
            return blob
        finally:
            self.active_downloads -= 1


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


def test_media_settings_defaults_and_validation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("MEDIA_CACHE_DIR", "")
    settings = load_settings(env_file=None, db_path=tmp_path / "messages.db")

    assert settings.media_max_bytes == 20 * 1024 * 1024
    assert settings.media_mcp_max_bytes == 4 * 1024 * 1024
    assert settings.media_download_concurrency == 2
    assert settings.media_cache_dir is None
    assert settings.resolved_media_cache_dir() == tmp_path / "media_cache"
    assert settings.media_cache_ttl_sec == 900
    assert settings.media_cache_max_bytes == 100 * 1024 * 1024

    with pytest.raises(ValidationError, match="media_mcp_max_bytes must be <= media_max_bytes"):
        Settings(_env_file=None, media_max_bytes=1024, media_mcp_max_bytes=2048)

    for field in (
        "media_max_bytes",
        "media_mcp_max_bytes",
        "media_download_concurrency",
        "media_cache_ttl_sec",
        "media_cache_max_bytes",
    ):
        with pytest.raises(ValidationError, match="not a boolean"):
            Settings(_env_file=None, **{field: True})

    for field in ("media_max_bytes", "media_mcp_max_bytes", "media_download_concurrency"):
        with pytest.raises(ValidationError):
            Settings(_env_file=None, **{field: 0})
        with pytest.raises(ValidationError):
            Settings(_env_file=None, **{field: -1})

    for field in ("media_cache_ttl_sec", "media_cache_max_bytes"):
        zero_ok = Settings(_env_file=None, **{field: 0})
        assert getattr(zero_ok, field) == 0
        with pytest.raises(ValidationError):
            Settings(_env_file=None, **{field: -1})


async def test_download_message_media_variants_errors_and_permissions(tmp_path: Path) -> None:
    clock = FakeClock()
    settings = _make_settings(tmp_path, media_max_bytes=5000, media_mcp_max_bytes=2000)
    client = FakeMediaClient(
        entities={
            101: _make_user(101, first_name="Alice"),
            888: _make_user(888, first_name="Bot", bot=True),
        }
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="photo",
                    media_type="photo",
                    media_meta=MediaMetadata(size_bytes=128),
                    timestamp=100,
                    ingested_at=100,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=5, mime_type="audio/ogg", size_bytes=200),
                    timestamp=101,
                    ingested_at=101,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="document",
                    media_meta=MediaMetadata(
                        file_name="spec.pdf", mime_type="application/pdf", size_bytes=300
                    ),
                    timestamp=102,
                    ingested_at=102,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="video",
                    media_meta=MediaMetadata(
                        file_name="big.mp4", mime_type="video/mp4", size_bytes=50_000_000
                    ),
                    timestamp=103,
                    ingested_at=103,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=5,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="document",
                    media_meta=MediaMetadata(file_name="unknown_size.bin", size_bytes=None),
                    timestamp=104,
                    ingested_at=104,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=6,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="just text",
                    media_type=None,
                    timestamp=105,
                    ingested_at=105,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=7,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="poll",
                    timestamp=106,
                    ingested_at=106,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=8,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="location",
                    timestamp=107,
                    ingested_at=107,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=9,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    media_meta=MediaMetadata(size_bytes=50),
                    timestamp=108,
                    ingested_at=108,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=10,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="sticker",
                    media_meta=MediaMetadata(mime_type="application/x-tgsticker", size_bytes=120),
                    timestamp=109,
                    ingested_at=109,
                ),
            ]
        )

        client.messages[(101, 1)] = _make_photo_message(101, 1, size=128)
        client.full_blobs[(101, 1)] = b"jpeg-photo-bytes"

        client.messages[(101, 2)] = _make_document_message(
            101,
            2,
            mime_type="audio/ogg",
            size=200,
            attributes=[types.DocumentAttributeAudio(duration=5, voice=True)],
        )
        client.full_blobs[(101, 2)] = b"ogg-voice-bytes"

        client.messages[(101, 3)] = _make_document_message(
            101,
            3,
            mime_type="application/pdf",
            size=300,
            attributes=[types.DocumentAttributeFilename(file_name="spec.pdf")],
        )
        client.full_blobs[(101, 3)] = b"%PDF-1.7-bytes"

        client.messages[(101, 4)] = _make_document_message(
            101,
            4,
            mime_type="video/mp4",
            size=50_000_000,
            attributes=[types.DocumentAttributeVideo(duration=12, w=1280, h=720)],
            thumbs=[types.PhotoSize(type="m", w=320, h=180, size=600)],
        )
        client.full_blobs[(101, 4)] = b"x" * 6000
        client.thumb_blobs[(101, 4)] = b"thumb-jpeg-bytes"

        client.messages[(101, 5)] = _make_document_message(
            101,
            5,
            mime_type="application/octet-stream",
            size=100,  # Inaccurate metadata; actual stream is 6000 bytes
            attributes=[types.DocumentAttributeFilename(file_name="unknown_size.bin")],
        )
        client.full_blobs[(101, 5)] = b"y" * 6000

        # Message 9 exists in SQLite but missing on Telegram -> media_unavailable
        client.messages[(101, 9)] = None

        # Message 10 is an animated sticker with only PhotoPathSize (no raster thumb)
        client.messages[(101, 10)] = _make_document_message(
            101,
            10,
            mime_type="application/x-tgsticker",
            size=120,
            attributes=[types.DocumentAttributeSticker(alt="😎", stickerset=types.InputStickerSetEmpty())],
            thumbs=[types.PhotoPathSize(type="j", bytes=b"\x01\x02")],
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            # 1. Photo
            photo = await adapter.download_message_media(101, 1)
            assert isinstance(photo, DownloadedMedia)
            assert photo.mime_type == "image/jpeg"
            assert photo.media_type == "photo"
            assert photo.is_thumb is False
            assert photo.data == b"jpeg-photo-bytes"

            # Verify cache directory 0o700 and file 0o600 permissions
            cache_dir = settings.resolved_media_cache_dir()
            assert stat.S_IMODE(cache_dir.stat().st_mode) == 0o700
            for path in cache_dir.iterdir():
                assert stat.S_IMODE(path.stat().st_mode) == 0o600

            # 2. Voice
            voice = await adapter.download_message_media(101, 2)
            assert voice.mime_type == "audio/ogg"
            assert voice.media_type == "voice"
            assert voice.data == b"ogg-voice-bytes"

            # 3. Document
            doc = await adapter.download_message_media(101, 3)
            assert doc.mime_type == "application/pdf"
            assert doc.file_name == "spec.pdf"
            assert doc.data == b"%PDF-1.7-bytes"

            # 4. Oversized video fails pre-download when thumb_only=False (no download_media call)
            dl_calls_before = len(client.download_media_calls)
            with pytest.raises(MediaDownloadError) as exc_big:
                await adapter.download_message_media(101, 4)
            assert exc_big.value.reason == "media_too_large"
            assert len(client.download_media_calls) == dl_calls_before

            # 4b. Oversized video succeeds with thumb_only=True using thumb=-1
            thumb = await adapter.download_message_media(101, 4, thumb_only=True)
            assert thumb.is_thumb is True
            assert thumb.mime_type == "image/jpeg"
            assert thumb.file_name is None
            assert thumb.data == b"thumb-jpeg-bytes"
            assert client.download_media_calls[-1]["thumb"] == -1

            # 4c. Thumbnail itself exceeding caller max_bytes still fails with media_too_large
            with pytest.raises(MediaDownloadError) as exc_thumb_big:
                await adapter.download_message_media(
                    101, 4, max_bytes=len(b"thumb-jpeg-bytes") - 1, thumb_only=True
                )
            assert exc_thumb_big.value.reason == "media_too_large"

            # 5. Post-download / progress-guard size cap enforcement when metadata is inaccurate
            with pytest.raises(MediaDownloadError) as exc_post:
                await adapter.download_message_media(101, 5)
            assert exc_post.value.reason == "media_too_large"

            # 6. No media / unsupported / not found / deleted / unavailable / denylisted
            with pytest.raises(MediaDownloadError) as exc_no_media:
                await adapter.download_message_media(101, 6)
            assert exc_no_media.value.reason == "no_media"

            for bad_msg_id in (7, 8):
                with pytest.raises(MediaDownloadError) as exc_unsupp:
                    await adapter.download_message_media(101, bad_msg_id)
                assert exc_unsupp.value.reason == "media_type_unsupported"

            with pytest.raises(MediaDownloadError) as exc_no_thumb:
                await adapter.download_message_media(101, 10, thumb_only=True)
            assert exc_no_thumb.value.reason == "media_type_unsupported"

            with pytest.raises(MediaDownloadError) as exc_missing:
                await adapter.download_message_media(101, 999)
            assert exc_missing.value.reason == "message_not_found"

            with pytest.raises(MediaDownloadError) as exc_unavail:
                await adapter.download_message_media(101, 9)
            assert exc_unavail.value.reason == "media_unavailable"

            # Soft-deleting msg 1 evicts its cached blob and rejects subsequent reads
            assert (cache_dir / "101_1_full.bin").is_file()
            await store.mark_messages_deleted([1], chat_id=101, deleted_at=200)
            with pytest.raises(MediaDownloadError) as exc_del:
                await adapter.download_message_media(101, 1)
            assert exc_del.value.reason == "message_deleted"
            assert not (cache_dir / "101_1_full.bin").exists()
            assert not (cache_dir / "101_1_full.json").exists()

            # Denylisted chats: 777000, 42777, owner Saved Messages, <= 0, non-allowlisted bot
            for denied_id in (*sorted(IMMUTABLE_DENYLIST_CHAT_IDS), OWNER_ID, 0, -50, 888):
                with pytest.raises(MediaDownloadError) as exc_deny:
                    await adapter.download_message_media(denied_id, 1)
                assert exc_deny.value.reason == "denylisted_chat"

            # Live FileReferenceExpiredError maps to media_unavailable
            client.messages[(101, 11)] = _make_photo_message(101, 11, size=50)
            await store.upsert_messages(
                [
                    MessageRecord(
                        chat_id=101,
                        msg_id=11,
                        sender_id=101,
                        is_outgoing=False,
                        origin="peer",
                        media_type="photo",
                        timestamp=110,
                        ingested_at=110,
                    )
                ]
            )
            client.download_exceptions[(101, 11)] = errors.FileReferenceExpiredError(request=None)
            with pytest.raises(MediaDownloadError) as exc_ref:
                await adapter.download_message_media(101, 11)
            assert exc_ref.value.reason == "media_unavailable"

            assert client.send_read_acknowledge_calls == []


async def test_media_cache_ttl_eviction_and_concurrency_semaphore(tmp_path: Path) -> None:
    clock = FakeClock()
    settings = _make_settings(
        tmp_path,
        media_max_bytes=100,
        media_mcp_max_bytes=50,
        media_download_concurrency=2,
        media_cache_ttl_sec=60,
        media_cache_max_bytes=12,
    )
    client = FakeMediaClient(entities={101: _make_user(101, first_name="Alice")})

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        records = []
        for mid in range(1, 5):
            records.append(
                MessageRecord(
                    chat_id=101,
                    msg_id=mid,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    timestamp=100 + mid,
                    ingested_at=100 + mid,
                )
            )
            client.messages[(101, mid)] = _make_photo_message(101, mid, size=5)
            client.full_blobs[(101, mid)] = f"img-{mid}".encode("ascii")  # 5 bytes each
        await store.upsert_messages(records)

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            # Concurrency semaphore: 4 simultaneous downloads should never exceed concurrency=2
            client.download_gate = asyncio.Event()
            client.download_started_event = asyncio.Event()
            client.expected_parallel_starts = 2

            tasks = [asyncio.create_task(adapter.download_message_media(101, mid)) for mid in (1, 2, 3, 4)]
            await client.download_started_event.wait()
            await asyncio.sleep(0)
            assert client.max_concurrent_downloads == 2
            client.download_gate.set()
            await asyncio.gather(*tasks)
            assert client.max_concurrent_downloads == 2
            client.download_gate = None

            # Reset and verify cache eviction (max_bytes=12 holds at most two 5-byte blobs)
            cache_dir = settings.resolved_media_cache_dir()
            for p in cache_dir.iterdir():
                p.unlink()
            calls_before = len(client.download_media_calls)

            await adapter.download_message_media(101, 1)  # t=1000
            clock.advance(1.0)
            await adapter.download_message_media(101, 2)  # t=1001
            assert len(client.download_media_calls) == calls_before + 2

            # Cache hit for 1
            hit = await adapter.download_message_media(101, 1)
            assert hit.data == b"img-1"
            assert len(client.download_media_calls) == calls_before + 2

            # Adding 3 (5 bytes) must evict oldest (1) to stay <= 12 bytes
            clock.advance(1.0)
            await adapter.download_message_media(101, 3)  # t=1002
            assert not (cache_dir / "101_1_full.bin").exists()
            assert (cache_dir / "101_2_full.bin").is_file()
            assert (cache_dir / "101_3_full.bin").is_file()

            # Advancing clock past TTL expires cached 2 and triggers fresh download
            clock.advance(60.0)
            await adapter.download_message_media(101, 2)
            assert len(client.download_media_calls) == calls_before + 4


async def test_media_cache_disabled_and_oversized_entry_not_cached(tmp_path: Path) -> None:
    clock = FakeClock()
    # 1. Payload > media_cache_max_bytes (but <= media_max_bytes) is returned without caching
    settings = _make_settings(
        tmp_path,
        media_max_bytes=100,
        media_mcp_max_bytes=100,
        media_cache_ttl_sec=600,
        media_cache_max_bytes=10,
    )
    client = FakeMediaClient(entities={101: _make_user(101, first_name="Alice")})
    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    timestamp=100,
                    ingested_at=100,
                )
            ]
        )
        client.messages[(101, 1)] = _make_photo_message(101, 1, size=20)
        client.full_blobs[(101, 1)] = b"x" * 20

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            res = await adapter.download_message_media(101, 1)
            assert res.size_bytes == 20
            cache_dir = settings.resolved_media_cache_dir()
            assert not (cache_dir / "101_1_full.bin").exists()

    # 2. media_cache_ttl_sec == 0 disables cache completely
    disabled_dir = tmp_path / "disabled_cache"
    disabled_settings = _make_settings(
        tmp_path,
        db_path=tmp_path / "messages2.db",
        media_cache_dir=disabled_dir,
        media_cache_ttl_sec=0,
    )
    async with SqliteStore.from_settings(disabled_settings) as store2:
        await store2.upsert_contact(101, display_name="Alice", now=100)
        await store2.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    timestamp=100,
                    ingested_at=100,
                )
            ]
        )
        async with TelegramAdapter(
            disabled_settings,
            store2,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter2:
            await adapter2.download_message_media(101, 1)
            await adapter2.download_message_media(101, 1)
            assert not disabled_dir.exists()


async def test_media_cache_oversize_for_mcp_and_deletion_event_eviction(tmp_path: Path) -> None:
    clock = FakeClock()
    settings = _make_settings(
        tmp_path,
        media_max_bytes=200,
        media_mcp_max_bytes=50,
        media_cache_ttl_sec=600,
        media_cache_max_bytes=1000,
    )
    client = FakeMediaClient(entities={101: _make_user(101, first_name="Alice")})

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=10,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="document",
                    media_meta=MediaMetadata(file_name="medium.bin", mime_type="application/octet-stream"),
                    timestamp=100,
                    ingested_at=100,
                )
            ]
        )
        client.messages[(101, 10)] = _make_document_message(
            101,
            10,
            mime_type="application/octet-stream",
            size=100,
            attributes=[types.DocumentAttributeFilename(file_name="medium.bin")],
        )
        client.full_blobs[(101, 10)] = b"z" * 100  # Fits HTTP 200B cap, exceeds MCP 50B cap

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            http_res = await adapter.download_message_media(101, 10)
            assert http_res.size_bytes == 100

            # Cache hit still enforces caller max_bytes (50B MCP cap)
            with pytest.raises(MediaDownloadError) as exc_cap:
                await adapter.download_message_media(101, 10, max_bytes=50)
            assert exc_cap.value.reason == "media_too_large"

            # Delete event evicts cached files immediately
            cache_dir = settings.resolved_media_cache_dir()
            assert (cache_dir / "101_10_full.bin").is_file()
            await client.emit(
                events.MessageDeleted,
                SimpleNamespace(
                    is_private=True,
                    is_group=False,
                    is_channel=False,
                    chat_id=None,
                    deleted_ids=[10],
                ),
            )
            assert not (cache_dir / "101_10_full.bin").exists()


async def test_http_media_routes_and_mcp_get_message_media(tmp_path: Path) -> None:
    clock = FakeClock()
    settings = _make_settings(
        tmp_path,
        media_max_bytes=2000,
        media_mcp_max_bytes=500,
    )
    client = FakeMediaClient(
        entities={
            101: _make_user(101, first_name="Alice"),
            202: _make_user(202, first_name="Bob"),
        }
    )

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_contact(202, display_name="Bob", now=100)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    media_meta=MediaMetadata(size_bytes=20),
                    timestamp=100,
                    ingested_at=100,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="voice",
                    media_meta=MediaMetadata(duration_sec=3, mime_type="audio/ogg", size_bytes=20),
                    timestamp=101,
                    ingested_at=101,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="document",
                    media_meta=MediaMetadata(
                        file_name="../../evil\r\nX-Inject: bad;file.pdf",
                        mime_type="application/pdf",
                        size_bytes=30,
                    ),
                    timestamp=102,
                    ingested_at=102,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="video_note",
                    media_meta=MediaMetadata(duration_sec=4, mime_type="video/mp4", size_bytes=900),
                    timestamp=103,
                    ingested_at=103,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=5,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    text="plain",
                    media_type=None,
                    timestamp=104,
                    ingested_at=104,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=6,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="poll",
                    timestamp=105,
                    ingested_at=105,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=7,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="video",
                    media_meta=MediaMetadata(size_bytes=5000),
                    timestamp=106,
                    ingested_at=106,
                ),
                MessageRecord(
                    chat_id=202,
                    msg_id=1,
                    sender_id=202,
                    is_outgoing=False,
                    origin="peer",
                    media_type="photo",
                    media_meta=MediaMetadata(size_bytes=15),
                    timestamp=107,
                    ingested_at=107,
                ),
            ]
        )

        client.messages[(101, 1)] = _make_photo_message(101, 1, size=20)
        client.full_blobs[(101, 1)] = b"photo-101"
        client.thumb_blobs[(101, 1)] = b"thumb-101"

        client.messages[(101, 2)] = _make_document_message(
            101,
            2,
            mime_type="audio/ogg",
            size=20,
            attributes=[types.DocumentAttributeAudio(duration=3, voice=True)],
        )
        client.full_blobs[(101, 2)] = b"voice-101"

        client.messages[(101, 3)] = _make_document_message(
            101,
            3,
            mime_type="application/pdf",
            size=30,
            attributes=[
                types.DocumentAttributeFilename(file_name="../../evil\r\nX-Inject: bad;file.pdf")
            ],
        )
        client.full_blobs[(101, 3)] = b"%PDF-101"

        # Video note 900 bytes: fits HTTP (2000B) but exceeds MCP (500B), has thumb (50B)
        client.messages[(101, 4)] = _make_document_message(
            101,
            4,
            mime_type="video/mp4",
            size=900,
            attributes=[types.DocumentAttributeVideo(duration=4, w=240, h=240, round_message=True)],
            thumbs=[types.PhotoSize(type="m", w=120, h=120, size=50)],
        )
        client.full_blobs[(101, 4)] = b"v" * 900
        client.thumb_blobs[(101, 4)] = b"round-thumb"

        client.messages[(101, 7)] = _make_document_message(
            101,
            7,
            mime_type="video/mp4",
            size=5000,
            attributes=[types.DocumentAttributeVideo(duration=20, w=1280, h=720)],
        )
        client.messages[(202, 1)] = _make_photo_message(202, 1, size=15)
        client.full_blobs[(202, 1)] = b"photo-202"

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            app = create_asgi_app(settings, store, adapter=adapter)
            wild_ro = mint_token(MCP_SECRET, "*", "ro")
            multi_ro = mint_token(MCP_SECRET, [101, 202], "ro")
            single_101 = mint_dialog_token(MCP_SECRET, 101, mode="ro")

            async with app.router.lifespan_context(app):
                # --- HTTP Routes ---
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as http:
                    # 401 unauthenticated
                    r_unauth = await http.get("/media/101/1")
                    assert r_unauth.status_code == 401

                    # 403 on /media/dialog with wildcard or multi-chat token
                    for bad_dlg_tok in (wild_ro, multi_ro):
                        r_bad_dlg = await http.get(
                            "/media/dialog/1", headers={"Authorization": f"Bearer {bad_dlg_tok}"}
                        )
                        assert r_bad_dlg.status_code == 403

                    # 403 on unauthorized chat & denylist
                    r_unauth_chat = await http.get(
                        "/media/202/1", headers={"Authorization": f"Bearer {single_101}"}
                    )
                    assert r_unauth_chat.status_code == 403
                    for denied in (777000, 42777, OWNER_ID, 0):
                        r_denied = await http.get(
                            f"/media/{denied}/1", headers={"Authorization": f"Bearer {wild_ro}"}
                        )
                        assert r_denied.status_code == 403
                        assert r_denied.json()["error"] == "denylisted_chat"

                    # 200 OK photo + headers
                    r_photo = await http.get(
                        "/media/101/1", headers={"Authorization": f"Bearer {wild_ro}"}
                    )
                    assert r_photo.status_code == 200
                    assert r_photo.content == b"photo-101"
                    assert r_photo.headers["content-type"] == "image/jpeg"
                    assert r_photo.headers["content-length"] == str(len(b"photo-101"))
                    assert r_photo.headers["cache-control"] == "private, no-store"
                    assert r_photo.headers["x-tg-cadence-media-type"] == "photo"
                    assert r_photo.headers["x-tg-cadence-thumb"] == "false"
                    assert "content-disposition" not in r_photo.headers

                    # 200 OK document with sanitized Content-Disposition (no CRLF/path traversal)
                    r_doc = await http.get(
                        "/media/dialog/3", headers={"Authorization": f"Bearer {single_101}"}
                    )
                    assert r_doc.status_code == 200
                    assert r_doc.content == b"%PDF-101"
                    assert r_doc.headers["content-type"] == "application/pdf"
                    disp = r_doc.headers["content-disposition"]
                    assert "\r" not in disp and "\n" not in disp and ".." not in disp
                    assert "evilX-Inject: badfile.pdf" in disp

                    # 200 OK ?thumb_only=true on /media/dialog/{msg_id}
                    r_thumb = await http.get(
                        "/media/dialog/4?thumb_only=true",
                        headers={"Authorization": f"Bearer {single_101}"},
                    )
                    assert r_thumb.status_code == 200
                    assert r_thumb.content == b"round-thumb"
                    assert r_thumb.headers["content-type"] == "image/jpeg"
                    assert r_thumb.headers["x-tg-cadence-media-type"] == "video_note"
                    assert r_thumb.headers["x-tg-cadence-thumb"] == "true"

                    # 200 OK full 900B video_note on HTTP (under 2000B HTTP cap)
                    r_vnote = await http.get(
                        "/media/101/4", headers={"Authorization": f"Bearer {wild_ro}"}
                    )
                    assert r_vnote.status_code == 200
                    assert len(r_vnote.content) == 900

                    # 400 invalid msg_id / thumb_only
                    r_bad_mid = await http.get(
                        "/media/101/0", headers={"Authorization": f"Bearer {wild_ro}"}
                    )
                    assert r_bad_mid.status_code == 400
                    r_bad_q = await http.get(
                        "/media/101/1?thumb_only=maybe",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_bad_q.status_code == 400

                    # 404 / 413 / 415 error mappings
                    assert (
                        await http.get("/media/101/999", headers={"Authorization": f"Bearer {wild_ro}"})
                    ).status_code == 404
                    assert (
                        await http.get("/media/101/5", headers={"Authorization": f"Bearer {wild_ro}"})
                    ).status_code == 404
                    r_415 = await http.get(
                        "/media/101/6", headers={"Authorization": f"Bearer {wild_ro}"}
                    )
                    assert r_415.status_code == 415
                    assert r_415.json()["error"] == "media_type_unsupported"
                    r_413 = await http.get(
                        "/media/101/7", headers={"Authorization": f"Bearer {wild_ro}"}
                    )
                    assert r_413.status_code == 413
                    assert r_413.json()["error"] == "media_too_large"

                # --- MCP Tools (/mcp, /mcp/ro, /mcp/dialog) ---
                for surface in ("/mcp", "/mcp/ro"):
                    async with _open_mcp_session(app, surface, wild_ro) as sess:
                        res_photo = await sess.call_tool(
                            "get_message_media", {"chat_id": 101, "msg_id": 1}
                        )
                        assert not res_photo.is_error
                        assert len(res_photo.content) == 2
                        assert isinstance(res_photo.content[0], TextContent)
                        meta = json.loads(res_photo.content[0].text)
                        assert meta == {
                            "chat_id": 101,
                            "msg_id": 1,
                            "media_type": "photo",
                            "mime_type": "image/jpeg",
                            "file_name": None,
                            "size_bytes": len(b"photo-101"),
                            "is_thumb": False,
                        }
                        assert isinstance(res_photo.content[1], ImageContent)
                        assert base64.b64decode(res_photo.content[1].data) == b"photo-101"
                        assert res_photo.content[1].mime_type == "image/jpeg"

                async with _open_mcp_session(app, "/mcp/dialog", single_101) as sess_dlg:
                    dlg_tools = await sess_dlg.list_tools()
                    media_tool = next(t for t in dlg_tools.tools if t.name == "get_message_media")
                    assert "chat_id" not in media_tool.input_schema["properties"]
                    assert media_tool.annotations is not None
                    assert media_tool.annotations.read_only_hint is True

                    # AudioContent for voice
                    res_voice = await sess_dlg.call_tool("get_message_media", {"msg_id": 2})
                    assert not res_voice.is_error
                    assert isinstance(res_voice.content[1], AudioContent)
                    assert base64.b64decode(res_voice.content[1].data) == b"voice-101"
                    assert res_voice.content[1].mime_type == "audio/ogg"

                    # EmbeddedResource for PDF document
                    res_pdf = await sess_dlg.call_tool("get_message_media", {"msg_id": 3})
                    assert not res_pdf.is_error
                    assert isinstance(res_pdf.content[1], EmbeddedResource)
                    blob_res = res_pdf.content[1].resource
                    assert isinstance(blob_res, BlobResourceContents)
                    assert str(blob_res.uri) == "tg-cadence://media/101/3"
                    assert blob_res.mime_type == "application/pdf"
                    assert base64.b64decode(blob_res.blob) == b"%PDF-101"

                    # 900B video_note cached from HTTP still fails MCP 500B cap with [media_too_large]
                    res_too_big = await sess_dlg.call_tool("get_message_media", {"msg_id": 4})
                    assert res_too_big.is_error
                    assert "[media_too_large]" in res_too_big.content[0].text

                    # thumb_only=True succeeds as ImageContent
                    res_thumb = await sess_dlg.call_tool(
                        "get_message_media", {"msg_id": 4, "thumb_only": True}
                    )
                    assert not res_thumb.is_error
                    assert isinstance(res_thumb.content[1], ImageContent)
                    assert base64.b64decode(res_thumb.content[1].data) == b"round-thumb"

                    # Machine-readable [<reason>] error prefixes
                    res_no_media = await sess_dlg.call_tool("get_message_media", {"msg_id": 5})
                    assert res_no_media.is_error
                    assert "[no_media]" in res_no_media.content[0].text

                    res_unsupp = await sess_dlg.call_tool("get_message_media", {"msg_id": 6})
                    assert res_unsupp.is_error
                    assert "[media_type_unsupported]" in res_unsupp.content[0].text

                    res_not_found = await sess_dlg.call_tool("get_message_media", {"msg_id": 999})
                    assert res_not_found.is_error
                    assert "[message_not_found]" in res_not_found.content[0].text

                # Cross-chat isolation on /mcp with single-chat token
                async with _open_mcp_session(app, "/mcp", single_101) as sess_scoped:
                    res_cross = await sess_scoped.call_tool(
                        "get_message_media", {"chat_id": 202, "msg_id": 1}
                    )
                    assert res_cross.is_error
                    assert "not authorized" in res_cross.content[0].text


async def test_http_and_mcp_media_503_when_adapter_unavailable(tmp_path: Path) -> None:
    settings = _make_settings(tmp_path)
    async with SqliteStore.from_settings(settings) as store:
        app = create_asgi_app(settings, store, adapter=None)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")

        async with app.router.lifespan_context(app):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://testserver",
            ) as http:
                r_503 = await http.get(
                    "/media/101/1", headers={"Authorization": f"Bearer {wild_ro}"}
                )
                assert r_503.status_code == 503
                assert r_503.json()["error"] == "adapter_unavailable"

            async with _open_mcp_session(app, "/mcp/ro", wild_ro) as sess:
                res = await sess.call_tool("get_message_media", {"chat_id": 101, "msg_id": 1})
                assert res.is_error
                assert "[media_unavailable]" in res.content[0].text


async def test_v18_animated_sticker_thumbnail_selection_and_pillow_transcoding(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import sys
    import types as py_types

    clock = FakeClock()
    settings = _make_settings(tmp_path, media_max_bytes=5000, media_mcp_max_bytes=2000)
    client = FakeMediaClient(entities={101: _make_user(101, first_name="Alice")})

    async with SqliteStore.from_settings(settings) as store:
        await store.upsert_contact(101, display_name="Alice", now=100)
        await store.upsert_messages(
            [
                MessageRecord(
                    chat_id=101,
                    msg_id=1,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="sticker",
                    media_meta=MediaMetadata(
                        mime_type="video/webm",
                        sticker_emoji="💀",
                        sticker_id="tg_doc_91",
                        sticker_animated=True,
                        size_bytes=500,
                    ),
                    timestamp=100,
                    ingested_at=100,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=2,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="sticker",
                    media_meta=MediaMetadata(
                        mime_type="application/x-tgsticker",
                        sticker_emoji="🔥",
                        sticker_id="tg_doc_92",
                        sticker_animated=True,
                        size_bytes=500,
                    ),
                    timestamp=101,
                    ingested_at=101,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=3,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="sticker",
                    media_meta=MediaMetadata(
                        mime_type="video/webm",
                        sticker_emoji="🎉",
                        sticker_id="tg_doc_93",
                        sticker_animated=True,
                        size_bytes=500,
                    ),
                    timestamp=102,
                    ingested_at=102,
                ),
                MessageRecord(
                    chat_id=101,
                    msg_id=4,
                    sender_id=101,
                    is_outgoing=False,
                    origin="peer",
                    media_type="sticker",
                    media_meta=MediaMetadata(
                        mime_type="application/x-tgsticker",
                        sticker_emoji="✨",
                        sticker_id="tg_doc_94",
                        sticker_animated=True,
                        size_bytes=500,
                    ),
                    timestamp=103,
                    ingested_at=103,
                ),
            ]
        )

        # Msg 1: only PhotoPathSize + video_thumbs (no raster thumb in doc.thumbs) -> 415 media_type_unsupported
        client.messages[(101, 1)] = _make_document_message(
            101,
            1,
            mime_type="video/webm",
            size=500,
            attributes=[types.DocumentAttributeSticker(alt="💀", stickerset=types.InputStickerSetEmpty())],
            thumbs=[types.PhotoPathSize(type="j", bytes=b"\x01\x02")],
            video_thumbs=[types.VideoSize(type="u", w=512, h=512, size=9000)],
        )

        # Msg 2: PhotoPathSize + small PhotoStrippedSize + larger PhotoSize + video_thumbs -> selects largest raster PhotoSize
        small_stripped = types.PhotoStrippedSize(type="i", bytes=b"\x01\x02\x03")
        large_raster = types.PhotoSize(type="m", w=128, h=128, size=1200)
        client.messages[(101, 2)] = _make_document_message(
            101,
            2,
            mime_type="application/x-tgsticker",
            size=500,
            attributes=[types.DocumentAttributeSticker(alt="🔥", stickerset=types.InputStickerSetEmpty())],
            thumbs=[types.PhotoPathSize(type="j", bytes=b"\x01"), small_stripped, large_raster],
            video_thumbs=[types.VideoSize(type="u", w=512, h=512, size=9000)],
        )
        webp_bytes = b"RIFF\x10\x00\x00\x00WEBP" + b"\x00" * 16
        client.thumb_blobs[(101, 2)] = webp_bytes

        # Msg 3: PNG thumbnail
        png_bytes = b"\x89PNG\r\n\x1a\n" + b"\x00" * 16
        client.messages[(101, 3)] = _make_document_message(
            101,
            3,
            mime_type="video/webm",
            size=500,
            attributes=[types.DocumentAttributeSticker(alt="🎉", stickerset=types.InputStickerSetEmpty())],
            thumbs=[types.PhotoSize(type="m", w=128, h=128, size=800)],
        )
        client.thumb_blobs[(101, 3)] = png_bytes

        # Msg 4: Already JPEG thumbnail
        jpeg_bytes = b"\xff\xd8\xff\xe0" + b"\x00" * 16
        client.messages[(101, 4)] = _make_document_message(
            101,
            4,
            mime_type="application/x-tgsticker",
            size=500,
            attributes=[types.DocumentAttributeSticker(alt="✨", stickerset=types.InputStickerSetEmpty())],
            thumbs=[types.PhotoSize(type="m", w=128, h=128, size=800)],
        )
        client.thumb_blobs[(101, 4)] = jpeg_bytes

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            app = create_asgi_app(settings, store, adapter=adapter)
            single_101 = mint_dialog_token(MCP_SECRET, 101, mode="ro")

            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as http:
                    # 1. No raster thumbnail (even when video_thumbs exists) -> 415 media_type_unsupported
                    r_no_raster = await http.get(
                        "/media/dialog/1?thumb_only=true",
                        headers={"Authorization": f"Bearer {single_101}"},
                    )
                    assert r_no_raster.status_code == 415
                    assert r_no_raster.json()["error"] == "media_type_unsupported"

                    # 2. When Pillow is absent, fall back gracefully to raw raster bytes with sniffed Content-Type
                    monkeypatch.setitem(sys.modules, "PIL", None)
                    monkeypatch.setitem(sys.modules, "PIL.Image", None)
                    r_webp_fallback = await http.get(
                        "/media/dialog/2?thumb_only=true",
                        headers={"Authorization": f"Bearer {single_101}"},
                    )
                    assert r_webp_fallback.status_code == 200
                    assert r_webp_fallback.headers["content-type"] == "image/webp"
                    assert r_webp_fallback.headers["x-tg-cadence-media-type"] == "sticker"
                    assert r_webp_fallback.headers["x-tg-cadence-thumb"] == "true"
                    assert r_webp_fallback.content == webp_bytes
                    assert client.download_media_calls[-1]["thumb"] == large_raster

                    r_png_fallback = await http.get(
                        "/media/dialog/3?thumb_only=true",
                        headers={"Authorization": f"Bearer {single_101}"},
                    )
                    assert r_png_fallback.status_code == 200
                    assert r_png_fallback.headers["content-type"] == "image/png"
                    assert r_png_fallback.content == png_bytes

                    # Clear disk cache before testing Pillow-enabled transcoding
                    for p in settings.resolved_media_cache_dir().iterdir():
                        p.unlink()

                    # 3. When Pillow is installed, WebP/PNG thumbnails transcode to image/jpeg
                    transcoded_jpeg = b"\xff\xd8\xff\xe0transcoded-jpeg\xff\xd9"

                    class _FakePilImageObj:
                        mode = "RGBA"
                        size = (128, 128)
                        info: dict[str, Any] = {}

                        def __enter__(self) -> _FakePilImageObj:
                            return self

                        def __exit__(self, *args: Any) -> None:
                            return None

                        def convert(self, mode: str) -> _FakePilImageObj:
                            return self

                        def split(self) -> tuple[Any, Any, Any, Any]:
                            return (None, None, None, self)

                        def paste(self, im: Any, mask: Any = None) -> None:
                            return None

                        def save(self, fp: Any, *, format: str, quality: int = 85) -> None:
                            assert format == "JPEG"
                            fp.write(transcoded_jpeg)

                    fake_pil_image_mod = py_types.SimpleNamespace(
                        open=lambda _fp: _FakePilImageObj(),
                        new=lambda _mode, _size, _color: _FakePilImageObj(),
                    )
                    fake_pil_pkg = py_types.ModuleType("PIL")
                    fake_pil_pkg.Image = fake_pil_image_mod  # type: ignore[attr-defined]
                    monkeypatch.setitem(sys.modules, "PIL", fake_pil_pkg)
                    monkeypatch.setitem(sys.modules, "PIL.Image", fake_pil_image_mod)

                    r_webp_jpg = await http.get(
                        "/media/dialog/2?thumb_only=true",
                        headers={"Authorization": f"Bearer {single_101}"},
                    )
                    assert r_webp_jpg.status_code == 200
                    assert r_webp_jpg.headers["content-type"] == "image/jpeg"
                    assert r_webp_jpg.headers["x-tg-cadence-media-type"] == "sticker"
                    assert r_webp_jpg.headers["x-tg-cadence-thumb"] == "true"
                    assert r_webp_jpg.content == transcoded_jpeg

                    # 4. Already-JPEG thumbnail returns verbatim without transcoding
                    r_jpg = await http.get(
                        "/media/dialog/4?thumb_only=true",
                        headers={"Authorization": f"Bearer {single_101}"},
                    )
                    assert r_jpg.status_code == 200
                    assert r_jpg.headers["content-type"] == "image/jpeg"
                    assert r_jpg.content == jpeg_bytes


class FakeStickerMediaClient(FakeMediaClient):
    """FakeMediaClient extended with download_file and GetStickerSetRequest support for sticker media tests."""

    def __init__(self, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.doc_blobs: dict[tuple[int, str], bytes] = {}
        self.doc_thumb_blobs: dict[int, bytes] = {}
        self.doc_exceptions: dict[tuple[int, bytes], Exception] = {}
        self.sticker_sets: dict[str, list[types.Document]] = {}
        self.download_file_calls: list[dict[str, Any]] = []
        self.rpc_calls: list[Any] = []

    async def __call__(self, request: Any) -> Any:
        self.rpc_calls.append(request)
        stickerset = getattr(request, "stickerset", None)
        short_name = getattr(stickerset, "short_name", None)
        if isinstance(short_name, str) and short_name in self.sticker_sets:
            return SimpleNamespace(documents=self.sticker_sets[short_name])
        raise ValueError(f"Unknown RPC request {request!r}")

    async def download_file(
        self,
        input_location: Any,
        file: Any = None,
        *,
        progress_callback: Any = None,
    ) -> bytes | None:
        doc_id = getattr(input_location, "id", 0)
        file_ref = getattr(input_location, "file_reference", b"")
        thumb_size = getattr(input_location, "thumb_size", "")
        self.download_file_calls.append(
            {
                "id": doc_id,
                "access_hash": getattr(input_location, "access_hash", 0),
                "file_reference": file_ref,
                "thumb_size": thumb_size,
                "file": file,
            }
        )
        exc = self.doc_exceptions.get((doc_id, file_ref))
        if exc is not None:
            raise exc
        blob = self.doc_blobs.get((doc_id, thumb_size))
        if blob is None:
            return None
        if progress_callback is not None:
            progress_callback(len(blob), len(blob))
        return blob

    async def download_media(
        self,
        message: Any,
        file: Any = None,
        *,
        thumb: Any = None,
        progress_callback: Any = None,
    ) -> bytes | None:
        if isinstance(message, types.Document):
            self.download_media_calls.append(
                {"document_id": message.id, "file": file, "thumb": thumb}
            )
            blob = self.doc_thumb_blobs.get(message.id) if thumb is not None else self.doc_blobs.get((message.id, ""))
            if blob is None:
                return None
            if progress_callback is not None:
                progress_callback(len(blob), len(blob))
            return blob
        return await super().download_media(
            message,
            file=file,
            thumb=thumb,
            progress_callback=progress_callback,
        )


async def test_http_media_sticker_auth_and_validation(tmp_path: Path) -> None:
    clock = FakeClock()
    settings = _make_settings(tmp_path, read_only_mode=True)
    client = FakeStickerMediaClient()
    webp_bytes = b"RIFF\x18\x00\x00\x00WEBPVP8Lstatic-sticker"
    client.doc_blobs[(5001, "")] = webp_bytes

    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_sticker(
            StickerRecord(
                sticker_id="stk_static_1",
                document_id=5001,
                access_hash=9001,
                file_reference=b"ref-1",
                mime_type="image/webp",
                animated=False,
                updated_at=1_700_000_000,
            )
        )

        # Adapter unavailable -> 503
        app_no_adapter = create_asgi_app(settings, store, adapter=None)
        wild_ro = mint_token(MCP_SECRET, "*", "ro")
        wild_control = mint_token(MCP_SECRET, "*", "control")
        wild_rw = mint_token(MCP_SECRET, "*", "rw")
        multi_ro = mint_token(MCP_SECRET, [101, 202], "ro")
        single_ro = mint_dialog_token(MCP_SECRET, 101, mode="ro")
        single_rw = mint_dialog_token(MCP_SECRET, 101, mode="rw")
        expired_ro = mint_token(MCP_SECRET, "*", "ro", exp=1_000_000_000)

        async with app_no_adapter.router.lifespan_context(app_no_adapter):
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app_no_adapter),
                base_url="http://testserver",
            ) as http:
                r_503 = await http.get(
                    "/media/sticker/stk_static_1",
                    headers={"Authorization": f"Bearer {wild_ro}"},
                )
                assert r_503.status_code == 503
                assert r_503.json()["error"] == "adapter_unavailable"

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            app = create_asgi_app(settings, store, adapter=adapter)
            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as http:
                    # 401: missing, malformed, and expired tokens
                    r_no_auth = await http.get("/media/sticker/stk_static_1")
                    assert r_no_auth.status_code == 401
                    assert r_no_auth.json()["error"] == "unauthorized"

                    r_bad_auth = await http.get(
                        "/media/sticker/stk_static_1",
                        headers={"Authorization": "Bearer not-a-token"},
                    )
                    assert r_bad_auth.status_code == 401
                    assert r_bad_auth.json()["error"] == "unauthorized"

                    r_expired = await http.get(
                        "/media/sticker/stk_static_1",
                        headers={"Authorization": f"Bearer {expired_ro}"},
                    )
                    assert r_expired.status_code == 401
                    assert r_expired.json()["error"] == "unauthorized"

                    # 403: single-chat dialog tokens, multi-chat subset tokens, and wildcard rw tokens
                    for forbidden_tok in (single_ro, single_rw, multi_ro, wild_rw):
                        r_403 = await http.get(
                            "/media/sticker/stk_static_1",
                            headers={"Authorization": f"Bearer {forbidden_tok}"},
                        )
                        assert r_403.status_code == 403
                        assert r_403.json()["error"] == "forbidden"

                    # 400: blank, whitespace, oversized sticker_id, or invalid thumb_only
                    for bad_url in (
                        "/media/sticker/",
                        "/media/sticker/%20",
                        f"/media/sticker/{'a' * 257}",
                        "/media/sticker/stk_static_1?thumb_only=maybe",
                    ):
                        r_400 = await http.get(
                            bad_url,
                            headers={"Authorization": f"Bearer {wild_ro}"},
                        )
                        assert r_400.status_code == 400
                        assert r_400.json()["error"] == "invalid_request"

                    # 200: both wildcard 'ro' and wildcard 'control' tokens succeed
                    for allowed_tok in (wild_ro, wild_control):
                        r_ok = await http.get(
                            "/media/sticker/stk_static_1",
                            headers={"Authorization": f"Bearer {allowed_tok}"},
                        )
                        assert r_ok.status_code == 200
                        assert r_ok.content == webp_bytes
                        assert r_ok.headers["content-type"] == "image/webp"


async def test_http_media_sticker_static_animated_thumbs_cache_and_read_only_mode(
    tmp_path: Path,
) -> None:
    clock = FakeClock()
    settings = _make_settings(tmp_path, read_only_mode=True, media_max_bytes=128, media_mcp_max_bytes=128)
    client = FakeStickerMediaClient(entities={101: _make_user(101, first_name="Alice")})

    webp_bytes = b"RIFF\x18\x00\x00\x00WEBPVP8Lstatic-webp"
    tgs_bytes = b"\x1f\x8b\x08\x00animated-lottie-payload"
    tgs_thumb_jpeg = b"\xff\xd8\xff\xe0animated-thumb-jpeg\xff\xd9"
    huge_webm_bytes = b"\x1a\x45\xdf\xa3" + (b"x" * 200)

    tgs_thumb_size = types.PhotoSize(type="m", w=128, h=128, size=len(tgs_thumb_jpeg))
    tgs_msg = _make_document_message(
        101,
        10,
        mime_type="application/x-tgsticker",
        size=len(tgs_bytes),
        attributes=[
            types.DocumentAttributeSticker(alt="😂", stickerset=types.InputStickerSetEmpty()),
            types.DocumentAttributeAnimated(),
        ],
        thumbs=[types.PhotoSizeEmpty(type="x"), tgs_thumb_size],
    )
    tgs_doc_id = tgs_msg.media.document.id

    webm_no_thumb_msg = _make_document_message(
        101,
        11,
        mime_type="video/webm",
        size=len(huge_webm_bytes),
        attributes=[
            types.DocumentAttributeSticker(alt="🔥", stickerset=types.InputStickerSetEmpty()),
            types.DocumentAttributeVideo(duration=2, w=512, h=512),
        ],
        thumbs=[types.PhotoSizeEmpty(type="x")],
        video_thumbs=[types.VideoSize(type="v", w=128, h=128, size=32)],
    )
    webm_doc_id = webm_no_thumb_msg.media.document.id

    client.messages[(101, 10)] = tgs_msg
    client.messages[(101, 11)] = webm_no_thumb_msg
    client.doc_blobs[(6001, "")] = webp_bytes
    client.doc_blobs[(tgs_doc_id, "")] = tgs_bytes
    client.doc_blobs[(webm_doc_id, "")] = huge_webm_bytes
    client.doc_thumb_blobs[tgs_doc_id] = tgs_thumb_jpeg

    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_stickers(
            [
                StickerRecord(
                    sticker_id="stk_webp",
                    document_id=6001,
                    access_hash=111,
                    file_reference=b"ref-webp",
                    mime_type="image/webp",
                    animated=False,
                    source_chat_id=101,
                    source_msg_id=9,
                    updated_at=1_700_000_000,
                ),
                StickerRecord(
                    sticker_id="stk_tgs",
                    document_id=tgs_doc_id,
                    access_hash=222,
                    file_reference=b"ref-tgs",
                    mime_type="application/x-tgsticker",
                    animated=True,
                    source_chat_id=101,
                    source_msg_id=10,
                    updated_at=1_700_000_000,
                ),
                StickerRecord(
                    sticker_id="stk_webm_nothumb",
                    document_id=webm_doc_id,
                    access_hash=333,
                    file_reference=b"ref-webm",
                    mime_type="video/webm",
                    animated=True,
                    source_chat_id=101,
                    source_msg_id=11,
                    updated_at=1_700_000_000,
                ),
            ]
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            app = create_asgi_app(settings, store, adapter=adapter)
            wild_ro = mint_token(MCP_SECRET, "*", "ro")

            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as http:
                    # 1. Unknown sticker_id -> 404 sticker_not_found
                    r_missing = await http.get(
                        "/media/sticker/does_not_exist?thumb_only=true",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_missing.status_code == 404
                    assert r_missing.json()["error"] == "sticker_not_found"

                    # 2. Static .webp sticker -> 200 image/webp, cached on repeat
                    r_webp = await http.get(
                        "/media/sticker/stk_webp?thumb_only=true",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_webp.status_code == 200
                    assert r_webp.headers["content-type"] == "image/webp"
                    assert r_webp.headers["cache-control"] == "private, max-age=86400"
                    assert r_webp.headers["x-tg-cadence-media-type"] == "sticker"
                    assert r_webp.headers["x-tg-cadence-thumb"] == "false"
                    assert r_webp.content == webp_bytes
                    assert len(client.download_file_calls) == 1

                    # Repeat request hits in-memory LRU cache (zero extra MTProto calls)
                    r_webp_cached = await http.get(
                        "/media/sticker/stk_webp?thumb_only=false",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_webp_cached.status_code == 200
                    assert r_webp_cached.content == webp_bytes
                    assert len(client.download_file_calls) == 1

                    # 3. Animated .tgs sticker with ?thumb_only=true -> 200 static thumbnail, cached on repeat
                    r_tgs_thumb = await http.get(
                        "/media/sticker/stk_tgs?thumb_only=true",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_tgs_thumb.status_code == 200
                    assert r_tgs_thumb.headers["content-type"] == "image/jpeg"
                    assert r_tgs_thumb.headers["cache-control"] == "private, max-age=86400"
                    assert r_tgs_thumb.headers["x-tg-cadence-media-type"] == "sticker"
                    assert r_tgs_thumb.headers["x-tg-cadence-thumb"] == "true"
                    assert r_tgs_thumb.content == tgs_thumb_jpeg
                    assert len(client.download_media_calls) == 1

                    r_tgs_thumb_cached = await http.get(
                        "/media/sticker/stk_tgs?thumb_only=true",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_tgs_thumb_cached.status_code == 200
                    assert r_tgs_thumb_cached.content == tgs_thumb_jpeg
                    assert len(client.download_media_calls) == 1

                    # 4. Animated .tgs with ?thumb_only=false -> 200 raw .tgs bytes
                    r_tgs_raw = await http.get(
                        "/media/sticker/stk_tgs?thumb_only=false",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_tgs_raw.status_code == 200
                    assert r_tgs_raw.headers["content-type"] == "application/x-tgsticker"
                    assert r_tgs_raw.headers["x-tg-cadence-media-type"] == "sticker"
                    assert r_tgs_raw.headers["x-tg-cadence-thumb"] == "false"
                    assert r_tgs_raw.content == tgs_bytes

                    # 5. Animated .webm without raster thumbnail + ?thumb_only=true -> 404 media_unavailable
                    r_no_thumb = await http.get(
                        "/media/sticker/stk_webm_nothumb?thumb_only=true",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_no_thumb.status_code == 404
                    assert r_no_thumb.json()["error"] == "media_unavailable"
                    assert "No static thumbnail available" in r_no_thumb.json()["detail"]

                    # 6. Oversized .webm with ?thumb_only=false -> 413 media_too_large
                    r_too_large = await http.get(
                        "/media/sticker/stk_webm_nothumb?thumb_only=false",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_too_large.status_code == 413
                    assert r_too_large.json()["error"] == "media_too_large"

                    # Zero read receipts emitted across all sticker media requests
                    assert client.send_read_acknowledge_calls == []


async def test_http_media_sticker_file_ref_refresh_and_deleted_source(tmp_path: Path) -> None:
    clock = FakeClock()
    settings = _make_settings(tmp_path)
    client = FakeStickerMediaClient(entities={101: _make_user(101, first_name="Alice")})

    webp_bytes = b"RIFF\x18\x00\x00\x00WEBPVP8Lrefreshed-webp"
    thumb_webp = b"RIFF\x18\x00\x00\x00WEBPVP8Lset-thumb-webp"

    # 1. Static sticker with expired file_reference that refreshes from source message
    refreshed_msg = _make_document_message(
        101,
        20,
        mime_type="image/webp",
        size=len(webp_bytes),
        attributes=[
            types.DocumentAttributeSticker(alt="😎", stickerset=types.InputStickerSetEmpty())
        ],
    )
    refreshed_msg.media.document.id = 7001
    refreshed_msg.media.document.access_hash = 777
    refreshed_msg.media.document.file_reference = b"fresh-ref"
    client.messages[(101, 20)] = refreshed_msg
    client.doc_exceptions[(7001, b"stale-ref")] = errors.FileReferenceExpiredError(request=None)
    client.doc_blobs[(7001, "")] = webp_bytes

    # 2. Static sticker with expired file_reference and deleted source message (unrefreshable)
    client.doc_exceptions[(7002, b"dead-ref")] = errors.FileReferenceExpiredError(request=None)

    # 3. Animated sticker whose source message was deleted, resolved via GetStickerSetRequest
    set_doc = types.Document(
        id=7003,
        access_hash=888,
        file_reference=b"set-fresh-ref",
        date=datetime.fromtimestamp(1_700_000_100, tz=timezone.utc),
        mime_type="application/x-tgsticker",
        size=64,
        dc_id=1,
        attributes=[
            types.DocumentAttributeSticker(alt="🎉", stickerset=types.InputStickerSetEmpty()),
            types.DocumentAttributeAnimated(),
        ],
        thumbs=[types.PhotoSize(type="m", w=128, h=128, size=len(thumb_webp))],
    )
    client.sticker_sets["party_pack"] = [set_doc]
    client.doc_thumb_blobs[7003] = thumb_webp

    async with SqliteStore(settings.db_path, owner_user_id=OWNER_ID) as store:
        await store.upsert_stickers(
            [
                StickerRecord(
                    sticker_id="stk_refreshable",
                    document_id=7001,
                    access_hash=777,
                    file_reference=b"stale-ref",
                    mime_type="image/webp",
                    animated=False,
                    source_chat_id=101,
                    source_msg_id=20,
                    updated_at=1_700_000_000,
                ),
                StickerRecord(
                    sticker_id="stk_dead_ref",
                    document_id=7002,
                    access_hash=778,
                    file_reference=b"dead-ref",
                    mime_type="image/webp",
                    animated=False,
                    source_chat_id=101,
                    source_msg_id=21,
                    updated_at=1_700_000_000,
                ),
                StickerRecord(
                    sticker_id="stk_deleted_msg_set_fallback",
                    document_id=7003,
                    access_hash=888,
                    file_reference=b"old-set-ref",
                    sticker_set_name="party_pack",
                    mime_type="application/x-tgsticker",
                    animated=True,
                    source_chat_id=101,
                    source_msg_id=22,
                    updated_at=1_700_000_000,
                ),
            ]
        )

        async with TelegramAdapter(
            settings,
            store,
            client=client,
            monotonic_fn=clock.monotonic,
            wall_time_fn=clock.wall_time,
        ) as adapter:
            app = create_asgi_app(settings, store, adapter=adapter)
            wild_ro = mint_token(MCP_SECRET, "*", "ro")

            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://testserver",
                ) as http:
                    # 1. Refreshes expired file_reference and succeeds
                    r_refreshed = await http.get(
                        "/media/sticker/stk_refreshable",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_refreshed.status_code == 200
                    assert r_refreshed.content == webp_bytes
                    updated_rec = await store.get_sticker("stk_refreshable")
                    assert updated_rec is not None
                    assert updated_rec.file_reference == b"fresh-ref"

                    # 2. Unrefreshable expired file_reference -> 404 media_unavailable
                    r_dead = await http.get(
                        "/media/sticker/stk_dead_ref",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_dead.status_code == 404
                    assert r_dead.json()["error"] == "media_unavailable"

                    # 3. Animated sticker with deleted source msg falls back to GetStickerSetRequest
                    r_set = await http.get(
                        "/media/sticker/stk_deleted_msg_set_fallback?thumb_only=true",
                        headers={"Authorization": f"Bearer {wild_ro}"},
                    )
                    assert r_set.status_code == 200
                    assert r_set.headers["content-type"] == "image/webp"
                    assert r_set.headers["x-tg-cadence-thumb"] == "true"
                    assert r_set.content == thumb_webp
                    assert client.send_read_acknowledge_calls == []
