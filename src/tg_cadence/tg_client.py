"""Telethon MTProto adapter, OTP/bot/self denylist, backfill, and ephemeral trackers (ADR 0002 & ADR 0004)."""

from __future__ import annotations

import asyncio
import inspect
import io
import json
import os
import random
import tempfile
import time
from collections import OrderedDict
from collections.abc import Awaitable, Callable, Sequence
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TypeVar

from telethon import TelegramClient, errors, events, utils
from telethon.tl import types
from telethon.tl.functions.messages import GetStickerSetRequest

from tg_cadence.config import Settings
from tg_cadence.db import ChatNotAllowedError, DenylistedChatError, SqliteStore
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    DownloadedMedia,
    MediaDownloadError,
    MediaMetadata,
    MessageOrigin,
    MessageReaction,
    MessageRecord,
    StickerRecord,
    WritePolicyError,
    is_denylisted_chat_id,
)

__all__ = [
    "DEFAULT_TYPING_TTL_SEC",
    "DenylistedChatError",
    "EphemeralState",
    "TelegramAdapter",
    "extract_media_info",
    "extract_reactions",
    "format_entity_display_name",
    "map_user_status",
    "run_interactive_auth",
]

_T = TypeVar("_T")

DEFAULT_TYPING_TTL_SEC = 6.0
DEFAULT_DAEMON_SENT_CAPACITY = 2048
DEFAULT_DAEMON_READ_ACK_TTL_SEC = 30.0
MAX_FLOOD_WAIT_RETRIES = 2
BACKFILL_PAGE_SIZE = 100
LAZY_BACKFILL_MIN_BATCH = 30

_NON_DOWNLOADABLE_MEDIA_TYPES = frozenset({"poll", "contact", "location"})
_MEDIA_UNAVAILABLE_RPC_ERRORS = tuple(
    err_cls
    for err_cls in (
        getattr(errors, "FileReferenceExpiredError", None),
        getattr(errors, "FileReferenceInvalidError", None),
        getattr(errors, "FileReferenceEmptyError", None),
        getattr(errors, "MediaEmptyError", None),
        getattr(errors, "MediaInvalidError", None),
        getattr(errors, "PhotoFileMissingError", None),
        getattr(errors, "FileIdInvalidError", None),
        getattr(errors, "MessageIdInvalidError", None),
        getattr(errors, "MessageEmptyError", None),
    )
    if err_cls is not None
)

_NON_PRIVATE_TL_TYPES = (
    types.Chat,
    types.ChatForbidden,
    types.Channel,
    types.ChannelForbidden,
    types.Community,
    types.CommunityForbidden,
)


def _resolve_session_file(session_path: Path | str) -> Path:
    expanded = Path(session_path).expanduser()
    if not str(expanded).endswith(".session"):
        return Path(f"{expanded}.session")
    return expanded


def _enforce_session_permissions(session_file: Path) -> None:
    """Enforce 0o600 permissions on Telethon .session SQLite file and sidecars."""
    for candidate in (
        session_file,
        Path(f"{session_file}-journal"),
        Path(f"{session_file}-wal"),
        Path(f"{session_file}-shm"),
    ):
        if candidate.exists():
            os.chmod(candidate, 0o600)


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


async def _disconnect_client(client: Any) -> None:
    disconnect = getattr(client, "disconnect", None)
    if callable(disconnect):
        await _maybe_await(disconnect())


def _extract_username(entity: Any) -> str | None:
    if entity is None:
        return None
    raw = getattr(entity, "username", None)
    return raw if isinstance(raw, str) and raw else None


def format_entity_display_name(
    entity: Any,
    chat_id: int,
    *,
    fallback: str | None = None,
) -> str:
    """Derive a non-empty display name from a Telethon User/entity without ever reading phone numbers."""
    if entity is not None:
        first_name = getattr(entity, "first_name", None)
        last_name = getattr(entity, "last_name", None)
        if isinstance(first_name, str) and isinstance(last_name, str):
            combined = f"{first_name.strip()} {last_name.strip()}".strip()
            if combined:
                return combined
        if isinstance(first_name, str) and first_name.strip():
            return first_name.strip()
        if isinstance(last_name, str) and last_name.strip():
            return last_name.strip()
        title = getattr(entity, "title", None)
        if isinstance(title, str) and title.strip():
            return title.strip()
        username = getattr(entity, "username", None)
        if isinstance(username, str) and username.strip():
            return f"@{username.strip()}"
    if isinstance(fallback, str) and fallback.strip():
        return fallback.strip()
    return str(chat_id)


def _datetime_to_unix(value: Any) -> int | None:
    if isinstance(value, datetime):
        dt = value if value.tzinfo is not None else value.replace(tzinfo=timezone.utc)
        return int(dt.timestamp())
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return int(value)
    return None


def map_user_status(status: Any) -> tuple[str, int | None]:
    """Map Telethon UserStatus* objects to (status_label, last_seen_unix)."""
    if isinstance(status, types.UserStatusOnline):
        return "online", None
    if isinstance(status, types.UserStatusOffline):
        return "offline", _datetime_to_unix(getattr(status, "was_online", None))
    if isinstance(status, types.UserStatusRecently):
        return "recently", None
    if isinstance(status, types.UserStatusLastWeek):
        return "last_week", None
    if isinstance(status, types.UserStatusLastMonth):
        return "last_month", None
    return "unknown", None


def _non_negative_int(value: Any) -> int | None:
    if isinstance(value, int) and not isinstance(value, bool) and value >= 0:
        return value
    return None


def _extract_photo_size_bytes(media: types.MessageMediaPhoto) -> int | None:
    photo = getattr(media, "photo", None)
    sizes = getattr(photo, "sizes", None)
    if not isinstance(sizes, (list, tuple)):
        return None
    max_size: int | None = None
    for entry in sizes:
        scalar_size = _non_negative_int(getattr(entry, "size", None))
        if scalar_size is not None:
            max_size = scalar_size if max_size is None else max(max_size, scalar_size)
        progressive_sizes = getattr(entry, "sizes", None)
        if isinstance(progressive_sizes, (list, tuple)):
            for candidate in progressive_sizes:
                prog_size = _non_negative_int(candidate)
                if prog_size is not None:
                    max_size = prog_size if max_size is None else max(max_size, prog_size)
    return max_size


def _non_empty_media_meta(meta: MediaMetadata) -> MediaMetadata | None:
    if any(
        value is not None
        for value in (
            meta.duration_sec,
            meta.file_name,
            meta.mime_type,
            meta.sticker_emoji,
            meta.sticker_id,
            meta.sticker_set_name,
            meta.sticker_animated,
            meta.size_bytes,
        )
    ):
        return meta
    return None


def _compute_sticker_animated(
    *,
    is_animated_attr: bool,
    mime_type: str | None,
    file_name: str | None,
) -> bool:
    mime_lower = (mime_type or "").lower()
    name_lower = (file_name or "").lower()
    return bool(
        is_animated_attr
        or mime_lower in ("application/x-tgsticker", "video/webm")
        or name_lower.endswith((".tgs", ".webm"))
    )


def extract_media_info(media: Any) -> tuple[str | None, MediaMetadata | None]:
    """Extract metadata-only media kind and attributes without downloading media bytes (ADR 0002 §5)."""
    if media is None or isinstance(media, (types.MessageMediaEmpty, types.MessageMediaWebPage)):
        return None, None

    if isinstance(media, types.MessageMediaPhoto):
        photo_size = _extract_photo_size_bytes(media)
        if photo_size is not None:
            return "photo", MediaMetadata(size_bytes=photo_size)
        return "photo", None

    if isinstance(media, types.MessageMediaDocument):
        doc = getattr(media, "document", None)
        mime_type_raw = getattr(doc, "mime_type", None) if doc is not None else None
        mime_type = mime_type_raw if isinstance(mime_type_raw, str) and mime_type_raw else None
        size_bytes = _non_negative_int(getattr(doc, "size", None)) if doc is not None else None
        attributes = getattr(doc, "attributes", None) or []

        is_sticker = False
        sticker_emoji: str | None = None
        sticker_set_name: str | None = None
        is_audio = False
        is_voice = False
        audio_duration: int | float | None = None
        is_video = False
        is_round_video = False
        video_duration: int | float | None = None
        is_animated = False
        file_name: str | None = None

        for attr in attributes:
            if isinstance(attr, types.DocumentAttributeSticker):
                is_sticker = True
                alt = getattr(attr, "alt", None)
                if isinstance(alt, str) and alt:
                    sticker_emoji = alt
                stickerset = getattr(attr, "stickerset", None)
                short_name = getattr(stickerset, "short_name", None)
                if isinstance(short_name, str) and short_name.strip():
                    sticker_set_name = short_name.strip()
            elif isinstance(attr, types.DocumentAttributeAudio):
                is_audio = True
                if getattr(attr, "voice", False) is True:
                    is_voice = True
                dur = getattr(attr, "duration", None)
                if isinstance(dur, (int, float)) and not isinstance(dur, bool):
                    audio_duration = dur
            elif isinstance(attr, types.DocumentAttributeVideo):
                is_video = True
                if getattr(attr, "round_message", False) is True:
                    is_round_video = True
                dur = getattr(attr, "duration", None)
                if isinstance(dur, (int, float)) and not isinstance(dur, bool):
                    video_duration = dur
            elif isinstance(attr, types.DocumentAttributeAnimated):
                is_animated = True
            elif isinstance(attr, types.DocumentAttributeFilename):
                raw_name = getattr(attr, "file_name", None)
                if isinstance(raw_name, str) and raw_name:
                    file_name = raw_name

        if is_sticker:
            doc_id = getattr(doc, "id", None) if doc is not None else None
            sticker_id = (
                f"tg_doc_{doc_id}"
                if isinstance(doc_id, int) and not isinstance(doc_id, bool) and doc_id > 0
                else None
            )
            sticker_animated = _compute_sticker_animated(
                is_animated_attr=is_animated,
                mime_type=mime_type,
                file_name=file_name,
            )
            meta = MediaMetadata(
                sticker_emoji=sticker_emoji,
                sticker_id=sticker_id,
                sticker_set_name=sticker_set_name,
                sticker_animated=sticker_animated,
                mime_type=mime_type,
                size_bytes=size_bytes,
            )
            return "sticker", _non_empty_media_meta(meta)
        if is_voice:
            meta = MediaMetadata(
                duration_sec=audio_duration, mime_type=mime_type, size_bytes=size_bytes
            )
            return "voice", _non_empty_media_meta(meta)
        if is_round_video:
            meta = MediaMetadata(
                duration_sec=video_duration, mime_type=mime_type, size_bytes=size_bytes
            )
            return "video_note", _non_empty_media_meta(meta)
        if is_animated:
            meta = MediaMetadata(
                duration_sec=video_duration, mime_type=mime_type, size_bytes=size_bytes
            )
            return "gif", _non_empty_media_meta(meta)
        if is_audio:
            meta = MediaMetadata(
                duration_sec=audio_duration,
                file_name=file_name,
                mime_type=mime_type,
                size_bytes=size_bytes,
            )
            return "audio", _non_empty_media_meta(meta)
        if is_video:
            meta = MediaMetadata(
                duration_sec=video_duration,
                file_name=file_name,
                mime_type=mime_type,
                size_bytes=size_bytes,
            )
            return "video", _non_empty_media_meta(meta)

        meta = MediaMetadata(file_name=file_name, mime_type=mime_type, size_bytes=size_bytes)
        return "document", _non_empty_media_meta(meta)

    if isinstance(media, types.MessageMediaPoll):
        return "poll", None
    if isinstance(media, types.MessageMediaContact):
        return "contact", None
    if isinstance(
        media,
        (types.MessageMediaGeo, types.MessageMediaGeoLive, types.MessageMediaVenue),
    ):
        return "location", None

    return "media", None


def extract_reactions(raw_reactions: Any) -> list[MessageReaction]:
    """Extract MessageReaction entries from a Telethon MessageReactions object (ADR 0002 §4)."""
    if raw_reactions is None:
        return []
    results = getattr(raw_reactions, "results", None)
    if not results:
        return []

    reactions: list[MessageReaction] = []
    for item in results:
        reaction_obj = getattr(item, "reaction", None)
        emoji: str | None = None
        if isinstance(reaction_obj, types.ReactionEmoji):
            emoticon = getattr(reaction_obj, "emoticon", None)
            if isinstance(emoticon, str) and emoticon:
                emoji = emoticon
        elif isinstance(reaction_obj, types.ReactionCustomEmoji):
            doc_id = getattr(reaction_obj, "document_id", None)
            if isinstance(doc_id, int) and not isinstance(doc_id, bool):
                emoji = f"custom:{doc_id}"
        else:
            emoticon = getattr(reaction_obj, "emoticon", None)
            doc_id = getattr(reaction_obj, "document_id", None)
            if isinstance(emoticon, str) and emoticon:
                emoji = emoticon
            elif isinstance(doc_id, int) and not isinstance(doc_id, bool):
                emoji = f"custom:{doc_id}"

        if emoji is None:
            continue

        count = getattr(item, "count", None)
        if isinstance(count, bool) or not isinstance(count, int) or count < 1:
            continue

        chosen_order = getattr(item, "chosen_order", None)
        chosen = chosen_order is not None and not isinstance(chosen_order, bool)
        reactions.append(MessageReaction(emoji=emoji, count=count, chosen=chosen))

    return reactions


class EphemeralState:
    """In-memory typing, daemon-sent LRU, daemon read-ack, and owner activity trackers (ADR 0004 §1)."""

    def __init__(
        self,
        *,
        owner_active_window_sec: int = 300,
        human_takeover_cooldown_sec: int = 5,
        typing_ttl_sec: float = DEFAULT_TYPING_TTL_SEC,
        daemon_sent_capacity: int = DEFAULT_DAEMON_SENT_CAPACITY,
        daemon_read_ack_ttl_sec: float = DEFAULT_DAEMON_READ_ACK_TTL_SEC,
        monotonic_fn: Callable[[], float] = time.monotonic,
        wall_time_fn: Callable[[], float] = time.time,
    ) -> None:
        if owner_active_window_sec < 1:
            raise ValueError("owner_active_window_sec must be >= 1")
        if human_takeover_cooldown_sec < 1:
            raise ValueError("human_takeover_cooldown_sec must be >= 1")
        if daemon_sent_capacity < 1:
            raise ValueError("daemon_sent_capacity must be >= 1")

        self._owner_active_window_sec = owner_active_window_sec
        self._human_takeover_cooldown_sec = human_takeover_cooldown_sec
        self._typing_ttl_sec = typing_ttl_sec
        self._daemon_sent_capacity = daemon_sent_capacity
        self._daemon_read_ack_ttl_sec = daemon_read_ack_ttl_sec
        self._monotonic = monotonic_fn
        self._wall_time = wall_time_fn

        self.typing_until: dict[int, float] = {}
        self.daemon_sent_msg_ids: OrderedDict[tuple[int, int], None] = OrderedDict()
        # Cadence Protocol v1.5 §4.1: bounded LRU and in-flight markers for suppressed-cooldown Dashboard sends.
        self.suppressed_human_sent_msg_ids: OrderedDict[tuple[int, int], None] = OrderedDict()
        self._inflight_suppressed_human_sends: dict[int, list[tuple[int, str]]] = {}
        self._inflight_suppressed_seq: int = 0
        # Maps chat_id -> list of (max_id, monotonic_deadline) for short-lived daemon read-ack suppression.
        self._daemon_read_acks: dict[int, list[tuple[int, float]]] = {}
        self.last_chat_human_activity_at: dict[int, float] = {}
        self._last_chat_human_activity_wall: dict[int, int] = {}
        self._last_global_human_activity_mono: float | None = None
        self.last_global_human_activity_at: int | None = None

    def mark_typing(self, chat_id: int) -> None:
        """Record active peer typing/recording for chat_id with a 6s monotonic TTL."""
        self.typing_until[chat_id] = self._monotonic() + self._typing_ttl_sec

    def clear_typing(self, chat_id: int) -> None:
        """Clear active peer typing state for chat_id."""
        self.typing_until.pop(chat_id, None)

    def _prune_expired_typing(self, now_mono: float) -> None:
        expired = [cid for cid, deadline in self.typing_until.items() if deadline <= now_mono]
        for cid in expired:
            del self.typing_until[cid]

    def is_typing(self, chat_id: int) -> bool:
        """Return True if chat_id has an unexpired typing indicator, pruning expired entries."""
        now_mono = self._monotonic()
        self._prune_expired_typing(now_mono)
        return chat_id in self.typing_until

    def _record_lru_msg_id(
        self,
        cache: OrderedDict[tuple[int, int], None],
        chat_id: int,
        msg_id: int,
    ) -> None:
        key = (chat_id, msg_id)
        if key in cache:
            cache.move_to_end(key)
        else:
            cache[key] = None
            while len(cache) > self._daemon_sent_capacity:
                cache.popitem(last=False)

    @staticmethod
    def _has_lru_msg_id(
        cache: OrderedDict[tuple[int, int], None],
        chat_id: int,
        msg_id: int,
    ) -> bool:
        key = (chat_id, msg_id)
        if key in cache:
            cache.move_to_end(key)
            return True
        return False

    def record_daemon_sent(self, chat_id: int, msg_id: int) -> None:
        """Record a daemon-sent (chat_id, msg_id) pair in the bounded 2048-entry LRU."""
        self._record_lru_msg_id(self.daemon_sent_msg_ids, chat_id, msg_id)

    def is_daemon_sent(self, chat_id: int, msg_id: int) -> bool:
        """Return True if (chat_id, msg_id) was recorded as daemon-sent."""
        return self._has_lru_msg_id(self.daemon_sent_msg_ids, chat_id, msg_id)

    def record_suppressed_human_sent(self, chat_id: int, msg_id: int) -> None:
        """Record a suppressed-cooldown Dashboard human send (chat_id, msg_id) in the bounded LRU."""
        self._record_lru_msg_id(self.suppressed_human_sent_msg_ids, chat_id, msg_id)

    def is_suppressed_human_sent(self, chat_id: int, msg_id: int) -> bool:
        """Return True if (chat_id, msg_id) was sent with suppress_takeover_cooldown=True."""
        return self._has_lru_msg_id(self.suppressed_human_sent_msg_ids, chat_id, msg_id)

    def begin_suppressed_human_send(self, chat_id: int, text: str) -> tuple[int, int]:
        """Register an in-flight suppressed-cooldown send so immediate MTProto echoes do not trigger takeover."""
        self._inflight_suppressed_seq += 1
        seq = self._inflight_suppressed_seq
        self._inflight_suppressed_human_sends.setdefault(chat_id, []).append((seq, text))
        return (chat_id, seq)

    def end_suppressed_human_send(self, token: tuple[int, int]) -> None:
        """Release an in-flight suppressed-cooldown send registration."""
        chat_id, seq = token
        entries = self._inflight_suppressed_human_sends.get(chat_id)
        if not entries:
            return
        remaining = [(entry_seq, entry_text) for entry_seq, entry_text in entries if entry_seq != seq]
        if remaining:
            self._inflight_suppressed_human_sends[chat_id] = remaining
        else:
            self._inflight_suppressed_human_sends.pop(chat_id, None)

    def match_inflight_suppressed_human_send(self, chat_id: int, text: str | None) -> bool:
        """Return True if an active in-flight suppressed-cooldown send for chat_id matches text."""
        if text is None:
            return False
        entries = self._inflight_suppressed_human_sends.get(chat_id)
        if not entries:
            return False
        return any(entry_text == text for _, entry_text in entries)

    def _prune_expired_read_acks(self, now_mono: float) -> None:
        empty_chats: list[int] = []
        for cid, entries in self._daemon_read_acks.items():
            live = [(max_id, deadline) for max_id, deadline in entries if deadline > now_mono]
            if live:
                self._daemon_read_acks[cid] = live
            else:
                empty_chats.append(cid)
        for cid in empty_chats:
            del self._daemon_read_acks[cid]

    def record_daemon_read_ack(self, chat_id: int, max_id: int) -> None:
        """Record a short-lived marker so daemon send_read_acknowledge does not trigger human takeover."""
        now_mono = self._monotonic()
        self._prune_expired_read_acks(now_mono)
        deadline = now_mono + self._daemon_read_ack_ttl_sec
        self._daemon_read_acks.setdefault(chat_id, []).append((max_id, deadline))

    def is_daemon_read_ack(self, chat_id: int, max_id: int) -> bool:
        """Return True if an unexpired daemon read-ack marker covers UpdateReadHistoryInbox(max_id)."""
        now_mono = self._monotonic()
        self._prune_expired_read_acks(now_mono)
        entries = self._daemon_read_acks.get(chat_id)
        if not entries:
            return False
        return any(max_id <= acked_max_id for acked_max_id, _ in entries)

    def record_human_activity(self, chat_id: int, *, wall_ts: int | None = None) -> None:
        """Update global owner activity and per-chat human takeover trackers (ADR 0004 §1)."""
        mono_now = self._monotonic()
        ts = int(self._wall_time()) if wall_ts is None else int(wall_ts)
        self._last_global_human_activity_mono = mono_now
        if self.last_global_human_activity_at is None or ts > self.last_global_human_activity_at:
            self.last_global_human_activity_at = ts
        self.last_chat_human_activity_at[chat_id] = mono_now
        prev_wall = self._last_chat_human_activity_wall.get(chat_id)
        if prev_wall is None or ts > prev_wall:
            self._last_chat_human_activity_wall[chat_id] = ts

    @property
    def owner_active_recently(self) -> bool:
        """Return True if non-daemon owner activity occurred within owner_active_window_sec."""
        if self._last_global_human_activity_mono is None:
            return False
        return (self._monotonic() - self._last_global_human_activity_mono) < self._owner_active_window_sec

    def human_takeover_until(
        self,
        chat_id: int,
        persisted_last_human_activity_at: int | None = None,
    ) -> int | None:
        """Return Unix epoch seconds when the mechanical takeover fuse expires, or None if inactive (Cadence Protocol v1.6)."""
        until_candidates: list[int] = []
        mono_ts = self.last_chat_human_activity_at.get(chat_id)
        if mono_ts is not None:
            elapsed = self._monotonic() - mono_ts
            if elapsed < self._human_takeover_cooldown_sec:
                wall_base = self._last_chat_human_activity_wall.get(chat_id)
                if wall_base is not None:
                    until_candidates.append(int(wall_base + self._human_takeover_cooldown_sec))
                else:
                    remaining = self._human_takeover_cooldown_sec - elapsed
                    until_candidates.append(int(self._wall_time() + remaining))
        if persisted_last_human_activity_at is not None:
            wall_now = int(self._wall_time())
            if (wall_now - persisted_last_human_activity_at) < self._human_takeover_cooldown_sec:
                until_candidates.append(
                    int(persisted_last_human_activity_at + self._human_takeover_cooldown_sec)
                )
        return max(until_candidates) if until_candidates else None

    def human_active_in_chat_recently(
        self,
        chat_id: int,
        persisted_last_human_activity_at: int | None = None,
    ) -> bool:
        """Return True if the owner was manually active in chat_id within human_takeover_cooldown_sec."""
        return self.human_takeover_until(chat_id, persisted_last_human_activity_at) is not None


async def run_interactive_auth(
    settings: Settings,
    *,
    client: Any | None = None,
) -> tuple[int, str | None, str]:
    """Perform interactive one-time Telethon login, enforce 0o600 permissions, and verify owner_user_id."""
    api_id, api_hash = settings.require_telethon_credentials()
    session_file = _resolve_session_file(settings.session_path)
    session_file.parent.mkdir(parents=True, exist_ok=True)
    os.chmod(session_file.parent, 0o700)

    # Pre-create the session file with mode 0o600 so auth keys are never exposed at default umask.
    if not session_file.exists():
        fd = os.open(session_file, os.O_CREAT | os.O_RDWR, 0o600)
        os.close(fd)
    _enforce_session_permissions(session_file)

    tg = client if client is not None else TelegramClient(str(session_file), api_id, api_hash)
    _enforce_session_permissions(session_file)

    try:
        await _maybe_await(tg.start())
        _enforce_session_permissions(session_file)

        me = await _maybe_await(tg.get_me())
        if me is None or not isinstance(getattr(me, "id", None), int) or isinstance(me.id, bool):
            raise RuntimeError("Failed to fetch authenticated Telegram user profile via get_me()")

        if settings.owner_user_id is not None and settings.owner_user_id != me.id:
            raise ValueError(
                f"Configured OWNER_USER_ID ({settings.owner_user_id}) does not match "
                f"authenticated Telegram user ({me.id})"
            )

        username = _extract_username(me)
        display_name = format_entity_display_name(me, me.id)
        return me.id, username, display_name
    finally:
        try:
            await _disconnect_client(tg)
        finally:
            _enforce_session_permissions(session_file)


class _MediaCache:
    """Short-lived, bounded, private (0o700/0o600) disk cache for downloaded media blobs (ADR 0002 §5)."""

    def __init__(
        self,
        cache_dir: Path,
        *,
        ttl_sec: int,
        max_bytes: int,
    ) -> None:
        self._cache_dir = cache_dir
        self._ttl_sec = ttl_sec
        self._max_bytes = max_bytes

    @property
    def enabled(self) -> bool:
        return self._ttl_sec > 0 and self._max_bytes > 0

    def _paths(self, chat_id: int, msg_id: int, thumb_only: bool) -> tuple[Path, Path]:
        variant = "thumb" if thumb_only else "full"
        stem = f"{chat_id}_{msg_id}_{variant}"
        return self._cache_dir / f"{stem}.bin", self._cache_dir / f"{stem}.json"

    def _ensure_dir(self) -> None:
        self._cache_dir.mkdir(parents=True, exist_ok=True)
        os.chmod(self._cache_dir, 0o700)

    @staticmethod
    def _remove_pair(data_path: Path, meta_path: Path) -> None:
        data_path.unlink(missing_ok=True)
        meta_path.unlink(missing_ok=True)

    def _write_private_file(self, target_path: Path, content: bytes) -> None:
        fd, tmp_name = tempfile.mkstemp(prefix=".tmp-", dir=str(self._cache_dir))
        tmp_path = Path(tmp_name)
        try:
            os.chmod(tmp_path, 0o600)
            with os.fdopen(fd, "wb") as handle:
                handle.write(content)
            os.chmod(tmp_path, 0o600)
            os.replace(tmp_path, target_path)
            os.chmod(target_path, 0o600)
        except Exception:
            tmp_path.unlink(missing_ok=True)
            raise

    def evict_message(self, chat_id: int, msg_id: int) -> None:
        if not self._cache_dir.is_dir():
            return
        for thumb_only in (False, True):
            data_path, meta_path = self._paths(chat_id, msg_id, thumb_only)
            self._remove_pair(data_path, meta_path)

    def evict_msg_id_any_chat(self, msg_id: int) -> None:
        if not self._cache_dir.is_dir():
            return
        for variant in ("full", "thumb"):
            for candidate in self._cache_dir.glob(f"*_{msg_id}_{variant}.*"):
                if candidate.suffix in (".bin", ".json"):
                    candidate.unlink(missing_ok=True)

    def get(
        self,
        chat_id: int,
        msg_id: int,
        *,
        thumb_only: bool,
        now_wall: float,
    ) -> DownloadedMedia | None:
        if not self.enabled:
            return None
        data_path, meta_path = self._paths(chat_id, msg_id, thumb_only)
        if not data_path.is_file() or not meta_path.is_file():
            self._remove_pair(data_path, meta_path)
            return None

        try:
            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            if not isinstance(meta, dict):
                raise ValueError("Invalid media cache metadata")
            if meta.get("chat_id") != chat_id or meta.get("msg_id") != msg_id:
                raise ValueError("Cache key mismatch")
            if bool(meta.get("is_thumb")) is not thumb_only:
                raise ValueError("Cache thumb flag mismatch")
            cached_at = float(meta["cached_at"])
            expected_size = int(meta["size_bytes"])
            media_type = str(meta["media_type"])
            mime_type = str(meta["mime_type"])
            raw_file_name = meta.get("file_name")
            if raw_file_name is not None and not isinstance(raw_file_name, str):
                raise ValueError("Invalid cached file_name")
        except (OSError, ValueError, TypeError, KeyError):
            self._remove_pair(data_path, meta_path)
            return None

        if (now_wall - cached_at) >= self._ttl_sec:
            self._remove_pair(data_path, meta_path)
            return None

        try:
            data = data_path.read_bytes()
        except OSError:
            self._remove_pair(data_path, meta_path)
            return None

        if len(data) != expected_size:
            self._remove_pair(data_path, meta_path)
            return None

        return DownloadedMedia(
            chat_id=chat_id,
            msg_id=msg_id,
            media_type=media_type,
            mime_type=mime_type,
            file_name=raw_file_name,
            size_bytes=len(data),
            is_thumb=thumb_only,
            data=data,
        )

    def put(self, media: DownloadedMedia, *, now_wall: float) -> None:
        if not self.enabled:
            return
        new_size = len(media.data)
        if new_size > self._max_bytes:
            return

        self._ensure_dir()
        data_path, meta_path = self._paths(media.chat_id, media.msg_id, media.is_thumb)
        self._remove_pair(data_path, meta_path)

        live_entries: list[tuple[float, str, int, Path, Path]] = []
        total_bytes = 0
        for meta_candidate in list(self._cache_dir.glob("*.json")):
            if meta_candidate.name.startswith("."):
                continue
            bin_candidate = meta_candidate.with_suffix(".bin")
            if not bin_candidate.is_file():
                meta_candidate.unlink(missing_ok=True)
                continue
            try:
                meta = json.loads(meta_candidate.read_text(encoding="utf-8"))
                cached_at = float(meta["cached_at"])
                bin_size = bin_candidate.stat().st_size
            except (OSError, ValueError, TypeError, KeyError):
                self._remove_pair(bin_candidate, meta_candidate)
                continue
            if (now_wall - cached_at) >= self._ttl_sec:
                self._remove_pair(bin_candidate, meta_candidate)
                continue
            live_entries.append((cached_at, meta_candidate.stem, bin_size, bin_candidate, meta_candidate))
            total_bytes += bin_size

        for bin_candidate in list(self._cache_dir.glob("*.bin")):
            if bin_candidate.name.startswith("."):
                continue
            if not bin_candidate.with_suffix(".json").is_file():
                bin_candidate.unlink(missing_ok=True)

        # Evict oldest-first so total cached bytes stay within media_cache_max_bytes.
        live_entries.sort(key=lambda item: (item[0], item[1]))
        for _, _, bin_size, bin_candidate, meta_candidate in live_entries:
            if total_bytes + new_size <= self._max_bytes:
                break
            self._remove_pair(bin_candidate, meta_candidate)
            total_bytes -= bin_size

        if total_bytes + new_size > self._max_bytes:
            return

        meta_payload = json.dumps(
            {
                "chat_id": media.chat_id,
                "msg_id": media.msg_id,
                "media_type": media.media_type,
                "mime_type": media.mime_type,
                "file_name": media.file_name,
                "size_bytes": new_size,
                "is_thumb": media.is_thumb,
                "cached_at": now_wall,
            },
            separators=(",", ":"),
            ensure_ascii=False,
        ).encode("utf-8")
        self._write_private_file(data_path, media.data)
        self._write_private_file(meta_path, meta_payload)


DEFAULT_STICKER_MEDIA_CACHE_ENTRIES = 200
DEFAULT_STICKER_MEDIA_CACHE_MAX_BYTES = 10 * 1024 * 1024


class _StickerMediaCache:
    """Bounded in-memory LRU cache for immutable sticker media bytes keyed by (sticker_id, want_thumb)."""

    def __init__(
        self,
        *,
        max_entries: int = DEFAULT_STICKER_MEDIA_CACHE_ENTRIES,
        max_bytes: int = DEFAULT_STICKER_MEDIA_CACHE_MAX_BYTES,
    ) -> None:
        self._max_entries = max(0, max_entries)
        self._max_bytes = max(0, max_bytes)
        self._entries: OrderedDict[tuple[str, bool], DownloadedMedia] = OrderedDict()
        self._total_bytes = 0

    def get(self, key: tuple[str, bool]) -> DownloadedMedia | None:
        item = self._entries.get(key)
        if item is None:
            return None
        self._entries.move_to_end(key)
        return item

    def put(self, key: tuple[str, bool], item: DownloadedMedia) -> None:
        if self._max_entries <= 0 or self._max_bytes <= 0:
            return
        item_size = len(item.data)
        if item_size > self._max_bytes:
            return
        existing = self._entries.pop(key, None)
        if existing is not None:
            self._total_bytes -= len(existing.data)
        while self._entries and (
            len(self._entries) >= self._max_entries
            or (self._total_bytes + item_size) > self._max_bytes
        ):
            _, evicted = self._entries.popitem(last=False)
            self._total_bytes -= len(evicted.data)
        self._entries[key] = item
        self._total_bytes += item_size


class TelegramAdapter:
    """Single-process Telethon MTProto mirror, denylist firewall, backfill, and live tracker."""

    def __init__(
        self,
        settings: Settings,
        store: SqliteStore,
        *,
        client: Any | None = None,
        sleep_fn: Callable[[float], Awaitable[Any]] = asyncio.sleep,
        monotonic_fn: Callable[[], float] = time.monotonic,
        wall_time_fn: Callable[[], float] = time.time,
    ) -> None:
        self.settings = settings
        self.store = store
        self._injected_client = client
        self._client: Any | None = None
        self._connected = False
        self._sleep = sleep_fn
        self._monotonic = monotonic_fn
        self._wall_time = wall_time_fn

        self.ephemeral = EphemeralState(
            owner_active_window_sec=settings.owner_active_window_sec,
            human_takeover_cooldown_sec=settings.human_takeover_cooldown_sec,
            monotonic_fn=monotonic_fn,
            wall_time_fn=wall_time_fn,
        )

        self._me_id: int | None = None
        self._owner_status: str = "unknown"
        self._peer_presence: dict[int, tuple[str, int | None]] = {}
        self._known_human_ids: set[int] = set()
        self._known_bot_ids: set[int] = set()
        self._known_non_private_ids: set[int] = set()
        self._backfill_exhausted: set[int] = set()
        self._sticker_set_names: dict[int, str | None] = {}
        self._media_semaphore = asyncio.Semaphore(settings.media_download_concurrency)
        self._media_cache = _MediaCache(
            settings.resolved_media_cache_dir(),
            ttl_sec=settings.media_cache_ttl_sec,
            max_bytes=settings.media_cache_max_bytes,
        )
        self._sticker_media_cache = _StickerMediaCache()

        self._handlers: list[tuple[Callable[..., Any], Any]] = []
        self._peer_message_callbacks: list[Callable[[int, MessageRecord], Any]] = []
        self._peer_message_edited_callbacks: list[
            Callable[[int, MessageRecord, str | None], Any]
        ] = []
        self._peer_typing_callbacks: list[Callable[[int, bool, float], Any]] = []
        self._human_takeover_callbacks: list[Callable[[int, str], Any]] = []

    async def __aenter__(self) -> TelegramAdapter:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    @property
    def client(self) -> Any:
        """Return the connected Telethon client or raise RuntimeError."""
        return self._require_client()

    @property
    def owner_user_id(self) -> int | None:
        """Effective authenticated owner user ID (or configured owner_user_id before connect)."""
        if self._me_id is not None:
            return self._me_id
        return self.settings.owner_user_id

    @property
    def owner_active_recently(self) -> bool:
        """Return True when manual owner activity occurred inside owner_active_window_sec."""
        return self.ephemeral.owner_active_recently

    @property
    def owner_status(self) -> str:
        """Cached Telegram status string for the authenticated owner account."""
        return self._owner_status

    def is_typing(self, chat_id: int) -> bool:
        """Return True if peer chat_id has an active typing indicator."""
        if self._is_blocked_chat_id(chat_id):
            return False
        return self.ephemeral.is_typing(chat_id)

    def human_active_in_chat_recently(
        self,
        chat_id: int,
        persisted_last_human_activity_at: int | None = None,
    ) -> bool:
        """Return True if human takeover cooldown is active for chat_id."""
        return self.ephemeral.human_active_in_chat_recently(
            chat_id, persisted_last_human_activity_at
        )

    def human_takeover_until(
        self,
        chat_id: int,
        persisted_last_human_activity_at: int | None = None,
    ) -> int | None:
        """Return Unix epoch seconds when the mechanical takeover fuse expires, or None if inactive (Cadence Protocol v1.6)."""
        return self.ephemeral.human_takeover_until(
            chat_id, persisted_last_human_activity_at
        )

    def get_peer_presence(self, chat_id: int) -> tuple[str, int | None]:
        """Return cached (online_status, last_seen_unix) for chat_id."""
        if self._is_blocked_chat_id(chat_id):
            return "unknown", None
        return self._peer_presence.get(chat_id, ("unknown", None))

    def record_daemon_sent(self, chat_id: int, msg_id: int) -> None:
        """Record a daemon-sent message ID in EphemeralState before NewMessage arrives."""
        self.ephemeral.record_daemon_sent(chat_id, msg_id)

    def record_suppressed_human_sent(self, chat_id: int, msg_id: int) -> None:
        """Record a suppressed-cooldown human send ID in EphemeralState before NewMessage arrives."""
        self.ephemeral.record_suppressed_human_sent(chat_id, msg_id)

    def record_daemon_read_ack(self, chat_id: int, max_id: int) -> None:
        """Record a daemon-initiated send_read_acknowledge marker in EphemeralState."""
        self.ephemeral.record_daemon_read_ack(chat_id, max_id)

    async def _latest_unread_incoming_msg_id(
        self,
        chat_id: int,
        read_inbox_max_id: int,
    ) -> int | None:
        conn = self.store.connection
        async with conn.execute(
            """
            SELECT MAX(msg_id) AS max_unread_msg_id
            FROM messages
            WHERE chat_id = ?
              AND is_outgoing = 0
              AND msg_id > ?
              AND deleted_at IS NULL
            """,
            (chat_id, read_inbox_max_id),
        ) as cur:
            row = await cur.fetchone()
        if row is None or row["max_unread_msg_id"] is None:
            return None
        return int(row["max_unread_msg_id"])

    async def send_human_message(
        self,
        chat_id: int,
        text: str,
        *,
        reply_to_msg_id: int | None = None,
        mark_read: bool = True,
        suppress_takeover_cooldown: bool = True,
    ) -> MessageRecord:
        """Send a single synchronous owner message via MTProto, mirror origin='human', and manage takeover cooldown (Cadence Protocol v1.5 §4.1)."""
        if isinstance(chat_id, bool) or not isinstance(chat_id, int):
            raise ValueError("chat_id must be an integer")
        if not isinstance(text, str) or not text.strip():
            raise ValueError("text must be a non-empty string")
        if reply_to_msg_id is not None and (
            isinstance(reply_to_msg_id, bool)
            or not isinstance(reply_to_msg_id, int)
            or reply_to_msg_id <= 0
        ):
            raise ValueError("reply_to_msg_id must be a positive integer")
        if not isinstance(mark_read, bool):
            raise ValueError("mark_read must be a boolean")
        if not isinstance(suppress_takeover_cooldown, bool):
            raise ValueError("suppress_takeover_cooldown must be a boolean")

        self._raise_if_disallowed_chat(chat_id)
        client = self._require_client()
        if await self._is_blocked_peer_id(chat_id):
            raise DenylistedChatError(f"chat_id={chat_id} is denylisted or non-private")

        if mark_read:
            contact = await self.store.get_contact(chat_id)
            read_inbox_max_id = contact.read_inbox_max_id if contact is not None else 0
            max_unread_id = await self._latest_unread_incoming_msg_id(chat_id, read_inbox_max_id)
            if max_unread_id is not None and max_unread_id > read_inbox_max_id:
                # Suppress read-receipt takeover side-effect so mark_read never emits a spurious read_receipt lockout.
                self.ephemeral.record_daemon_read_ack(chat_id, max_unread_id)
                await self._call_rpc(
                    client.send_read_acknowledge,
                    chat_id,
                    max_id=max_unread_id,
                )
                await self.store.advance_read_inbox_max_id(
                    chat_id,
                    max_unread_id,
                    now=self._now_ts(),
                )

        inflight_token = (
            self.ephemeral.begin_suppressed_human_send(chat_id, text)
            if suppress_takeover_cooldown
            else None
        )
        try:
            sent_msg = await self._call_rpc(
                client.send_message,
                chat_id,
                text,
                reply_to=reply_to_msg_id,
            )
            msg_id = getattr(sent_msg, "id", None)
            if isinstance(msg_id, bool) or not isinstance(msg_id, int) or msg_id <= 0:
                raise RuntimeError(
                    f"client.send_message returned invalid message id {msg_id!r} for chat_id={chat_id}"
                )
            if suppress_takeover_cooldown:
                # Register synchronously before any await so MTProto outgoing echo cannot flip human takeover.
                self.ephemeral.record_suppressed_human_sent(chat_id, msg_id)
        finally:
            if inflight_token is not None:
                self.ephemeral.end_suppressed_human_send(inflight_token)

        now_ts = self._now_ts()
        msg_ts = _datetime_to_unix(getattr(sent_msg, "date", None))
        if msg_ts is None:
            msg_ts = now_ts
        sender_id = getattr(sent_msg, "sender_id", None)
        if isinstance(sender_id, bool) or not isinstance(sender_id, int):
            sender_id = self.owner_user_id

        record = MessageRecord(
            chat_id=chat_id,
            msg_id=msg_id,
            sender_id=sender_id,
            is_outgoing=True,
            origin="human",
            text=text,
            reply_to_msg_id=reply_to_msg_id,
            timestamp=msg_ts,
            ingested_at=now_ts,
        )
        await self.store.upsert_message(record)

        if suppress_takeover_cooldown:
            await self.store.record_human_activity(
                chat_id,
                msg_ts,
                is_human_message=True,
                update_takeover_cooldown=False,
                now=now_ts,
            )
        else:
            self.ephemeral.record_human_activity(chat_id, wall_ts=msg_ts)
            await self.store.record_human_activity(
                chat_id,
                msg_ts,
                is_human_message=True,
                update_takeover_cooldown=True,
                now=now_ts,
            )
            await self._invoke_callbacks(self._human_takeover_callbacks, chat_id, "outgoing_message")

        return record

    async def _refresh_sticker_file_reference(
        self,
        client: Any,
        record: StickerRecord,
    ) -> StickerRecord | None:
        """Fetch source message once to refresh an expired Telegram sticker file_reference (Cadence Protocol v1.8)."""
        if (
            record.source_chat_id is None
            or record.source_msg_id is None
            or self._is_blocked_chat_id(record.source_chat_id)
        ):
            return None

        raw_msg = await self._call_rpc(
            client.get_messages,
            record.source_chat_id,
            ids=record.source_msg_id,
        )
        if isinstance(raw_msg, (list, tuple)):
            live_msg = raw_msg[0] if raw_msg else None
        else:
            live_msg = raw_msg
        if live_msg is None or isinstance(live_msg, (types.MessageEmpty, types.MessageService)):
            return None

        live_media = getattr(live_msg, "media", None)
        live_doc = getattr(live_media, "document", None) if live_media is not None else None
        if live_doc is None:
            return None

        raw_ref = getattr(live_doc, "file_reference", None)
        if not isinstance(raw_ref, (bytes, bytearray)) or len(raw_ref) == 0:
            return None

        refreshed_doc_id = getattr(live_doc, "id", record.document_id)
        if (
            isinstance(refreshed_doc_id, bool)
            or not isinstance(refreshed_doc_id, int)
            or refreshed_doc_id <= 0
        ):
            refreshed_doc_id = record.document_id
        refreshed_access_hash = getattr(live_doc, "access_hash", record.access_hash)
        if isinstance(refreshed_access_hash, bool) or not isinstance(refreshed_access_hash, int):
            refreshed_access_hash = record.access_hash

        refreshed = record.model_copy(
            update={
                "document_id": refreshed_doc_id,
                "access_hash": refreshed_access_hash,
                "file_reference": bytes(raw_ref),
                "updated_at": self._now_ts(),
            }
        )
        return await self.store.upsert_sticker(refreshed)

    async def send_sticker(
        self,
        chat_id: int,
        sticker_id: str,
        *,
        reply_to_msg_id: int | None = None,
    ) -> int:
        """Send a mirrored sticker natively via InputDocument, auto-refreshing expired file_reference once (Cadence Protocol v1.8)."""
        if isinstance(chat_id, bool) or not isinstance(chat_id, int):
            raise ValueError("chat_id must be an integer")
        if not isinstance(sticker_id, str) or not sticker_id.strip():
            raise ValueError("sticker_id must be a non-empty string")
        cleaned_sticker_id = sticker_id.strip()
        if reply_to_msg_id is not None and (
            isinstance(reply_to_msg_id, bool)
            or not isinstance(reply_to_msg_id, int)
            or reply_to_msg_id <= 0
        ):
            raise ValueError("reply_to_msg_id must be a positive integer")

        self._raise_if_disallowed_chat(chat_id)
        record = await self.store.get_sticker(cleaned_sticker_id)
        if record is None:
            raise WritePolicyError(
                chat_id,
                "sticker_not_found",
                f"Sticker sticker_id={cleaned_sticker_id!r} was not found in mirrored sticker store",
            )

        client = self._require_client()
        input_doc = types.InputDocument(
            id=record.document_id,
            access_hash=record.access_hash,
            file_reference=record.file_reference,
        )
        try:
            sent_msg = await self._call_rpc(
                client.send_file,
                chat_id,
                input_doc,
                reply_to=reply_to_msg_id,
            )
        except errors.FileReferenceExpiredError:
            refreshed = await self._refresh_sticker_file_reference(client, record)
            if refreshed is None:
                raise
            record = refreshed
            refreshed_doc = types.InputDocument(
                id=record.document_id,
                access_hash=record.access_hash,
                file_reference=record.file_reference,
            )
            sent_msg = await self._call_rpc(
                client.send_file,
                chat_id,
                refreshed_doc,
                reply_to=reply_to_msg_id,
            )

        if isinstance(sent_msg, (list, tuple)):
            sent_msg = sent_msg[0] if sent_msg else None

        msg_id = getattr(sent_msg, "id", None)
        if isinstance(msg_id, bool) or not isinstance(msg_id, int) or msg_id <= 0:
            raise RuntimeError(
                f"client.send_file returned invalid message id {msg_id!r} for chat_id={chat_id}"
            )

        # ADR 0004 §3 Step 5: record daemon_sent_msg_ids synchronously before any await.
        self.ephemeral.record_daemon_sent(chat_id, msg_id)

        now_ts = self._now_ts()
        msg_ts = _datetime_to_unix(getattr(sent_msg, "date", None))
        if msg_ts is None:
            msg_ts = now_ts
        sender_id = getattr(sent_msg, "sender_id", None)
        if isinstance(sender_id, bool) or not isinstance(sender_id, int):
            sender_id = self.owner_user_id

        _, extracted_meta = extract_media_info(getattr(sent_msg, "media", None))
        media_meta = MediaMetadata(
            sticker_id=record.sticker_id,
            sticker_emoji=(
                (extracted_meta.sticker_emoji if extracted_meta is not None else None)
                or record.sticker_emoji
            ),
            sticker_set_name=(
                (extracted_meta.sticker_set_name if extracted_meta is not None else None)
                or record.sticker_set_name
            ),
            sticker_animated=(
                extracted_meta.sticker_animated
                if extracted_meta is not None and extracted_meta.sticker_animated is not None
                else record.animated
            ),
            mime_type=(
                (extracted_meta.mime_type if extracted_meta is not None else None)
                or record.mime_type
            ),
            size_bytes=extracted_meta.size_bytes if extracted_meta is not None else None,
        )

        msg_record = MessageRecord(
            chat_id=chat_id,
            msg_id=msg_id,
            sender_id=sender_id,
            is_outgoing=True,
            origin="daemon",
            text=None,
            media_type="sticker",
            media_meta=media_meta,
            reply_to_msg_id=reply_to_msg_id,
            timestamp=msg_ts,
            ingested_at=now_ts,
        )
        await self.store.upsert_message(msg_record)
        return msg_id

    def on_peer_message(self, callback: Callable[[int, MessageRecord], Any]) -> None:
        """Register a sync or async callback invoked as callback(chat_id, message_record)."""
        self._peer_message_callbacks.append(callback)

    def on_peer_message_edited(
        self, callback: Callable[[int, MessageRecord, str | None], Any]
    ) -> None:
        """Register a sync or async callback for on-screen content edits: (chat_id, record, previous_text)."""
        self._peer_message_edited_callbacks.append(callback)

    def on_peer_typing(self, callback: Callable[[int, bool, float], Any]) -> None:
        """Register a sync or async callback invoked as callback(chat_id, typing, expires_in_sec)."""
        self._peer_typing_callbacks.append(callback)

    def on_human_takeover(self, callback: Callable[[int, str], Any]) -> None:
        """Register a sync or async callback invoked as callback(chat_id, trigger_reason)."""
        self._human_takeover_callbacks.append(callback)

    def _now_ts(self) -> int:
        return int(self._wall_time())

    def _require_client(self) -> Any:
        if not self._connected or self._client is None:
            raise RuntimeError("TelegramAdapter is not connected; call connect() first")
        return self._client

    async def call_rpc(
        self,
        fn: Callable[..., Awaitable[_T]] | Callable[..., _T],
        *args: Any,
        **kwargs: Any,
    ) -> _T:
        """Invoke a Telethon RPC call with FloodWaitError backoff (max 2 retries, re-raises on 3rd)."""
        return await self._call_rpc(fn, *args, **kwargs)

    async def _call_rpc(
        self,
        fn: Callable[..., Awaitable[_T]] | Callable[..., _T],
        *args: Any,
        **kwargs: Any,
    ) -> _T:
        retries = 0
        while True:
            try:
                result = fn(*args, **kwargs)
                return await _maybe_await(result)
            except errors.FloodWaitError as exc:
                if retries >= MAX_FLOOD_WAIT_RETRIES:
                    raise
                retries += 1
                base_wait = max(0.0, float(getattr(exc, "seconds", 0) or 0))
                await self._sleep(base_wait + random.uniform(0.5, 2.0))

    async def connect(self) -> None:
        """Connect to Telegram non-interactively, verify authorization & owner_user_id, and bind handlers."""
        if self._connected:
            return

        session_file = _resolve_session_file(self.settings.session_path)
        if self._injected_client is None:
            api_id, api_hash = self.settings.require_telethon_credentials()
            if not session_file.is_file():
                raise RuntimeError(
                    f"Telegram session file not found at {session_file}; run 'tg-cadence auth' first"
                )
            _enforce_session_permissions(session_file)
            # Disable Telethon's hidden sleep so _call_rpc owns FloodWaitError retries and jitter.
            client = TelegramClient(str(session_file), api_id, api_hash, flood_sleep_threshold=0)
        else:
            if session_file.exists():
                _enforce_session_permissions(session_file)
            client = self._injected_client

        try:
            connect_fn = getattr(client, "connect", None)
            if callable(connect_fn):
                await _maybe_await(connect_fn())

            authorized = await _maybe_await(client.is_user_authorized())
            if not authorized:
                raise RuntimeError(
                    "Telegram session is not authorized; run 'tg-cadence auth' first"
                )

            me = await self._call_rpc(client.get_me)
            me_id = getattr(me, "id", None)
            if not isinstance(me_id, int) or isinstance(me_id, bool):
                raise RuntimeError("Telegram get_me() did not return a valid integer user ID")
            if me_id in IMMUTABLE_DENYLIST_CHAT_IDS:
                raise DenylistedChatError(f"Authenticated user ID {me_id} is on the immutable denylist")

            if self.settings.owner_user_id is not None and self.settings.owner_user_id != me_id:
                raise ValueError(
                    f"Configured OWNER_USER_ID ({self.settings.owner_user_id}) does not match "
                    f"authenticated Telegram user ({me_id})"
                )
            if self.store.owner_user_id is not None and self.store.owner_user_id != me_id:
                raise ValueError(
                    f"SqliteStore owner_user_id ({self.store.owner_user_id}) does not match "
                    f"authenticated Telegram user ({me_id})"
                )

            self._me_id = me_id
            self.store.owner_user_id = me_id
            self._owner_status = map_user_status(getattr(me, "status", None))[0]
            self._client = client
            self._connected = True
            await self._register_event_handlers(client)
        except Exception:
            await self._remove_event_handlers(client)
            self._client = None
            self._connected = False
            await _disconnect_client(client)
            raise

    async def close(self) -> None:
        """Unregister Telethon event handlers and disconnect cleanly."""
        client = self._client
        self._connected = False
        self._client = None
        if client is not None:
            try:
                await self._remove_event_handlers(client)
            finally:
                await _disconnect_client(client)

    async def _register_event_handlers(self, client: Any) -> None:
        self._handlers.clear()
        specs: list[tuple[Callable[..., Any], Any]] = [
            (self._on_new_message_event, events.NewMessage()),
            (self._on_message_edited_event, events.MessageEdited()),
            (self._on_message_deleted_event, events.MessageDeleted()),
            (
                self._on_read_history_inbox,
                events.Raw(types=types.UpdateReadHistoryInbox),
            ),
            (
                self._on_draft_message,
                events.Raw(types=types.UpdateDraftMessage),
            ),
            (
                self._on_raw_user_typing,
                events.Raw(types=types.UpdateUserTyping),
            ),
            (
                self._on_message_reactions,
                events.Raw(types=types.UpdateMessageReactions),
            ),
            (self._on_user_update_event, events.UserUpdate()),
        ]
        add_handler = getattr(client, "add_event_handler", None)
        if callable(add_handler):
            for cb, builder in specs:
                await _maybe_await(add_handler(cb, builder))
                self._handlers.append((cb, builder))

    async def _remove_event_handlers(self, client: Any) -> None:
        remove_handler = getattr(client, "remove_event_handler", None)
        if callable(remove_handler):
            for cb, builder in list(self._handlers):
                await _maybe_await(remove_handler(cb, builder))
        self._handlers.clear()

    def _is_denylisted_or_non_private(self, chat_id: int) -> bool:
        if chat_id <= 0:
            return True
        if is_denylisted_chat_id(
            chat_id,
            owner_user_id=self.owner_user_id,
            denylisted_chat_ids=self.settings.denylisted_chat_ids,
        ):
            return True
        if chat_id in self._known_non_private_ids:
            return True
        if chat_id in self._known_bot_ids and chat_id not in self.settings.allowed_bot_ids:
            return True
        return False

    def _is_blocked_chat_id(self, chat_id: int) -> bool:
        # ADR 0002 §2 & ADR 0006 §2: Block non-private (<= 0), OTP/service accounts,
        # Saved Messages, DENYLISTED_CHAT_IDS, non-allowlisted bots, and chats outside ALLOWED_CHAT_IDS.
        if self._is_denylisted_or_non_private(chat_id):
            return True
        if (
            self.settings.allowed_chat_ids is not None
            and chat_id not in self.settings.allowed_chat_ids
        ):
            return True
        return False

    def _raise_if_disallowed_chat(self, chat_id: int) -> None:
        if self._is_denylisted_or_non_private(chat_id):
            raise DenylistedChatError(f"chat_id={chat_id} is denylisted or non-private")
        if (
            self.settings.allowed_chat_ids is not None
            and chat_id not in self.settings.allowed_chat_ids
        ):
            raise ChatNotAllowedError(f"chat_id={chat_id} is not in ALLOWED_CHAT_IDS")

    @staticmethod
    def _looks_like_entity(entity: Any) -> bool:
        if entity is None:
            return False
        if isinstance(entity, (types.User, *_NON_PRIVATE_TL_TYPES)):
            return True
        ent_id = getattr(entity, "id", None)
        return isinstance(ent_id, int) and not isinstance(ent_id, bool)

    def _record_entity_classification(self, entity: Any, chat_id: int) -> None:
        if not self._looks_like_entity(entity):
            return
        if isinstance(entity, _NON_PRIVATE_TL_TYPES) or (
            getattr(entity, "is_group", False) is True
            or getattr(entity, "is_channel", False) is True
            or getattr(entity, "megagroup", False) is True
            or getattr(entity, "broadcast", False) is True
        ):
            self._known_non_private_ids.add(chat_id)
            return
        if getattr(entity, "bot", False) is True:
            self._known_bot_ids.add(chat_id)
            return
        if isinstance(entity, types.User) or hasattr(entity, "first_name") or hasattr(entity, "bot"):
            self._known_human_ids.add(chat_id)

    def _is_blocked_entity(self, entity: Any, chat_id: int) -> bool:
        if self._is_blocked_chat_id(chat_id):
            return True
        if entity is None:
            return False
        self._record_entity_classification(entity, chat_id)
        if isinstance(entity, _NON_PRIVATE_TL_TYPES):
            return True
        if (
            getattr(entity, "is_group", False) is True
            or getattr(entity, "is_channel", False) is True
            or getattr(entity, "megagroup", False) is True
            or getattr(entity, "broadcast", False) is True
        ):
            return True
        if getattr(entity, "is_self", False) is True:
            return True
        if getattr(entity, "bot", False) is True and chat_id not in self.settings.allowed_bot_ids:
            return True
        return False

    async def _try_resolve_entity(self, chat_id: int) -> Any | None:
        client = self._client
        if client is None:
            return None
        get_entity = getattr(client, "get_entity", None)
        if not callable(get_entity):
            return None
        try:
            entity = await self._call_rpc(get_entity, chat_id)
        except (ValueError, KeyError, LookupError):
            return None
        if not self._looks_like_entity(entity):
            return None
        self._record_entity_classification(entity, chat_id)
        return entity

    async def _is_blocked_peer_id(self, chat_id: int) -> bool:
        if self._is_blocked_chat_id(chat_id):
            return True
        if chat_id in self._known_human_ids or chat_id in self.settings.allowed_bot_ids:
            return False
        entity = await self._try_resolve_entity(chat_id)
        if entity is not None and self._is_blocked_entity(entity, chat_id):
            return True
        return False

    def _cache_entity_presence(self, chat_id: int, entity: Any) -> None:
        if entity is None or self._is_blocked_entity(entity, chat_id):
            return
        status = getattr(entity, "status", None)
        if status is not None or chat_id not in self._peer_presence:
            self._peer_presence[chat_id] = map_user_status(status)

    def _telethon_message_to_record(
        self,
        msg: Any,
        *,
        chat_id: int,
        is_live: bool,
    ) -> MessageRecord | None:
        if msg is None or isinstance(msg, types.MessageService):
            return None
        if getattr(msg, "action", None) is not None and getattr(msg, "media", None) is None:
            return None

        msg_id = getattr(msg, "id", None)
        if not isinstance(msg_id, int) or isinstance(msg_id, bool):
            return None

        media_type, media_meta = extract_media_info(getattr(msg, "media", None))
        raw_text = getattr(msg, "raw_text", None)
        if raw_text is None:
            raw_text = getattr(msg, "message", None)
        if raw_text is None:
            raw_text = getattr(msg, "text", None)
        text = str(raw_text) if isinstance(raw_text, str) and raw_text != "" else None

        if text is None and media_type is None:
            return None

        is_outgoing = bool(getattr(msg, "out", False))
        sender_id_val = getattr(msg, "sender_id", None)
        if not isinstance(sender_id_val, int) or isinstance(sender_id_val, bool):
            from_peer = getattr(msg, "from_id", None)
            if from_peer is not None:
                try:
                    sender_id_val = utils.get_peer_id(from_peer)
                except TypeError:
                    sender_id_val = None
            else:
                sender_id_val = self.owner_user_id if is_outgoing else chat_id

        reply_to = getattr(msg, "reply_to", None)
        reply_to_msg_id = getattr(reply_to, "reply_to_msg_id", None)
        if not isinstance(reply_to_msg_id, int) or isinstance(reply_to_msg_id, bool):
            direct_reply = getattr(msg, "reply_to_msg_id", None)
            reply_to_msg_id = (
                direct_reply
                if isinstance(direct_reply, int) and not isinstance(direct_reply, bool)
                else None
            )

        now_ts = self._now_ts()
        timestamp = _datetime_to_unix(getattr(msg, "date", None))
        if timestamp is None:
            timestamp = now_ts
        edited_at = _datetime_to_unix(getattr(msg, "edit_date", None))
        reactions = extract_reactions(getattr(msg, "reactions", None))

        if not is_outgoing:
            origin: MessageOrigin = "peer"
        elif self.ephemeral.is_daemon_sent(chat_id, msg_id):
            origin = "daemon"
        elif is_live:
            origin = "human"
        else:
            # Preserve existing 'human'/'daemon' origin in SqliteStore during historical syncs.
            origin = "unknown"

        return MessageRecord(
            chat_id=chat_id,
            msg_id=msg_id,
            sender_id=sender_id_val,
            is_outgoing=is_outgoing,
            origin=origin,
            text=text,
            media_type=media_type,
            media_meta=media_meta,
            reply_to_msg_id=reply_to_msg_id,
            timestamp=timestamp,
            edited_at=edited_at,
            reactions=reactions,
            ingested_at=now_ts,
        )

    @staticmethod
    def _extract_dialog_chat_id(dialog: Any) -> int | None:
        dialog_id = getattr(dialog, "id", None)
        if isinstance(dialog_id, int) and not isinstance(dialog_id, bool):
            return dialog_id
        entity = getattr(dialog, "entity", None)
        ent_id = getattr(entity, "id", None)
        if isinstance(ent_id, int) and not isinstance(ent_id, bool):
            return ent_id
        raw_dialog = getattr(dialog, "dialog", None)
        peer = getattr(raw_dialog, "peer", None)
        if peer is not None:
            try:
                return utils.get_peer_id(peer)
            except TypeError:
                return None
        return None

    @staticmethod
    def _extract_dialog_read_inbox_max_id(dialog: Any) -> int | None:
        raw_dialog = getattr(dialog, "dialog", None)
        max_id = getattr(raw_dialog, "read_inbox_max_id", None)
        if max_id is None:
            max_id = getattr(dialog, "read_inbox_max_id", None)
        if isinstance(max_id, int) and not isinstance(max_id, bool) and max_id >= 0:
            return max_id
        return None

    async def sync_startup_dialogs(self) -> int:
        """Sync top private dialogs and recent messages into SQLite without read receipts (ADR 0002 §5)."""
        client = self._require_client()
        dialogs = await self._call_rpc(
            client.get_dialogs,
            limit=self.settings.startup_sync_dialogs,
        )
        if not dialogs:
            return 0

        synced = 0
        for dialog in dialogs:
            if getattr(dialog, "is_group", False) is True or getattr(dialog, "is_channel", False) is True:
                continue
            if getattr(dialog, "is_user", None) is False:
                continue

            chat_id = self._extract_dialog_chat_id(dialog)
            if chat_id is None:
                continue

            entity = getattr(dialog, "entity", None)
            if entity is not None:
                if self._is_blocked_entity(entity, chat_id):
                    continue
            elif self._is_blocked_chat_id(chat_id):
                continue

            self._cache_entity_presence(chat_id, entity)
            display_name = format_entity_display_name(
                entity, chat_id, fallback=getattr(dialog, "name", None)
            )
            username = _extract_username(entity)
            read_inbox_max_id = self._extract_dialog_read_inbox_max_id(dialog)

            await self.store.upsert_contact(
                chat_id,
                display_name=display_name,
                username=username,
                read_inbox_max_id=read_inbox_max_id,
                now=self._now_ts(),
            )

            target = entity if entity is not None else chat_id
            raw_messages = await self._call_rpc(
                client.get_messages,
                target,
                limit=self.settings.startup_sync_messages,
            )
            records, stickers = await self._prepare_records_and_stickers(
                raw_messages or [], chat_id=chat_id, is_live=False
            )
            if records:
                await self.store.upsert_messages(records)
            if stickers:
                await self.store.upsert_stickers(stickers)
            synced += 1

        return synced

    @staticmethod
    def _extract_sticker_descriptor(
        msg: Any,
        *,
        chat_id: int,
        record: MessageRecord,
    ) -> tuple[StickerRecord, int | None] | None:
        if record.media_type != "sticker":
            return None
        media = getattr(msg, "media", None)
        doc = getattr(media, "document", None) if media is not None else None
        if doc is None:
            return None
        doc_id = getattr(doc, "id", None)
        access_hash = getattr(doc, "access_hash", None)
        if (
            isinstance(doc_id, bool)
            or not isinstance(doc_id, int)
            or doc_id <= 0
            or isinstance(access_hash, bool)
            or not isinstance(access_hash, int)
        ):
            return None
        raw_ref = getattr(doc, "file_reference", b"")
        file_reference = bytes(raw_ref) if isinstance(raw_ref, (bytes, bytearray)) else b""

        sticker_set_id: int | None = None
        sticker_set_access_hash: int | None = None
        for attr in getattr(doc, "attributes", None) or []:
            if isinstance(attr, types.DocumentAttributeSticker):
                stickerset = getattr(attr, "stickerset", None)
                raw_set_id = getattr(stickerset, "id", None)
                raw_set_hash = getattr(stickerset, "access_hash", None)
                if (
                    isinstance(raw_set_id, int)
                    and not isinstance(raw_set_id, bool)
                    and isinstance(raw_set_hash, int)
                    and not isinstance(raw_set_hash, bool)
                ):
                    sticker_set_id = raw_set_id
                    sticker_set_access_hash = raw_set_hash
                break

        meta = record.media_meta
        sticker_id = (
            meta.sticker_id
            if meta is not None and meta.sticker_id
            else f"tg_doc_{doc_id}"
        )
        descriptor = StickerRecord(
            sticker_id=sticker_id,
            document_id=doc_id,
            access_hash=access_hash,
            file_reference=file_reference,
            sticker_set_id=sticker_set_id,
            sticker_set_name=meta.sticker_set_name if meta is not None else None,
            sticker_emoji=meta.sticker_emoji if meta is not None else None,
            mime_type=meta.mime_type if meta is not None else None,
            animated=bool(meta.sticker_animated) if meta is not None and meta.sticker_animated is not None else False,
            source_chat_id=chat_id,
            source_msg_id=record.msg_id,
            updated_at=record.ingested_at,
        )
        return descriptor, sticker_set_access_hash

    async def _resolve_sticker_set_name(
        self,
        sticker_set_id: int,
        access_hash: int,
    ) -> str | None:
        if sticker_set_id in self._sticker_set_names:
            return self._sticker_set_names[sticker_set_id]

        cached = await self.store.get_sticker_set_name(sticker_set_id)
        if cached:
            self._sticker_set_names[sticker_set_id] = cached
            return cached

        client = self._client
        if client is None or not callable(client):
            return None

        try:
            result = await self._call_rpc(
                client,
                GetStickerSetRequest(
                    stickerset=types.InputStickerSetID(
                        id=sticker_set_id,
                        access_hash=access_hash,
                    ),
                    hash=0,
                ),
            )
        except Exception:
            # Best-effort: cache None for this session so each unique pack triggers at most one RPC.
            self._sticker_set_names[sticker_set_id] = None
            return None

        set_obj = getattr(result, "set", result)
        short_name = getattr(set_obj, "short_name", None)
        resolved = short_name.strip() if isinstance(short_name, str) and short_name.strip() else None
        self._sticker_set_names[sticker_set_id] = resolved
        if resolved is not None:
            await self.store.cache_sticker_set_name(
                sticker_set_id,
                resolved,
                now=self._now_ts(),
            )
        return resolved

    async def _prepare_records_and_stickers(
        self,
        raw_messages: Sequence[Any],
        *,
        chat_id: int,
        is_live: bool,
    ) -> tuple[list[MessageRecord], list[StickerRecord]]:
        records: list[MessageRecord] = []
        stickers: list[StickerRecord] = []
        for msg in raw_messages:
            rec = self._telethon_message_to_record(msg, chat_id=chat_id, is_live=is_live)
            if rec is None:
                continue
            extracted = self._extract_sticker_descriptor(msg, chat_id=chat_id, record=rec)
            if extracted is not None:
                descriptor, set_access_hash = extracted
                if (
                    descriptor.sticker_set_name is None
                    and descriptor.sticker_set_id is not None
                    and set_access_hash is not None
                ):
                    resolved_name = await self._resolve_sticker_set_name(
                        descriptor.sticker_set_id,
                        set_access_hash,
                    )
                    if resolved_name is not None:
                        descriptor = descriptor.model_copy(
                            update={"sticker_set_name": resolved_name}
                        )
                        base_meta = rec.media_meta or MediaMetadata(
                            sticker_id=descriptor.sticker_id,
                            sticker_emoji=descriptor.sticker_emoji,
                            sticker_animated=descriptor.animated,
                            mime_type=descriptor.mime_type,
                        )
                        rec = rec.model_copy(
                            update={
                                "media_meta": base_meta.model_copy(
                                    update={"sticker_set_name": resolved_name}
                                )
                            }
                        )
                stickers.append(descriptor)
            records.append(rec)
        return records, stickers

    async def _local_history_bounds(self, chat_id: int) -> tuple[int, int | None, int | None]:
        conn = self.store.connection
        async with conn.execute(
            "SELECT COUNT(*) AS cnt, MIN(msg_id) AS min_id, MAX(msg_id) AS max_id "
            "FROM messages WHERE chat_id = ?",
            (chat_id,),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return 0, None, None
        return int(row["cnt"]), row["min_id"], row["max_id"]

    async def _local_count_below(self, chat_id: int, before_msg_id: int) -> int:
        conn = self.store.connection
        async with conn.execute(
            "SELECT COUNT(*) AS cnt FROM messages WHERE chat_id = ? AND msg_id < ?",
            (chat_id, before_msg_id),
        ) as cur:
            row = await cur.fetchone()
        return int(row["cnt"]) if row is not None else 0

    async def _local_count_at_or_above(self, chat_id: int, msg_id: int) -> int:
        conn = self.store.connection
        async with conn.execute(
            "SELECT COUNT(*) AS cnt FROM messages WHERE chat_id = ? AND msg_id >= ?",
            (chat_id, msg_id),
        ) as cur:
            row = await cur.fetchone()
        return int(row["cnt"]) if row is not None else 0

    async def ensure_older_history(
        self,
        chat_id: int,
        *,
        before_msg_id: int | None = None,
        around_msg_id: int | None = None,
        limit: int = 30,
    ) -> int:
        """Lazily backfill older or missing history for read_chat without sending read receipts (ADR 0002 §5)."""
        if isinstance(chat_id, bool) or not isinstance(chat_id, int):
            raise ValueError("chat_id must be an integer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be >= 1")
        if before_msg_id is not None and around_msg_id is not None:
            raise ValueError("Cannot specify both before_msg_id and around_msg_id")

        self._raise_if_disallowed_chat(chat_id)

        client = self._require_client()
        resolved_entity: Any | None = None
        if chat_id not in self._known_human_ids and chat_id not in self.settings.allowed_bot_ids:
            resolved_entity = await self._try_resolve_entity(chat_id)
            if resolved_entity is not None and self._is_blocked_entity(resolved_entity, chat_id):
                raise DenylistedChatError(f"chat_id={chat_id} is denylisted or non-private")

        if chat_id in self._backfill_exhausted:
            return 0

        local_count, oldest_local_id, newest_local_id = await self._local_history_bounds(chat_id)
        fetch_kwargs: dict[str, Any] = {}
        fetch_limit: int | None = None

        if before_msg_id is None and around_msg_id is None:
            if local_count >= limit:
                return 0
            if local_count == 0 or oldest_local_id is None:
                fetch_limit = max(limit, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {"limit": fetch_limit, "offset_id": 0}
            else:
                fetch_limit = max(limit - local_count, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {"limit": fetch_limit, "offset_id": oldest_local_id}
        elif before_msg_id is not None:
            local_before = await self._local_count_below(chat_id, before_msg_id)
            if local_before >= limit:
                return 0
            if oldest_local_id is None or before_msg_id <= oldest_local_id:
                fetch_limit = max(limit, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {"limit": fetch_limit, "offset_id": before_msg_id}
            else:
                fetch_limit = max(limit - local_before, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {"limit": fetch_limit, "offset_id": oldest_local_id}
        else:
            assert around_msg_id is not None
            older_target = (limit - 1) // 2
            newer_target = limit - older_target
            older_local = await self._local_count_below(chat_id, around_msg_id)
            newer_local = await self._local_count_at_or_above(chat_id, around_msg_id)

            if oldest_local_id is None or around_msg_id < oldest_local_id or newer_local == 0:
                fetch_limit = max(limit, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {
                    "limit": fetch_limit,
                    "offset_id": around_msg_id,
                    "add_offset": -(fetch_limit // 2),
                }
            elif older_local < older_target:
                fetch_limit = max(limit - older_local, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {"limit": fetch_limit, "offset_id": oldest_local_id}
            elif newest_local_id is not None and around_msg_id > newest_local_id and newer_local < newer_target:
                fetch_limit = max(limit, LAZY_BACKFILL_MIN_BATCH)
                fetch_kwargs = {
                    "limit": fetch_limit,
                    "offset_id": around_msg_id,
                    "add_offset": -(fetch_limit // 2),
                }
            else:
                return 0

        target = resolved_entity if resolved_entity is not None else chat_id
        raw_messages = await self._call_rpc(client.get_messages, target, **fetch_kwargs)
        raw_list = list(raw_messages) if raw_messages is not None else []

        if resolved_entity is not None:
            self._cache_entity_presence(chat_id, resolved_entity)
            if await self.store.get_contact(chat_id) is None:
                await self.store.upsert_contact(
                    chat_id,
                    display_name=format_entity_display_name(resolved_entity, chat_id),
                    username=_extract_username(resolved_entity),
                    now=self._now_ts(),
                )

        if fetch_limit is not None and len(raw_list) < fetch_limit:
            self._backfill_exhausted.add(chat_id)

        records, stickers = await self._prepare_records_and_stickers(
            raw_list, chat_id=chat_id, is_live=False
        )
        if records:
            await self.store.upsert_messages(records)
        if stickers:
            await self.store.upsert_stickers(stickers)
        return len(records)

    async def backfill_chat(self, chat_id: int, *, limit: int = 2000) -> int:
        """Deep-index up to limit historical messages for chat_id in pages of 100 (ADR 0002 §5)."""
        if isinstance(chat_id, bool) or not isinstance(chat_id, int):
            raise ValueError("chat_id must be an integer")
        if isinstance(limit, bool) or not isinstance(limit, int) or limit < 1:
            raise ValueError("limit must be >= 1")

        client = self._require_client()
        self._raise_if_disallowed_chat(chat_id)

        entity = await self._call_rpc(client.get_entity, chat_id)
        if self._is_blocked_entity(entity, chat_id):
            raise DenylistedChatError(
                f"chat_id={chat_id} is denylisted, non-private, or a non-allowlisted bot"
            )

        self._cache_entity_presence(chat_id, entity)
        await self.store.upsert_contact(
            chat_id,
            display_name=format_entity_display_name(entity, chat_id),
            username=_extract_username(entity),
            now=self._now_ts(),
        )

        total_fetched = 0
        total_indexed = 0
        offset_id = 0

        while total_fetched < limit:
            batch_size = min(BACKFILL_PAGE_SIZE, limit - total_fetched)
            raw_page = await self._call_rpc(
                client.get_messages,
                entity,
                limit=batch_size,
                offset_id=offset_id,
            )
            page_list = list(raw_page) if raw_page is not None else []
            if not page_list:
                self._backfill_exhausted.add(chat_id)
                break

            records, stickers = await self._prepare_records_and_stickers(
                page_list, chat_id=chat_id, is_live=False
            )
            if records:
                await self.store.upsert_messages(records)
                total_indexed += len(records)
            if stickers:
                await self.store.upsert_stickers(stickers)

            total_fetched += len(page_list)
            msg_ids = [
                int(m.id)
                for m in page_list
                if isinstance(getattr(m, "id", None), int) and not isinstance(m.id, bool)
            ]
            if not msg_ids:
                break
            next_offset_id = min(msg_ids)
            if offset_id > 0 and next_offset_id >= offset_id:
                break
            offset_id = next_offset_id

            if len(page_list) < batch_size:
                self._backfill_exhausted.add(chat_id)
                break
            if total_fetched >= limit:
                break

            await self._sleep(random.uniform(0.3, 0.8))

        return total_indexed

    @staticmethod
    def _accepts_kwarg(fn: Any, kwarg_name: str) -> bool:
        try:
            sig = inspect.signature(fn)
        except (TypeError, ValueError):
            return False
        for param in sig.parameters.values():
            if param.kind == inspect.Parameter.VAR_KEYWORD or param.name == kwarg_name:
                return True
        return False

    @staticmethod
    def _extract_live_media_size(live_msg: Any, live_media: Any) -> int | None:
        file_obj = getattr(live_msg, "file", None)
        file_size = _non_negative_int(getattr(file_obj, "size", None))
        if file_size is not None:
            return file_size
        if isinstance(live_media, types.MessageMediaPhoto):
            return _extract_photo_size_bytes(live_media)
        if isinstance(live_media, types.MessageMediaDocument):
            doc = getattr(live_media, "document", None)
            return _non_negative_int(getattr(doc, "size", None))
        doc = getattr(live_media, "document", None)
        if doc is not None:
            doc_size = _non_negative_int(getattr(doc, "size", None))
            if doc_size is not None:
                return doc_size
        photo = getattr(live_media, "photo", None)
        if photo is not None:
            return _extract_photo_size_bytes(live_media)
        return None

    @staticmethod
    def _is_raster_thumb(thumb: Any) -> bool:
        return not isinstance(
            thumb, (types.PhotoSizeEmpty, types.PhotoPathSize, types.VideoSize)
        )

    @staticmethod
    def _thumb_sort_key(thumb: Any) -> tuple[int, int]:
        w = int(getattr(thumb, "w", 0) or 0)
        h = int(getattr(thumb, "h", 0) or 0)
        area = max(0, w) * max(0, h)
        if isinstance(thumb, types.PhotoSize):
            size_val = _non_negative_int(getattr(thumb, "size", None)) or 0
            return (size_val, area)
        if isinstance(thumb, types.PhotoSizeProgressive):
            sizes = getattr(thumb, "sizes", None) or []
            max_sz = max(
                (s for s in sizes if isinstance(s, int) and not isinstance(s, bool) and s >= 0),
                default=0,
            )
            return (max_sz, area)
        if isinstance(thumb, (types.PhotoCachedSize, types.PhotoStrippedSize)):
            raw = getattr(thumb, "bytes", b"")
            size_val = len(raw) if isinstance(raw, (bytes, bytearray)) else 0
            return (size_val, area)
        size_val = _non_negative_int(getattr(thumb, "size", None)) or 0
        return (size_val, area)

    @classmethod
    def _has_downloadable_thumb(cls, live_msg: Any, live_media: Any) -> bool:
        photo = getattr(live_media, "photo", None)
        if photo is None and isinstance(live_media, types.Photo):
            photo = live_media
        if photo is None:
            photo = getattr(live_msg, "photo", None)
        if photo is not None:
            sizes = getattr(photo, "sizes", None) or []
            return any(cls._is_raster_thumb(s) for s in sizes)

        doc = getattr(live_media, "document", None)
        if doc is None and isinstance(live_media, types.Document):
            doc = live_media
        if doc is None:
            doc = getattr(live_msg, "document", None)
        if doc is not None:
            # Cadence Protocol v1.8 §7: select raster preview thumbnails from doc.thumbs only,
            # excluding PhotoSizeEmpty, PhotoPathSize, and video_thumbs.
            thumbs = getattr(doc, "thumbs", None) or []
            return any(cls._is_raster_thumb(t) for t in thumbs)

        return False

    @classmethod
    def _select_thumb_arg(cls, live_media: Any) -> int | str | Any:
        photo = getattr(live_media, "photo", None)
        if isinstance(photo, types.Photo) and getattr(photo, "video_sizes", None):
            jpeg_sizes = [
                s
                for s in (getattr(photo, "sizes", None) or [])
                if cls._is_raster_thumb(s)
            ]
            if jpeg_sizes:
                return jpeg_sizes[-1]

        doc = getattr(live_media, "document", None)
        if doc is None and isinstance(live_media, types.Document):
            doc = live_media
        if doc is not None:
            thumbs = getattr(doc, "thumbs", None) or []
            raster_thumbs = [t for t in thumbs if cls._is_raster_thumb(t)]
            is_sticker = any(
                isinstance(attr, types.DocumentAttributeSticker)
                for attr in (getattr(doc, "attributes", None) or [])
            )
            has_video_thumb_in_thumbs = any(isinstance(t, types.VideoSize) for t in thumbs)
            if raster_thumbs and (is_sticker or has_video_thumb_in_thumbs):
                best = max(raster_thumbs, key=cls._thumb_sort_key)
                if isinstance(
                    best, (types.PhotoSize, types.PhotoCachedSize, types.PhotoStrippedSize)
                ):
                    return best
                thumb_type = getattr(best, "type", None)
                if isinstance(thumb_type, str) and thumb_type:
                    return thumb_type
        return -1

    @staticmethod
    def _sniff_raster_mime(data: bytes) -> str | None:
        if data.startswith(b"\xff\xd8\xff"):
            return "image/jpeg"
        if len(data) >= 12 and data[:4] == b"RIFF" and data[8:12] == b"WEBP":
            return "image/webp"
        if data.startswith(b"\x89PNG\r\n\x1a\n"):
            return "image/png"
        return None

    @classmethod
    def _normalize_thumbnail_bytes(cls, blob: bytes) -> tuple[bytes, str]:
        """Transcode non-JPEG raster thumbnails (WebP/PNG) to JPEG via Pillow when installed (Cadence Protocol v1.8 §7)."""
        sniffed = cls._sniff_raster_mime(blob)
        if sniffed == "image/jpeg":
            return blob, "image/jpeg"
        if sniffed not in ("image/webp", "image/png"):
            # Preserve synthetic test payloads or unknown byte streams under default image/jpeg.
            return blob, "image/jpeg"
        try:
            from PIL import Image
        except ImportError:
            return blob, sniffed

        try:
            with Image.open(io.BytesIO(blob)) as img:
                if img.mode in ("RGBA", "LA") or (
                    img.mode == "P" and "transparency" in img.info
                ):
                    rgba = img.convert("RGBA")
                    bg = Image.new("RGB", rgba.size, (255, 255, 255))
                    bg.paste(rgba, mask=rgba.split()[3])
                    rgb = bg
                elif img.mode != "RGB":
                    rgb = img.convert("RGB")
                else:
                    rgb = img
                out = io.BytesIO()
                rgb.save(out, format="JPEG", quality=85)
                return out.getvalue(), "image/jpeg"
        except Exception:
            return blob, sniffed

    @staticmethod
    def _resolve_downloaded_metadata(
        *,
        record: MessageRecord,
        live_media: Any,
        thumb_only: bool,
    ) -> tuple[str, str | None]:
        if thumb_only:
            return "image/jpeg", None

        _, live_meta = extract_media_info(live_media)
        mime_type: str | None = None
        if live_meta is not None and live_meta.mime_type:
            mime_type = live_meta.mime_type
        elif record.media_meta is not None and record.media_meta.mime_type:
            mime_type = record.media_meta.mime_type

        if not mime_type:
            default_mimes = {
                "photo": "image/jpeg",
                "voice": "audio/ogg",
                "audio": "audio/mpeg",
                "video": "video/mp4",
                "video_note": "video/mp4",
                "gif": "video/mp4",
                "sticker": "image/webp",
            }
            mime_type = default_mimes.get(record.media_type or "", "application/octet-stream")

        file_name = (
            live_meta.file_name
            if live_meta is not None and live_meta.file_name
            else (record.media_meta.file_name if record.media_meta is not None else None)
        )
        return mime_type, file_name

    async def download_message_media(
        self,
        chat_id: int,
        msg_id: int,
        *,
        max_bytes: int | None = None,
        thumb_only: bool = False,
    ) -> DownloadedMedia:
        """Fetch raw media bytes (or thumbnail) on demand without read receipts (ADR 0002 §5)."""
        if isinstance(chat_id, bool) or not isinstance(chat_id, int):
            raise ValueError("chat_id must be an integer")
        if isinstance(msg_id, bool) or not isinstance(msg_id, int) or msg_id < 1:
            raise ValueError("msg_id must be a positive integer")
        if max_bytes is not None and (
            isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1
        ):
            raise ValueError("max_bytes must be a positive integer")
        if not isinstance(thumb_only, bool):
            raise ValueError("thumb_only must be a boolean")

        effective_max_bytes = (
            min(max_bytes, self.settings.media_max_bytes)
            if max_bytes is not None
            else self.settings.media_max_bytes
        )

        # ADR 0002 §2 & ADR 0006 §2: Fail closed on denylisted chats, Saved Messages, non-allowlisted bots, and ALLOWED_CHAT_IDS.
        if self._is_denylisted_or_non_private(chat_id):
            raise MediaDownloadError(
                chat_id, msg_id, "denylisted_chat", f"chat_id={chat_id} is denylisted or non-private"
            )
        if (
            self.settings.allowed_chat_ids is not None
            and chat_id not in self.settings.allowed_chat_ids
        ):
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "chat_not_allowed",
                f"chat_id={chat_id} is not in ALLOWED_CHAT_IDS",
            )
        if self._connected and await self._is_blocked_peer_id(chat_id):
            raise MediaDownloadError(
                chat_id, msg_id, "denylisted_chat", f"chat_id={chat_id} is denylisted or non-private"
            )

        try:
            record = await self.store.get_message(chat_id, msg_id)
        except DenylistedChatError as exc:
            raise MediaDownloadError(chat_id, msg_id, "denylisted_chat", str(exc)) from exc
        except ChatNotAllowedError as exc:
            raise MediaDownloadError(chat_id, msg_id, "chat_not_allowed", str(exc)) from exc

        if record is None:
            self._media_cache.evict_message(chat_id, msg_id)
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "message_not_found",
                f"Message ({chat_id}, {msg_id}) not found in local mirror",
            )
        if record.deleted_at is not None:
            self._media_cache.evict_message(chat_id, msg_id)
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "message_deleted",
                f"Message ({chat_id}, {msg_id}) has been deleted",
            )
        if record.media_type is None:
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "no_media",
                f"Message ({chat_id}, {msg_id}) does not contain media",
            )
        if record.media_type in _NON_DOWNLOADABLE_MEDIA_TYPES:
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "media_type_unsupported",
                f"Media type '{record.media_type}' is not downloadable",
            )

        if (
            not thumb_only
            and record.media_meta is not None
            and record.media_meta.size_bytes is not None
            and record.media_meta.size_bytes > effective_max_bytes
        ):
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "media_too_large",
                f"Media size {record.media_meta.size_bytes} bytes exceeds limit of {effective_max_bytes} bytes",
            )

        now_wall = float(self._wall_time())
        cached = self._media_cache.get(chat_id, msg_id, thumb_only=thumb_only, now_wall=now_wall)
        if cached is not None:
            if len(cached.data) > effective_max_bytes:
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "media_too_large",
                    f"Cached media size {len(cached.data)} bytes exceeds limit of {effective_max_bytes} bytes",
                )
            return cached

        client = self._require_client()
        async with self._media_semaphore:
            # ADR 0002 §5: Fetch message and media via _call_rpc without send_read_acknowledge.
            raw_msg = await self._call_rpc(client.get_messages, chat_id, ids=msg_id)
            if isinstance(raw_msg, (list, tuple)):
                live_msg = raw_msg[0] if raw_msg else None
            else:
                live_msg = raw_msg

            if live_msg is None or isinstance(live_msg, (types.MessageEmpty, types.MessageService)):
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "media_unavailable",
                    f"Message ({chat_id}, {msg_id}) is no longer available on Telegram",
                )

            live_media = getattr(live_msg, "media", None)
            if live_media is None or isinstance(
                live_media, (types.MessageMediaEmpty, types.MessageMediaWebPage)
            ):
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "no_media",
                    f"Message ({chat_id}, {msg_id}) has no downloadable media on Telegram",
                )
            if isinstance(
                live_media,
                (
                    types.MessageMediaPoll,
                    types.MessageMediaContact,
                    types.MessageMediaGeo,
                    types.MessageMediaGeoLive,
                    types.MessageMediaVenue,
                ),
            ):
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "media_type_unsupported",
                    f"Media type '{record.media_type}' is not downloadable",
                )

            if not thumb_only:
                live_size = self._extract_live_media_size(live_msg, live_media)
                if live_size is not None and live_size > effective_max_bytes:
                    raise MediaDownloadError(
                        chat_id,
                        msg_id,
                        "media_too_large",
                        f"Live media size {live_size} bytes exceeds limit of {effective_max_bytes} bytes",
                    )
            else:
                if not self._has_downloadable_thumb(live_msg, live_media):
                    raise MediaDownloadError(
                        chat_id,
                        msg_id,
                        "media_type_unsupported",
                        f"Message ({chat_id}, {msg_id}) has no downloadable thumbnail",
                    )

            def _progress_guard(received: int, total: int | None) -> None:
                if received > effective_max_bytes or (
                    total is not None and total > 0 and total > effective_max_bytes
                ):
                    raise MediaDownloadError(
                        chat_id,
                        msg_id,
                        "media_too_large",
                        f"Downloaded media exceeds limit of {effective_max_bytes} bytes",
                    )

            download_kwargs: dict[str, Any] = {"file": bytes}
            if thumb_only:
                download_kwargs["thumb"] = self._select_thumb_arg(live_media)
            if self._accepts_kwarg(client.download_media, "progress_callback"):
                download_kwargs["progress_callback"] = _progress_guard

            try:
                raw_bytes = await self._call_rpc(client.download_media, live_msg, **download_kwargs)
            except _MEDIA_UNAVAILABLE_RPC_ERRORS as exc:
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "media_unavailable",
                    f"Media for message ({chat_id}, {msg_id}) is unavailable: {exc}",
                ) from exc

        if raw_bytes is None:
            if thumb_only:
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "media_type_unsupported",
                    f"Message ({chat_id}, {msg_id}) has no downloadable thumbnail",
                )
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "media_unavailable",
                f"Telegram returned no bytes for message ({chat_id}, {msg_id})",
            )
        if not isinstance(raw_bytes, (bytes, bytearray)):
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "media_unavailable",
                f"Unexpected download_media result type {type(raw_bytes).__name__}",
            )

        blob = bytes(raw_bytes)
        if len(blob) > effective_max_bytes:
            raise MediaDownloadError(
                chat_id,
                msg_id,
                "media_too_large",
                f"Downloaded payload {len(blob)} bytes exceeds limit of {effective_max_bytes} bytes",
            )

        if thumb_only:
            blob, mime_type = self._normalize_thumbnail_bytes(blob)
            file_name = None
            if len(blob) > effective_max_bytes:
                raise MediaDownloadError(
                    chat_id,
                    msg_id,
                    "media_too_large",
                    f"Transcoded thumbnail {len(blob)} bytes exceeds limit of {effective_max_bytes} bytes",
                )
        else:
            mime_type, file_name = self._resolve_downloaded_metadata(
                record=record,
                live_media=live_media,
                thumb_only=False,
            )
        downloaded = DownloadedMedia(
            chat_id=chat_id,
            msg_id=msg_id,
            media_type=record.media_type,
            mime_type=mime_type,
            file_name=file_name,
            size_bytes=len(blob),
            is_thumb=thumb_only,
            data=blob,
        )
        self._media_cache.put(downloaded, now_wall=float(self._wall_time()))
        return downloaded

    async def _resolve_live_sticker_document(
        self,
        client: Any,
        record: StickerRecord,
    ) -> tuple[Any | None, StickerRecord]:
        """Resolve a live Telegram Document for a mirrored sticker without ever sending read receipts."""
        live_doc: Any | None = None
        if (
            record.source_chat_id is not None
            and record.source_msg_id is not None
            and not self._is_blocked_chat_id(record.source_chat_id)
        ):
            try:
                raw_msg = await self._call_rpc(
                    client.get_messages,
                    record.source_chat_id,
                    ids=record.source_msg_id,
                )
            except _MEDIA_UNAVAILABLE_RPC_ERRORS:
                raw_msg = None
            if isinstance(raw_msg, (list, tuple)):
                live_msg = raw_msg[0] if raw_msg else None
            else:
                live_msg = raw_msg
            if live_msg is not None and not isinstance(
                live_msg, (types.MessageEmpty, types.MessageService)
            ):
                live_media = getattr(live_msg, "media", None)
                candidate = getattr(live_media, "document", None) if live_media is not None else None
                if candidate is not None:
                    live_doc = candidate

        if live_doc is None and record.sticker_set_name and callable(client):
            try:
                result = await self._call_rpc(
                    client,
                    GetStickerSetRequest(
                        stickerset=types.InputStickerSetShortName(
                            short_name=record.sticker_set_name,
                        ),
                        hash=0,
                    ),
                )
            except Exception:
                result = None
            docs = getattr(result, "documents", None) or []
            for doc in docs:
                if getattr(doc, "id", None) == record.document_id:
                    live_doc = doc
                    break

        if live_doc is not None:
            raw_ref = getattr(live_doc, "file_reference", None)
            if (
                isinstance(raw_ref, (bytes, bytearray))
                and len(raw_ref) > 0
                and bytes(raw_ref) != record.file_reference
            ):
                refreshed_doc_id = getattr(live_doc, "id", record.document_id)
                if (
                    isinstance(refreshed_doc_id, bool)
                    or not isinstance(refreshed_doc_id, int)
                    or refreshed_doc_id <= 0
                ):
                    refreshed_doc_id = record.document_id
                refreshed_access_hash = getattr(live_doc, "access_hash", record.access_hash)
                if isinstance(refreshed_access_hash, bool) or not isinstance(
                    refreshed_access_hash, int
                ):
                    refreshed_access_hash = record.access_hash
                updated = record.model_copy(
                    update={
                        "document_id": refreshed_doc_id,
                        "access_hash": refreshed_access_hash,
                        "file_reference": bytes(raw_ref),
                        "updated_at": self._now_ts(),
                    }
                )
                record = await self.store.upsert_sticker(updated)

        return live_doc, record

    async def _download_sticker_document_bytes(
        self,
        client: Any,
        record: StickerRecord,
        *,
        thumb_size: str = "",
        progress_guard: Callable[[int, int | None], None],
    ) -> bytes | None:
        """Download raw sticker or thumb bytes via InputDocumentFileLocation with one file_reference refresh retry."""
        download_fn = getattr(client, "download_file", None)
        if not callable(download_fn):
            raise RuntimeError("Telegram client does not support download_file")

        def _make_location(rec: StickerRecord) -> types.InputDocumentFileLocation:
            return types.InputDocumentFileLocation(
                id=rec.document_id,
                access_hash=rec.access_hash,
                file_reference=rec.file_reference,
                thumb_size=thumb_size,
            )

        download_kwargs: dict[str, Any] = {"file": bytes}
        if self._accepts_kwarg(download_fn, "progress_callback"):
            download_kwargs["progress_callback"] = progress_guard

        try:
            return await self._call_rpc(download_fn, _make_location(record), **download_kwargs)
        except errors.FileReferenceExpiredError as exc:
            refreshed = await self._refresh_sticker_file_reference(client, record)
            if refreshed is None:
                _, refreshed_candidate = await self._resolve_live_sticker_document(client, record)
                if (
                    refreshed_candidate.file_reference
                    and refreshed_candidate.file_reference != record.file_reference
                ):
                    refreshed = refreshed_candidate
            if refreshed is None:
                raise MediaDownloadError(
                    0,
                    0,
                    "media_unavailable",
                    f"Sticker sticker_id={record.sticker_id!r} file reference expired and could not be refreshed",
                ) from exc
            try:
                return await self._call_rpc(
                    download_fn, _make_location(refreshed), **download_kwargs
                )
            except _MEDIA_UNAVAILABLE_RPC_ERRORS as retry_exc:
                raise MediaDownloadError(
                    0,
                    0,
                    "media_unavailable",
                    f"Sticker sticker_id={record.sticker_id!r} is unavailable: {retry_exc}",
                ) from retry_exc
        except _MEDIA_UNAVAILABLE_RPC_ERRORS as exc:
            raise MediaDownloadError(
                0,
                0,
                "media_unavailable",
                f"Sticker sticker_id={record.sticker_id!r} is unavailable: {exc}",
            ) from exc

    async def download_sticker_media(
        self,
        sticker_id: str,
        *,
        max_bytes: int | None = None,
        thumb_only: bool = False,
    ) -> DownloadedMedia:
        """Fetch read-only sticker bytes (or static preview thumbnail for animated stickers) by opaque sticker_id."""
        if not isinstance(sticker_id, str) or not sticker_id.strip():
            raise ValueError("sticker_id must be a non-empty string")
        cleaned_sticker_id = sticker_id.strip()
        if max_bytes is not None and (
            isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1
        ):
            raise ValueError("max_bytes must be a positive integer")
        if not isinstance(thumb_only, bool):
            raise ValueError("thumb_only must be a boolean")

        effective_max_bytes = (
            min(max_bytes, self.settings.media_max_bytes)
            if max_bytes is not None
            else self.settings.media_max_bytes
        )

        record = await self.store.get_sticker(cleaned_sticker_id)
        if record is None:
            raise MediaDownloadError(
                0,
                0,
                "sticker_not_found",
                f"Sticker sticker_id={cleaned_sticker_id!r} was not found in mirrored sticker store",
            )

        mime_lower = (record.mime_type or "").lower()
        is_animated = bool(
            record.animated or mime_lower in ("application/x-tgsticker", "video/webm")
        )
        want_thumb = thumb_only and is_animated
        cache_key = (cleaned_sticker_id, want_thumb)

        cached = self._sticker_media_cache.get(cache_key)
        if cached is not None:
            if len(cached.data) > effective_max_bytes:
                raise MediaDownloadError(
                    0,
                    0,
                    "media_too_large",
                    f"Cached sticker size {len(cached.data)} bytes exceeds limit of {effective_max_bytes} bytes",
                )
            return cached

        client = self._require_client()

        def _progress_guard(received: int, total: int | None) -> None:
            if received > effective_max_bytes or (
                total is not None and total > 0 and total > effective_max_bytes
            ):
                raise MediaDownloadError(
                    0,
                    0,
                    "media_too_large",
                    f"Downloaded sticker exceeds limit of {effective_max_bytes} bytes",
                )

        async with self._media_semaphore:
            if want_thumb:
                live_doc, record = await self._resolve_live_sticker_document(client, record)
                if live_doc is not None:
                    if not self._has_downloadable_thumb(live_doc, live_doc):
                        raise MediaDownloadError(
                            0,
                            0,
                            "media_unavailable",
                            "No static thumbnail available for animated sticker",
                        )
                    thumb_arg = self._select_thumb_arg(live_doc)
                    download_kwargs: dict[str, Any] = {"file": bytes, "thumb": thumb_arg}
                    if self._accepts_kwarg(client.download_media, "progress_callback"):
                        download_kwargs["progress_callback"] = _progress_guard
                    try:
                        raw_bytes = await self._call_rpc(
                            client.download_media, live_doc, **download_kwargs
                        )
                    except _MEDIA_UNAVAILABLE_RPC_ERRORS as exc:
                        raise MediaDownloadError(
                            0,
                            0,
                            "media_unavailable",
                            f"No static thumbnail available for animated sticker: {exc}",
                        ) from exc
                elif callable(getattr(client, "download_file", None)):
                    try:
                        raw_bytes = await self._download_sticker_document_bytes(
                            client,
                            record,
                            thumb_size="m",
                            progress_guard=_progress_guard,
                        )
                    except MediaDownloadError as exc:
                        if exc.reason == "media_too_large":
                            raise
                        raise MediaDownloadError(
                            0,
                            0,
                            "media_unavailable",
                            "No static thumbnail available for animated sticker",
                        ) from exc
                else:
                    raise MediaDownloadError(
                        0,
                        0,
                        "media_unavailable",
                        "No static thumbnail available for animated sticker",
                    )

                if raw_bytes is None or not isinstance(raw_bytes, (bytes, bytearray)) or len(raw_bytes) == 0:
                    raise MediaDownloadError(
                        0,
                        0,
                        "media_unavailable",
                        "No static thumbnail available for animated sticker",
                    )
                blob = bytes(raw_bytes)
                if len(blob) > effective_max_bytes:
                    raise MediaDownloadError(
                        0,
                        0,
                        "media_too_large",
                        f"Downloaded sticker thumbnail {len(blob)} bytes exceeds limit of {effective_max_bytes} bytes",
                    )
                mime_type = self._sniff_raster_mime(blob) or "image/jpeg"
                is_thumb_result = True
            else:
                raw_bytes = await self._download_sticker_document_bytes(
                    client,
                    record,
                    thumb_size="",
                    progress_guard=_progress_guard,
                )
                if raw_bytes is None or not isinstance(raw_bytes, (bytes, bytearray)) or len(raw_bytes) == 0:
                    raise MediaDownloadError(
                        0,
                        0,
                        "media_unavailable",
                        f"Telegram returned no bytes for sticker sticker_id={cleaned_sticker_id!r}",
                    )
                blob = bytes(raw_bytes)
                if len(blob) > effective_max_bytes:
                    raise MediaDownloadError(
                        0,
                        0,
                        "media_too_large",
                        f"Downloaded sticker payload {len(blob)} bytes exceeds limit of {effective_max_bytes} bytes",
                    )
                if is_animated:
                    mime_type = record.mime_type or "application/x-tgsticker"
                else:
                    mime_type = self._sniff_raster_mime(blob) or record.mime_type or "image/webp"
                is_thumb_result = False

        downloaded = DownloadedMedia(
            chat_id=0,
            msg_id=0,
            media_type="sticker",
            mime_type=mime_type,
            file_name=None,
            size_bytes=len(blob),
            is_thumb=is_thumb_result,
            data=blob,
        )
        self._sticker_media_cache.put(cache_key, downloaded)
        return downloaded

    async def _invoke_callbacks(
        self,
        callbacks: list[Callable[..., Any]],
        *args: Any,
    ) -> None:
        for cb in list(callbacks):
            await _maybe_await(cb(*args))

    @staticmethod
    def _extract_event_chat_id(event: Any, msg: Any) -> int | None:
        chat_id = getattr(event, "chat_id", None)
        if isinstance(chat_id, int) and not isinstance(chat_id, bool):
            return chat_id
        peer_id = getattr(msg, "peer_id", None)
        if peer_id is not None:
            try:
                return utils.get_peer_id(peer_id)
            except TypeError:
                return None
        return None

    async def _extract_message_peer_entity(
        self,
        event: Any,
        chat_id: int,
        *,
        is_outgoing: bool,
    ) -> Any | None:
        chat = getattr(event, "chat", None)
        if self._looks_like_entity(chat):
            return chat
        get_chat = getattr(event, "get_chat", None)
        if callable(get_chat):
            try:
                resolved = await _maybe_await(get_chat())
                if self._looks_like_entity(resolved):
                    return resolved
            except Exception:
                pass
        if not is_outgoing:
            sender = getattr(event, "sender", None)
            if self._looks_like_entity(sender):
                return sender
            get_sender = getattr(event, "get_sender", None)
            if callable(get_sender):
                try:
                    resolved = await _maybe_await(get_sender())
                    if self._looks_like_entity(resolved):
                        return resolved
                except Exception:
                    pass
        return await self._try_resolve_entity(chat_id)

    async def _on_new_message_event(self, event: Any) -> None:
        await self._handle_live_message_event(event, is_edit=False)

    async def _on_message_edited_event(self, event: Any) -> None:
        await self._handle_live_message_event(event, is_edit=True)

    async def _on_message_deleted_event(self, event: Any) -> None:
        if getattr(event, "is_private", None) is False:
            return
        if getattr(event, "is_group", False) is True or getattr(event, "is_channel", False) is True:
            return

        raw_chat_id = getattr(event, "chat_id", None)
        resolved_chat_id: int | None
        if raw_chat_id is not None:
            if isinstance(raw_chat_id, bool) or not isinstance(raw_chat_id, int):
                return
            if await self._is_blocked_peer_id(raw_chat_id):
                return
            resolved_chat_id = raw_chat_id
        else:
            # ADR 0002 §4: UpdateDeleteMessages omits chat_id for private chats.
            resolved_chat_id = None

        raw_ids = getattr(event, "deleted_ids", None)
        if raw_ids is None:
            fallback_id = getattr(event, "deleted_id", None)
            raw_ids = [fallback_id] if fallback_id is not None else []
        try:
            deleted_ids = [
                mid
                for mid in raw_ids
                if isinstance(mid, int) and not isinstance(mid, bool) and mid > 0
            ]
        except TypeError:
            return
        if not deleted_ids:
            return

        await self.store.mark_messages_deleted(
            deleted_ids,
            chat_id=resolved_chat_id,
            deleted_at=self._now_ts(),
        )
        for mid in deleted_ids:
            if resolved_chat_id is not None:
                self._media_cache.evict_message(resolved_chat_id, mid)
            else:
                self._media_cache.evict_msg_id_any_chat(mid)

    async def _handle_live_message_event(self, event: Any, *, is_edit: bool = False) -> None:
        if getattr(event, "is_private", None) is False:
            return
        if getattr(event, "is_group", False) is True or getattr(event, "is_channel", False) is True:
            return

        msg = getattr(event, "message", event)
        if isinstance(msg, types.MessageService):
            return
        peer_id = getattr(msg, "peer_id", None)
        if isinstance(peer_id, (types.PeerChat, types.PeerChannel)):
            return

        chat_id = self._extract_event_chat_id(event, msg)
        if chat_id is None or self._is_blocked_chat_id(chat_id):
            return

        is_outgoing = bool(getattr(msg, "out", False))
        entity = await self._extract_message_peer_entity(event, chat_id, is_outgoing=is_outgoing)
        if entity is not None and self._is_blocked_entity(entity, chat_id):
            return
        if self._is_blocked_chat_id(chat_id):
            return

        prepared_records, stickers = await self._prepare_records_and_stickers(
            [msg], chat_id=chat_id, is_live=True
        )
        if not prepared_records:
            return
        record = prepared_records[0]
        if stickers:
            await self.store.upsert_stickers(stickers)

        is_suppressed_human = False
        if record.is_outgoing and record.origin == "human":
            if self.ephemeral.is_suppressed_human_sent(chat_id, record.msg_id):
                is_suppressed_human = True
            elif not is_edit and self.ephemeral.match_inflight_suppressed_human_send(
                chat_id, record.text
            ):
                self.ephemeral.record_suppressed_human_sent(chat_id, record.msg_id)
                is_suppressed_human = True

        self._cache_entity_presence(chat_id, entity)
        existing_contact = await self.store.get_contact(chat_id)
        if existing_contact is None:
            await self.store.upsert_contact(
                chat_id,
                display_name=format_entity_display_name(entity, chat_id),
                username=_extract_username(entity),
                now=self._now_ts(),
            )
        elif entity is not None:
            new_display_name = format_entity_display_name(entity, chat_id)
            new_username = _extract_username(entity)
            if (
                new_display_name != existing_contact.display_name
                or new_username != existing_contact.username
            ):
                await self.store.upsert_contact(
                    chat_id,
                    display_name=new_display_name,
                    username=new_username,
                    now=self._now_ts(),
                )

        existing_msg: MessageRecord | None = None
        if is_edit:
            existing_msg = await self.store.get_message(chat_id, record.msg_id)
            if (
                record.is_outgoing
                and existing_msg is not None
                and existing_msg.origin == "daemon"
            ):
                # ADR 0004 §4: Preserve origin='daemon' across restarts so server link-preview
                # hydrations outside the in-memory LRU never trigger false human takeover.
                record = record.model_copy(update={"origin": "daemon"})

            if (
                existing_msg is not None
                and existing_msg.text == record.text
                and existing_msg.media_type == record.media_type
                and existing_msg.media_meta == record.media_meta
            ):
                # ADR 0004 §4: No-op edit (e.g. link-preview hydration) mirrors metadata silently
                # without clearing typing or firing wake/takeover callbacks.
                if record.is_outgoing and existing_msg.origin == "unknown":
                    record = record.model_copy(update={"origin": "unknown"})
                await self.store.upsert_message(record)
                return

        if not record.is_outgoing:
            await self.store.upsert_message(record)
            if not is_edit:
                self.ephemeral.clear_typing(chat_id)
                await self._invoke_callbacks(self._peer_message_callbacks, chat_id, record)
                return

            # ADR 0004 §4: Human "on-screen" wake gate requires both age and depth bounds.
            age_sec = self._now_ts() - record.timestamp
            if age_sec <= self.settings.edit_wake_max_age_sec:
                newer_count = await self.store.count_messages_after(chat_id, record.msg_id)
                if newer_count <= self.settings.edit_wake_max_depth:
                    self.ephemeral.clear_typing(chat_id)
                    previous_text = existing_msg.text if existing_msg is not None else None
                    await self._invoke_callbacks(
                        self._peer_message_edited_callbacks,
                        chat_id,
                        record,
                        previous_text,
                    )
            return

        if record.origin == "daemon":
            await self.store.upsert_message(record)
            return

        if (
            record.origin == "human"
            and (is_suppressed_human or self.ephemeral.is_suppressed_human_sent(chat_id, record.msg_id))
            and (not is_edit or existing_msg is None or existing_msg.text == record.text)
        ):
            # Cadence Protocol v1.5 §4.1: MTProto echo of a suppressed-cooldown Dashboard send
            # preserves origin='human' and last_human_message_at without triggering takeover.
            await self.store.upsert_message(record)
            await self.store.record_human_activity(
                chat_id,
                record.timestamp,
                is_human_message=True,
                update_takeover_cooldown=False,
                now=self._now_ts(),
            )
            return

        # ADR 0004 §1–2 & ADR 0006 §1: Manual outgoing owner message updates
        # last_human_activity_at + last_human_message_at and triggers takeover.
        self.ephemeral.record_human_activity(chat_id, wall_ts=record.timestamp)
        await self.store.record_human_activity(
            chat_id,
            record.timestamp,
            is_human_message=True,
            now=self._now_ts(),
        )
        await self.store.upsert_message(record)
        await self._invoke_callbacks(self._human_takeover_callbacks, chat_id, "outgoing_message")

    async def _on_read_history_inbox(self, update: Any) -> None:
        peer = getattr(update, "peer", None)
        if isinstance(peer, types.PeerUser):
            chat_id = peer.user_id
        elif isinstance(peer, int) and not isinstance(peer, bool):
            chat_id = peer
        elif peer is None:
            raw_cid = getattr(update, "chat_id", None)
            chat_id = raw_cid if isinstance(raw_cid, int) and not isinstance(raw_cid, bool) else None
        else:
            return

        if chat_id is None or await self._is_blocked_peer_id(chat_id):
            return

        max_id = getattr(update, "max_id", None)
        if not isinstance(max_id, int) or isinstance(max_id, bool) or max_id < 0:
            return

        now_ts = self._now_ts()
        updated = await self.store.advance_read_inbox_max_id(chat_id, max_id, now=now_ts)
        if updated is None:
            entity = await self._try_resolve_entity(chat_id)
            if entity is not None and not self._is_blocked_entity(entity, chat_id):
                await self.store.upsert_contact(
                    chat_id,
                    display_name=format_entity_display_name(entity, chat_id),
                    username=_extract_username(entity),
                    read_inbox_max_id=max_id,
                    now=now_ts,
                )

        if self.ephemeral.is_daemon_read_ack(chat_id, max_id):
            return

        self.ephemeral.record_human_activity(chat_id, wall_ts=now_ts)
        await self.store.record_human_activity(
            chat_id,
            now_ts,
            is_human_message=False,
            now=now_ts,
        )
        await self._invoke_callbacks(self._human_takeover_callbacks, chat_id, "read_receipt")

    async def _on_draft_message(self, update: Any) -> None:
        """Handle MTProto UpdateDraftMessage as a pre-send human takeover signal (Cadence Protocol v1.6 §3.3)."""
        peer = getattr(update, "peer", None)
        if isinstance(peer, types.PeerUser):
            chat_id = peer.user_id
        elif isinstance(peer, int) and not isinstance(peer, bool):
            chat_id = peer
        elif peer is None:
            raw_cid = getattr(update, "chat_id", None)
            chat_id = raw_cid if isinstance(raw_cid, int) and not isinstance(raw_cid, bool) else None
        else:
            return

        if chat_id is None or await self._is_blocked_peer_id(chat_id):
            return

        draft = getattr(update, "draft", None)
        if draft is None or isinstance(draft, types.DraftMessageEmpty):
            return
        raw_message = getattr(draft, "message", None)
        if not isinstance(raw_message, str) or not raw_message.strip():
            return

        now_ts = self._now_ts()
        self.ephemeral.record_human_activity(chat_id, wall_ts=now_ts)
        await self.store.record_human_activity(
            chat_id,
            now_ts,
            is_human_message=False,
            now=now_ts,
        )
        await self._invoke_callbacks(self._human_takeover_callbacks, chat_id, "draft")

    async def _on_message_reactions(self, update: Any) -> None:
        peer = getattr(update, "peer", None)
        if isinstance(peer, types.PeerUser):
            chat_id = peer.user_id
        elif isinstance(peer, int) and not isinstance(peer, bool):
            chat_id = peer
        elif peer is None:
            raw_cid = getattr(update, "chat_id", None)
            chat_id = raw_cid if isinstance(raw_cid, int) and not isinstance(raw_cid, bool) else None
        else:
            return

        if chat_id is None or await self._is_blocked_peer_id(chat_id):
            return

        msg_id = getattr(update, "msg_id", None)
        if isinstance(msg_id, bool) or not isinstance(msg_id, int) or msg_id <= 0:
            return

        reactions = extract_reactions(getattr(update, "reactions", None))
        await self.store.update_message_reactions(chat_id, msg_id, reactions)

    async def _on_raw_user_typing(self, update: Any) -> None:
        chat_id = getattr(update, "user_id", None)
        if not isinstance(chat_id, int) or isinstance(chat_id, bool):
            return
        if await self._is_blocked_peer_id(chat_id):
            return

        action = getattr(update, "action", None)
        if isinstance(action, types.SendMessageCancelAction):
            self.ephemeral.clear_typing(chat_id)
            # ADR 0005 §1: Forward typing cancellation immediately to raw webhook listeners.
            await self._invoke_callbacks(self._peer_typing_callbacks, chat_id, False, 0.0)
        else:
            self.ephemeral.mark_typing(chat_id)
            # ADR 0005 §1: Forward raw peer typing updates after denylist filtering.
            await self._invoke_callbacks(
                self._peer_typing_callbacks,
                chat_id,
                True,
                DEFAULT_TYPING_TTL_SEC,
            )

    async def _on_user_update_event(self, event: Any) -> None:
        chat_id = getattr(event, "chat_id", None)
        user_id = getattr(event, "user_id", None)
        if not isinstance(chat_id, int) or isinstance(chat_id, bool):
            chat_id = user_id if isinstance(user_id, int) and not isinstance(user_id, bool) else None
        if chat_id is None or chat_id <= 0:
            return
        if getattr(event, "is_group", False) is True or getattr(event, "is_channel", False) is True:
            return
        if isinstance(user_id, int) and not isinstance(user_id, bool) and user_id != chat_id:
            return

        status = getattr(event, "status", None)
        if status is not None and self._me_id is not None and chat_id == self._me_id:
            self._owner_status = map_user_status(status)[0]
            return

        if await self._is_blocked_peer_id(chat_id):
            return

        if status is not None:
            self._peer_presence[chat_id] = map_user_status(status)

        action = getattr(event, "action", None)
        if isinstance(action, types.SendMessageCancelAction) or getattr(event, "cancel", False) is True:
            self.ephemeral.clear_typing(chat_id)
        elif action is not None or getattr(event, "typing", False) is True:
            self.ephemeral.mark_typing(chat_id)
