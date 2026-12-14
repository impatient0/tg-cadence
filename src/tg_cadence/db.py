"""Async SQLite (WAL + trigram FTS5) persistence store and query layer (ADR 0002 & ADR 0003)."""

from __future__ import annotations

import asyncio
import base64
import binascii
import enum
import json
import math
import re
import statistics
import time
from bisect import bisect_right
from collections import Counter
from collections.abc import Collection, Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import aiosqlite

from tg_cadence.config import Settings
from tg_cadence.models import (
    IMMUTABLE_DENYLIST_CHAT_IDS,
    AbortedDraftSummary,
    ContactRecord,
    EmojiContextItem,
    InboxDialogSummary,
    InboxStatusResponse,
    MediaMetadata,
    MessageOrigin,
    MessageReaction,
    MessageRecord,
    OutboundBubble,
    OutboundJobRecord,
    OutboundJobStatus,
    PacingHistoryChat,
    PacingHistoryMessage,
    PacingHistoryResponse,
    ReactionContextItem,
    ReadChatResponse,
    SearchChatHistoryResponse,
    SearchMatch,
    StickerContextItem,
    StickerEmojiContextResponse,
    StickerEmojiContextSample,
    StickerRecord,
    StyleCandidateKind,
    StyleCandidateMessage,
    StyleCandidateSnippet,
    StyleMetrics,
    StyleProfile,
    is_chat_visible,
    is_denylisted_chat_id,
)

__all__ = [
    "ChatNotAllowedError",
    "DenylistedChatError",
    "SqliteStore",
]

_ACTIVE_JOB_STATUSES: tuple[OutboundJobStatus, ...] = ("queued", "in_progress")
_ABORTED_JOB_STATUSES: tuple[OutboundJobStatus, ...] = (
    "aborted_new_message",
    "aborted_human_takeover",
)
_CANCELLABLE_TARGET_STATUSES: tuple[OutboundJobStatus, ...] = (
    "cancelled",
    "aborted_human_takeover",
    "aborted_new_message",
    "failed",
)
_JOB_TYPE_CHECK_RE = re.compile(
    r"\bjob_type\b[^,)]*\bCHECK\s*\(|\bCHECK\s*\([^)]*\bjob_type\b",
    re.IGNORECASE,
)
_RETIRED_CONTACT_COLUMNS: frozenset[str] = frozenset(
    {
        "tags_json",
        "external_peer_id",
        "ignored",
        "allow_write",
        "autonomy_paused",
        "autonomy_paused_reason",
        "typing_patience",
    }
)
_KNOWN_ORIGINS: frozenset[str] = frozenset({"human", "daemon", "peer"})
_PLAYABLE_MEDIA_TYPES: tuple[str, str] = ("voice", "video_note")


def _parse_media_duration_sec(raw_meta_json: str | None) -> float | None:
    """Safely extract non-negative finite duration_sec from stored media_meta_json (Cadence Protocol v1.11)."""
    if not isinstance(raw_meta_json, str) or not raw_meta_json:
        return None
    try:
        parsed = json.loads(raw_meta_json)
    except (TypeError, json.JSONDecodeError):
        return None
    if not isinstance(parsed, dict):
        return None
    raw_duration = parsed.get("duration_sec")
    if isinstance(raw_duration, bool) or not isinstance(raw_duration, (int, float)):
        return None
    numeric = float(raw_duration)
    if not math.isfinite(numeric) or numeric < 0.0:
        return None
    return numeric

_STYLE_MAX_LOOKBACK_DAYS = 365
# Scan enough recent authentic owner messages so multi-week history stays visible on high-volume chats
# without breaking contiguous turn/exchange segmentation (Cadence Protocol v1.8 §4.2).
_STYLE_SCAN_LIMIT = 3000
_STYLE_RECENT_TARGET_FRAC = 0.375
_STYLE_PRECEDING_BURST_LIMIT = 100
_STYLE_TURN_GAP_SEC = 60
_STYLE_SESSION_GAP_SEC = 3600
_STYLE_MIN_TURNS = 3
_STYLE_MIN_CANDIDATES = 1
_STYLE_MAX_CANDIDATES = 100
_STYLE_DEFAULT_CANDIDATES = 40
_STYLE_MIN_PROMPT_GAP_SEC = 60
_STYLE_MAX_PROMPT_GAP_SEC = 86400
_STYLE_DEFAULT_PROMPT_GAP_SEC = 1800
_STYLE_MIN_EXCHANGE_TURNS = 1
_STYLE_MAX_EXCHANGE_TURNS = 12
_STYLE_DEFAULT_EXCHANGE_TURNS = 6
_STYLE_MAX_SNIPPET_MESSAGES = 30
_STYLE_SHORT_REPLY_MAX_CHARS = 25

_STICKER_CTX_MIN_LOOKBACK_DAYS = 1
_STICKER_CTX_MAX_LOOKBACK_DAYS = 365
_STICKER_CTX_DEFAULT_LOOKBACK_DAYS = 180
_STICKER_CTX_MIN_STICKERS = 1
_STICKER_CTX_MAX_STICKERS = 50
_STICKER_CTX_DEFAULT_STICKERS = 15
_STICKER_CTX_MIN_EMOJIS = 1
_STICKER_CTX_MAX_EMOJIS = 30
_STICKER_CTX_DEFAULT_EMOJIS = 10
_STICKER_CTX_MIN_REACTIONS = 1
_STICKER_CTX_MAX_REACTIONS = 30
_STICKER_CTX_DEFAULT_REACTIONS = 10
_STICKER_CTX_MIN_SAMPLES = 1
_STICKER_CTX_MAX_SAMPLES = 10
_STICKER_CTX_DEFAULT_SAMPLES = 3
_STICKER_CTX_MIN_CONTEXT_BEFORE = 0
_STICKER_CTX_MAX_CONTEXT_BEFORE = 10
_STICKER_CTX_DEFAULT_CONTEXT_BEFORE = 4

_PACING_MAX_CHATS = 100
_PACING_DEFAULT_MAX_CHATS = 25
_PACING_MAX_MESSAGES_PER_CHAT = 2000
_PACING_DEFAULT_MAX_MESSAGES_PER_CHAT = 500
_PACING_MAX_TOTAL_MESSAGES = 25000
_PACING_DEFAULT_MAX_TOTAL_MESSAGES = 10000
_VOLUME_WINDOW_MIN_DAYS = 1
_VOLUME_WINDOW_MAX_DAYS = 90

_EMOJI_UNIT = (
    r"(?:"
    r"[\U0001F1E6-\U0001F1FF]{2}"
    r"|[0-9#*]\uFE0F?\u20E3"
    r"|[\U0001F300-\U0001F3FA\U0001F400-\U0001F5FF\U0001F600-\U0001F64F"
    r"\U0001F680-\U0001F6FF\U0001F7E0-\U0001F7EB\U0001F900-\U0001F9FF"
    r"\U0001FA70-\U0001FAFF"
    r"\U0001F004\U0001F0CF\U0001F18E\U0001F191-\U0001F19A"
    r"\U0001F201-\U0001F202\U0001F21A\U0001F22F\U0001F232-\U0001F23A\U0001F250-\U0001F251"
    r"\u231A-\u231B\u23E9-\u23F3\u23F8-\u23FA\u25FD-\u25FE\u2614-\u2615\u2648-\u2653"
    r"\u267F\u2693\u26A1\u26AA-\u26AB\u26BD-\u26BE\u26C4-\u26C5\u26CE\u26D4\u26EA"
    r"\u26F2-\u26F3\u26F5\u26FA\u26FD\u2705\u270A-\u270B\u2728\u274C\u274E"
    r"\u2753-\u2755\u2757\u2764\u2795-\u2797\u27B0\u27BF\u2B1B-\u2B1C\u2B50\u2B55]"
    r"[\uFE0F\U0001F3FB-\U0001F3FF]*[\U000E0020-\U000E007F]*"
    r"|[\u00A9\u00AE\u203C\u2049\u2122\u2139\u2194-\u2199\u21A9-\u21AA\u2328\u23CF"
    r"\u24C2\u25AA-\u25AB\u25B6\u25C0\u25FB-\u25FC\u2600-\u26FF\u2700-\u27BF"
    r"\u2934-\u2935\u2B05-\u2B07\u3030\u303D\u3297\u3299]\uFE0F[\U0001F3FB-\U0001F3FF]*"
    r")"
)
_EMOJI_RE = re.compile(f"{_EMOJI_UNIT}(?:\\u200D{_EMOJI_UNIT})*")


class _UnsetType(enum.Enum):
    UNSET = enum.auto()


_UNSET = _UnsetType.UNSET


class DenylistedChatError(ValueError):
    """Raised when reading or writing a Telegram service, OTP, Saved Messages, or denylisted chat."""


class ChatNotAllowedError(ValueError):
    """Raised when reading or writing a chat outside configured ALLOWED_CHAT_IDS (ADR 0006 §2)."""


# ADR 0002 §4 & ADR 0006 §1: Canonical SQLite schema with WAL, trigram FTS5, and pure-mirror contacts.
_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS contacts (
    chat_id                INTEGER PRIMARY KEY,
    username               TEXT,
    display_name           TEXT NOT NULL,
    read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
    last_human_activity_at INTEGER,
    last_human_message_at  INTEGER,
    created_at             INTEGER NOT NULL,
    updated_at             INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS messages (
    rowid_pk         INTEGER PRIMARY KEY AUTOINCREMENT,
    chat_id          INTEGER NOT NULL,
    msg_id           INTEGER NOT NULL,
    sender_id        INTEGER,
    is_outgoing      INTEGER NOT NULL CHECK (is_outgoing IN (0, 1)),
    origin           TEXT NOT NULL DEFAULT 'unknown'
                     CHECK (origin IN ('human', 'daemon', 'peer', 'unknown')),
    text             TEXT,
    media_type       TEXT,
    media_meta_json  TEXT,
    reply_to_msg_id  INTEGER,
    timestamp        INTEGER NOT NULL,
    edited_at        INTEGER,
    deleted_at       INTEGER,
    reactions_json   TEXT,
    ingested_at      INTEGER NOT NULL,
    UNIQUE (chat_id, msg_id)
);

CREATE INDEX IF NOT EXISTS idx_messages_chat_msgid ON messages (chat_id, msg_id DESC);
CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages (chat_id, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages (timestamp DESC);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    text,
    chat_id UNINDEXED,
    msg_id UNINDEXED,
    content='messages',
    content_rowid='rowid_pk',
    tokenize='trigram'
);

CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
    VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
END;

CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
    VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
END;

CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text, chat_id, msg_id)
    VALUES ('delete', old.rowid_pk, old.text, old.chat_id, old.msg_id);
    INSERT INTO messages_fts(rowid, text, chat_id, msg_id)
    VALUES (new.rowid_pk, new.text, new.chat_id, new.msg_id);
END;

CREATE TABLE IF NOT EXISTS outbound_jobs (
    job_id            TEXT PRIMARY KEY,
    chat_id           INTEGER NOT NULL,
    job_type          TEXT NOT NULL,
    bubbles_json      TEXT,
    payload_json      TEXT,
    up_to_msg_id      INTEGER,
    mark_read         INTEGER NOT NULL DEFAULT 1 CHECK (mark_read IN (0, 1)),
    patience          REAL CHECK (patience IS NULL OR (patience >= 0.0 AND patience <= 1.0)),
    reply_to_msg_id   INTEGER,
    status            TEXT NOT NULL CHECK (status IN (
                          'queued', 'in_progress', 'sent', 'completed',
                          'aborted_new_message', 'aborted_human_takeover',
                          'cancelled', 'failed'
                      )),
    sent_msg_ids_json TEXT NOT NULL DEFAULT '[]',
    error             TEXT,
    created_at        INTEGER NOT NULL,
    updated_at        INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_outbound_jobs_chat_status
    ON outbound_jobs (chat_id, status, created_at DESC);

CREATE TABLE IF NOT EXISTS stickers (
    sticker_id       TEXT PRIMARY KEY,
    document_id      INTEGER NOT NULL,
    access_hash      INTEGER NOT NULL,
    file_reference   BLOB NOT NULL,
    sticker_set_id   INTEGER,
    sticker_set_name TEXT,
    sticker_emoji    TEXT,
    mime_type        TEXT,
    animated         INTEGER NOT NULL DEFAULT 0 CHECK (animated IN (0, 1)),
    source_chat_id   INTEGER,
    source_msg_id    INTEGER,
    updated_at       INTEGER NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_stickers_set_id
    ON stickers (sticker_set_id)
    WHERE sticker_set_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS sticker_sets (
    sticker_set_id   INTEGER PRIMARY KEY,
    sticker_set_name TEXT NOT NULL,
    updated_at       INTEGER NOT NULL
);
"""


def _validate_int(value: Any, name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    return value


def _resolve_now(now: int | None) -> int:
    if now is None:
        return int(time.time())
    return _validate_int(now, "now")


def _sql_casefold(value: str | None) -> str | None:
    if value is None:
        return None
    return value.casefold()


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def _escape_fts5_phrase(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


def _build_snippet(text: str, query: str, *, radius: int = 40) -> str:
    if not text:
        return ""
    folded_text = text.casefold()
    folded_query = query.casefold()
    match_idx = folded_text.find(folded_query)
    if match_idx < 0:
        max_len = (radius * 2) + len(query)
        return text if len(text) <= max_len else text[:max_len].rstrip() + "..."
    start = max(0, min(match_idx, len(text)) - radius)
    end = min(len(text), max(0, match_idx) + len(query) + radius)
    snippet = text[start:end]
    if start > 0:
        snippet = "..." + snippet
    if end < len(text):
        snippet = snippet + "..."
    return snippet


def _truncate_preview(text: str, max_chars: int) -> str:
    if max_chars == 0:
        return ""
    if len(text) <= max_chars:
        return text
    if max_chars <= 3:
        return text[:max_chars]
    return text[: max_chars - 3] + "..."


def _extract_emojis(text: str) -> list[str]:
    return _EMOJI_RE.findall(text)


@dataclass(frozen=True, slots=True)
class _SegmentedCandidateTurn:
    """Segmented authentic owner turn or multi-turn exchange with gap-bounded bursts (Cadence Protocol v1.7 / v1.8, ADR 0005 §3)."""

    kind: StyleCandidateKind
    peer_messages: list[StyleCandidateMessage]
    owner_messages: list[StyleCandidateMessage]
    start_ts: int
    end_ts: int
    messages: tuple[StyleCandidateMessage, ...] | None = None


def _parse_sticker_meta_fields(
    raw_meta: str | None,
) -> tuple[str | None, str | None, str | None, bool | None]:
    if not raw_meta:
        return None, None, None, None
    try:
        parsed = json.loads(raw_meta)
    except (TypeError, json.JSONDecodeError):
        return None, None, None, None
    if not isinstance(parsed, dict):
        return None, None, None, None
    raw_emoji = parsed.get("sticker_emoji")
    sticker_emoji = raw_emoji if isinstance(raw_emoji, str) and raw_emoji else None
    raw_id = parsed.get("sticker_id")
    sticker_id = raw_id if isinstance(raw_id, str) and raw_id else None
    raw_set_name = parsed.get("sticker_set_name")
    sticker_set_name = raw_set_name if isinstance(raw_set_name, str) and raw_set_name else None
    raw_animated = parsed.get("sticker_animated")
    sticker_animated = raw_animated if isinstance(raw_animated, bool) else None
    return sticker_emoji, sticker_id, sticker_set_name, sticker_animated


def _parse_style_reactions(
    raw_reactions: str | None,
    *,
    msg_id: int,
    is_outgoing: bool,
    daemon_reactions: set[tuple[int, str]],
) -> list[MessageReaction]:
    if not raw_reactions:
        return []
    try:
        entries = json.loads(raw_reactions)
    except (TypeError, json.JSONDecodeError):
        return []
    if not isinstance(entries, list):
        return []
    reactions: list[MessageReaction] = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        emoji = entry.get("emoji")
        if not isinstance(emoji, str) or not emoji:
            continue
        raw_count = entry.get("count", 1)
        if isinstance(raw_count, bool) or not isinstance(raw_count, int) or raw_count < 1:
            continue
        chosen = entry.get("chosen") is True
        # Cadence Protocol v1.7 / v1.9 §4.2: exclude daemon-placed send_reaction markers from owner style evidence.
        if chosen and (msg_id, emoji) in daemon_reactions:
            if raw_count <= 1:
                continue
            reactions.append(MessageReaction(emoji=emoji, count=raw_count - 1, chosen=False))
            continue
        reactions.append(MessageReaction(emoji=emoji, count=raw_count, chosen=chosen))
    return reactions


def _row_to_style_candidate_message(
    row: aiosqlite.Row,
    *,
    daemon_reactions: set[tuple[int, str]],
    sticker_meta_map: dict[str, tuple[str | None, str | None, bool]] | None = None,
) -> StyleCandidateMessage:
    msg_id = int(row["msg_id"])
    is_outgoing = bool(row["is_outgoing"])
    raw_reply_to = row["reply_to_msg_id"]
    reply_to_msg_id = (
        int(raw_reply_to)
        if raw_reply_to is not None and not isinstance(raw_reply_to, bool)
        else None
    )
    media_type = row["media_type"]
    sticker_emoji, sticker_id, sticker_set_name, sticker_animated = _parse_sticker_meta_fields(
        row["media_meta_json"]
    )
    if sticker_id is not None and sticker_meta_map is not None:
        fallback = sticker_meta_map.get(sticker_id)
        if fallback is not None:
            fb_set_name, fb_emoji, fb_animated = fallback
            if sticker_set_name is None:
                sticker_set_name = fb_set_name
            if sticker_emoji is None:
                sticker_emoji = fb_emoji
            if sticker_animated is None:
                sticker_animated = fb_animated
    return StyleCandidateMessage(
        msg_id=msg_id,
        role="owner" if is_outgoing else "peer",
        timestamp=int(row["timestamp"]),
        text=row["text"],
        reply_to_msg_id=reply_to_msg_id,
        media_type=media_type,
        sticker_emoji=sticker_emoji,
        sticker_id=sticker_id,
        sticker_set_name=sticker_set_name,
        sticker_animated=sticker_animated,
        reactions=_parse_style_reactions(
            row["reactions_json"],
            msg_id=msg_id,
            is_outgoing=is_outgoing,
            daemon_reactions=daemon_reactions,
        ),
    )


def _classify_candidate_kind(
    peer_messages: Sequence[StyleCandidateMessage],
    owner_messages: Sequence[StyleCandidateMessage],
    *,
    has_resolved_peer_reply_target: bool = False,
) -> StyleCandidateKind:
    """Classify candidate snippet kind per Cadence Protocol v1.7 / v1.8 §4.2 and Envoy ADR 0012 §2."""
    has_reply_to = any(msg.reply_to_msg_id is not None for msg in owner_messages)
    if not peer_messages:
        # Cadence Protocol v1.8 §4.2: peerless owner replies without a resolvable peer target are owner_initiated.
        if has_reply_to and has_resolved_peer_reply_target:
            return "quote_reply"
        return "owner_initiated"
    if has_reply_to:
        return "quote_reply"
    if len(owner_messages) == 1:
        owner_text = (owner_messages[0].text or "").strip()
        has_owner_reaction = any(
            reaction.chosen for peer_msg in peer_messages for reaction in peer_msg.reactions
        )
        if len(owner_text) <= _STYLE_SHORT_REPLY_MAX_CHARS or has_owner_reaction:
            return "reaction_or_short"
    return "reply"


def _candidate_dedup_key(turn: _SegmentedCandidateTurn) -> str | None:
    if (
        len(turn.owner_messages) == 1
        and turn.owner_messages[0].reply_to_msg_id is None
        and turn.owner_messages[0].media_type is None
        and turn.owner_messages[0].text is not None
    ):
        return turn.owner_messages[0].text.strip().casefold()
    return None


def _classify_candidate_bucket(turn: _SegmentedCandidateTurn) -> str:
    """Classify candidate turn into shape/kind bucket for stratified sampling (Cadence Protocol v1.7 / v1.9, ADR 0005 §3)."""
    if turn.kind == "reaction":
        return "reaction"
    if turn.kind == "quote_reply":
        return "quote_reply"
    if turn.kind == "owner_initiated":
        return "owner_initiated_multi" if len(turn.owner_messages) >= 2 else "owner_initiated"
    if len(turn.owner_messages) >= 2:
        return "multi_bubble_reply"
    if turn.kind == "reaction_or_short":
        return "reaction_or_short"
    return "reply_substantive"


def _select_style_candidates(
    segmented_turns: Sequence[_SegmentedCandidateTurn],
    *,
    max_candidates: int = _STYLE_DEFAULT_CANDIDATES,
) -> list[StyleCandidateSnippet]:
    """Select recency-, day-, session-, kind-, and shape-stratified snippets in chronological order (Cadence Protocol v1.7 / v1.8 §4.2, ADR 0005 §3)."""
    total = len(segmented_turns)
    target_count = min(max_candidates, total)
    if total <= target_count:
        chosen_indices = list(range(total))
    else:
        # Cluster consecutive turns separated by >= 1h (3600s) gaps into conversation sessions (ADR 0005 §3).
        session_ids: list[int] = [0]
        for idx in range(1, total):
            gap_sec = segmented_turns[idx].start_ts - segmented_turns[idx - 1].end_ts
            prev_session = session_ids[-1]
            session_ids.append(
                prev_session + 1 if gap_sec >= _STYLE_SESSION_GAP_SEC else prev_session
            )
        num_sessions = session_ids[-1] + 1

        # Bucket turns into 24h windows anchored at the latest turn so a single dense evening
        # (even spanning UTC midnight or multiple <1h-separated sessions) stays in one day bucket.
        max_end_ts = max(turn.end_ts for turn in segmented_turns)
        day_ids = [max(0, (max_end_ts - turn.start_ts) // 86400) for turn in segmented_turns]
        unique_days_chrono = sorted(set(day_ids), reverse=True)
        num_days = len(unique_days_chrono)

        # Partition recent (~1/3) vs older (~2/3) by active days when >= 2 days exist (falling back to
        # sessions or turn index on single-day fixtures) and soften recent target to ~37.5% so one dense
        # evening cannot crowd out earlier weeks.
        if num_days >= 2:
            recent_day_count = max(1, round(num_days / 3))
            recent_day_set = set(unique_days_chrono[-recent_day_count:])
            older_indices = [idx for idx in range(total) if day_ids[idx] not in recent_day_set]
            recent_indices = [idx for idx in range(total) if day_ids[idx] in recent_day_set]
            per_day_cap: int | None = max(1, math.ceil(target_count / num_days))
            per_session_cap: int | None = max(1, math.ceil(target_count / num_sessions))
        elif num_sessions >= 2:
            recent_sessions = max(1, round(num_sessions / 3))
            split_session = num_sessions - recent_sessions
            older_indices = [idx for idx in range(total) if session_ids[idx] < split_session]
            recent_indices = [idx for idx in range(total) if session_ids[idx] >= split_session]
            per_day_cap = None
            per_session_cap = max(1, math.ceil(target_count / num_sessions))
        else:
            recent_size = max(1, round(total / 3))
            split_idx = total - recent_size
            older_indices = list(range(0, split_idx))
            recent_indices = list(range(split_idx, total))
            per_day_cap = None
            per_session_cap = None

        recent_target = min(len(recent_indices), round(target_count * _STYLE_RECENT_TARGET_FRAC))
        older_target = target_count - recent_target
        if older_target > len(older_indices):
            older_target = len(older_indices)
            recent_target = min(len(recent_indices), target_count - older_target)

        kinds = [turn.kind for turn in segmented_turns]
        buckets = [_classify_candidate_bucket(turn) for turn in segmented_turns]
        dedup_keys = [_candidate_dedup_key(turn) for turn in segmented_turns]
        older_kinds = {kinds[idx] for idx in older_indices}
        recent_kinds = {kinds[idx] for idx in recent_indices}

        selected_set: set[int] = set()
        used_keys: set[str] = set()
        day_counts: Counter[int] = Counter()
        session_counts: Counter[int] = Counter()
        kind_counts: Counter[str] = Counter()
        bucket_counts: Counter[str] = Counter()
        recent_picked = 0
        older_picked = 0

        def _pick_from_pool(
            pool: list[int],
            limit: int,
            *,
            other_pool_kinds: set[str],
            prefer_latest: bool,
            session_cap: int | None,
            day_cap: int | None,
            allow_duplicates: bool,
        ) -> int:
            if limit <= 0 or not pool:
                return 0
            picked_positions = [pos for pos, idx in enumerate(pool) if idx in selected_set]
            picked_here = 0
            pool_len = len(pool)

            while picked_here < limit:
                best_pos: int | None = None
                best_score: tuple[int, int, int, int, int, int, int, int, int] | None = None
                for pos, idx in enumerate(pool):
                    if idx in selected_set:
                        continue
                    day_id = day_ids[idx]
                    if day_cap is not None and day_counts[day_id] >= day_cap:
                        continue
                    sess_id = session_ids[idx]
                    if session_cap is not None and session_counts[sess_id] >= session_cap:
                        continue
                    dkey = dedup_keys[idx]
                    if not allow_duplicates and dkey is not None and dkey in used_keys:
                        continue

                    kind = kinds[idx]
                    bucket = buckets[idx]
                    if not picked_positions:
                        spacing_score = pos if prefer_latest else -abs(pos - (pool_len // 2))
                    else:
                        spacing_score = min(abs(pos - p) for p in picked_positions)

                    unseen_kind = 1 if kind_counts[kind] == 0 else 0
                    pool_exclusive_unseen_kind = (
                        1 if unseen_kind and kind not in other_pool_kinds else 0
                    )
                    score = (
                        unseen_kind,
                        pool_exclusive_unseen_kind,
                        1 if bucket_counts[bucket] == 0 else 0,
                        -day_counts[day_id],
                        -session_counts[sess_id],
                        -kind_counts[kind],
                        -bucket_counts[bucket],
                        spacing_score,
                        pos,
                    )
                    if best_score is None or score > best_score:
                        best_score = score
                        best_pos = pos

                if best_pos is None:
                    break

                chosen_idx = pool[best_pos]
                selected_set.add(chosen_idx)
                picked_positions.append(best_pos)
                picked_here += 1
                day_counts[day_ids[chosen_idx]] += 1
                session_counts[session_ids[chosen_idx]] += 1
                kind_counts[kinds[chosen_idx]] += 1
                bucket_counts[buckets[chosen_idx]] += 1
                dkey = dedup_keys[chosen_idx]
                if dkey is not None:
                    used_keys.add(dkey)

            return picked_here

        # Cadence Protocol v1.9 §4.2: reserve a stratified share of max_candidates for kind: "reaction"
        # when reaction-only turns exist, bounded by recent/older balance so recent bursts cannot dominate.
        reaction_indices = [idx for idx in range(total) if kinds[idx] == "reaction"]
        non_reaction_count = total - len(reaction_indices)
        if target_count >= 2 and reaction_indices and non_reaction_count > 0:
            rxn_quota = min(len(reaction_indices), max(1, target_count // 5))
            recent_rxn_pool = [idx for idx in recent_indices if kinds[idx] == "reaction"]
            older_rxn_pool = [idx for idx in older_indices if kinds[idx] == "reaction"]

            ideal_recent_rxn = round(rxn_quota * (recent_target / target_count))
            recent_rxn_need = min(len(recent_rxn_pool), recent_target, ideal_recent_rxn)
            older_rxn_need = min(len(older_rxn_pool), older_target, rxn_quota - recent_rxn_need)
            remaining_rxn_quota = rxn_quota - (recent_rxn_need + older_rxn_need)
            if remaining_rxn_quota > 0:
                extra_older = min(
                    len(older_rxn_pool) - older_rxn_need,
                    older_target - older_rxn_need,
                    remaining_rxn_quota,
                )
                older_rxn_need += extra_older
                remaining_rxn_quota -= extra_older
            if remaining_rxn_quota > 0:
                extra_recent = min(
                    len(recent_rxn_pool) - recent_rxn_need,
                    recent_target - recent_rxn_need,
                    remaining_rxn_quota,
                )
                recent_rxn_need += extra_recent

            recent_rxn_picked = 0
            older_rxn_picked = 0
            for session_cap, day_cap in (
                (per_session_cap, per_day_cap),
                (None, per_day_cap),
                (None, None),
            ):
                if recent_rxn_picked < recent_rxn_need:
                    picked = _pick_from_pool(
                        recent_rxn_pool,
                        recent_rxn_need - recent_rxn_picked,
                        other_pool_kinds=older_kinds,
                        prefer_latest=True,
                        session_cap=session_cap,
                        day_cap=day_cap,
                        allow_duplicates=True,
                    )
                    recent_rxn_picked += picked
                    recent_picked += picked
                if older_rxn_picked < older_rxn_need:
                    picked = _pick_from_pool(
                        older_rxn_pool,
                        older_rxn_need - older_rxn_picked,
                        other_pool_kinds=recent_kinds,
                        prefer_latest=False,
                        session_cap=session_cap,
                        day_cap=day_cap,
                        allow_duplicates=True,
                    )
                    older_rxn_picked += picked
                    older_picked += picked

        for session_cap, day_cap, allow_duplicates, respect_targets in (
            (per_session_cap, per_day_cap, False, True),
            (None, per_day_cap, False, True),
            (None, None, False, True),
            (None, None, False, False),
            (per_session_cap, per_day_cap, True, True),
            (None, None, True, False),
        ):
            if len(selected_set) >= target_count:
                break
            recent_need = (
                max(0, recent_target - recent_picked)
                if respect_targets
                else target_count - len(selected_set)
            )
            recent_picked += _pick_from_pool(
                recent_indices,
                recent_need,
                other_pool_kinds=older_kinds,
                prefer_latest=True,
                session_cap=session_cap,
                day_cap=day_cap,
                allow_duplicates=allow_duplicates,
            )
            older_need = (
                max(0, older_target - older_picked)
                if respect_targets
                else target_count - len(selected_set)
            )
            older_picked += _pick_from_pool(
                older_indices,
                older_need,
                other_pool_kinds=recent_kinds,
                prefer_latest=False,
                session_cap=session_cap,
                day_cap=day_cap,
                allow_duplicates=allow_duplicates,
            )

        chosen_indices = sorted(selected_set)

    return [
        StyleCandidateSnippet(
            snippet_id=f"s{seq_num}",
            kind=segmented_turns[turn_idx].kind,
            messages=list(
                segmented_turns[turn_idx].messages
                if segmented_turns[turn_idx].messages is not None
                else [
                    *segmented_turns[turn_idx].peer_messages,
                    *segmented_turns[turn_idx].owner_messages,
                ]
            ),
        )
        for seq_num, turn_idx in enumerate(chosen_indices, start=1)
    ]


def _collect_resolved_peer_targets(
    owner_messages: Sequence[StyleCandidateMessage],
    existing_msg_ids: set[int],
    peer_reply_targets: Mapping[int, StyleCandidateMessage] | None,
) -> list[StyleCandidateMessage]:
    """Return deduplicated resolved peer reply targets absent from existing_msg_ids in chronological order."""
    if not peer_reply_targets:
        return []
    targets: list[StyleCandidateMessage] = []
    seen_ids: set[int] = set()
    for msg in owner_messages:
        rid = msg.reply_to_msg_id
        if rid is None or rid in existing_msg_ids or rid in seen_ids:
            continue
        target = peer_reply_targets.get(rid)
        if target is not None:
            seen_ids.add(rid)
            targets.append(target)
    targets.sort(key=lambda m: (m.timestamp, m.msg_id))
    return targets


def _cap_single_turn_messages(
    turn: _SegmentedCandidateTurn,
    *,
    max_messages: int = _STYLE_MAX_SNIPPET_MESSAGES,
    peer_reply_targets: Mapping[int, StyleCandidateMessage] | None = None,
) -> _SegmentedCandidateTurn:
    owner_kept = list(turn.owner_messages[-max_messages:])
    owner_ids = {m.msg_id for m in owner_kept}
    remaining_room = max(0, max_messages - len(owner_kept))
    referenced_targets = _collect_resolved_peer_targets(
        owner_kept,
        owner_ids,
        peer_reply_targets,
    )
    if len(referenced_targets) > remaining_room:
        targets_kept = referenced_targets[-remaining_room:] if remaining_room > 0 else []
    else:
        targets_kept = referenced_targets
    target_ids = {m.msg_id for m in targets_kept}

    peer_room = max(0, remaining_room - len(targets_kept))
    unreferenced_peers = [m for m in turn.peer_messages if m.msg_id not in target_ids]
    peer_kept = unreferenced_peers[-peer_room:] if peer_room > 0 else []

    in_turn_peer_ids = {p.msg_id for p in turn.peer_messages}
    if (
        len(turn.peer_messages) + len(turn.owner_messages) <= max_messages
        and all(m.msg_id in in_turn_peer_ids for m in targets_kept)
    ):
        return turn

    combined_msgs = [*targets_kept, *peer_kept, *owner_kept]
    combined_msgs.sort(key=lambda m: (m.timestamp, m.msg_id))
    all_peers = sorted([*targets_kept, *peer_kept], key=lambda m: (m.timestamp, m.msg_id))
    return _SegmentedCandidateTurn(
        kind=turn.kind,
        peer_messages=all_peers,
        owner_messages=owner_kept,
        start_ts=turn.start_ts,
        end_ts=turn.end_ts,
        messages=tuple(combined_msgs),
    )


def _widen_candidate_turns(
    segmented_turns: Sequence[_SegmentedCandidateTurn],
    *,
    max_exchange_turns: int,
    max_prompt_gap_sec: int,
    max_messages: int = _STYLE_MAX_SNIPPET_MESSAGES,
    peer_reply_targets: Mapping[int, StyleCandidateMessage] | None = None,
) -> list[_SegmentedCandidateTurn]:
    """Widen contiguous gap-bounded alternating peer<->owner turns up to max_exchange_turns (Cadence Protocol v1.8 §4.2)."""
    if not segmented_turns:
        return []
    if max_exchange_turns <= 1:
        return [
            _cap_single_turn_messages(
                t,
                max_messages=max_messages,
                peer_reply_targets=peer_reply_targets,
            )
            for t in segmented_turns
        ]

    widened: list[_SegmentedCandidateTurn] = []
    idx = 0
    total_turns = len(segmented_turns)
    while idx < total_turns:
        first = _cap_single_turn_messages(
            segmented_turns[idx],
            max_messages=max_messages,
            peer_reply_targets=peer_reply_targets,
        )
        first_msgs = (
            list(first.messages)
            if first.messages is not None
            else [*first.peer_messages, *first.owner_messages]
        )
        block = [first]
        extra_targets: list[StyleCandidateMessage] = []
        block_msg_ids = {m.msg_id for m in first_msgs}
        turn_count = 1 if not segmented_turns[idx].peer_messages else 2
        msg_count = len(first_msgs)

        while idx + 1 < total_turns:
            nxt = segmented_turns[idx + 1]
            if not nxt.peer_messages:
                break
            gap_sec = nxt.peer_messages[0].timestamp - block[-1].end_ts
            if gap_sec > max_prompt_gap_sec:
                break
            if turn_count + 2 > max_exchange_turns:
                break
            nxt_msgs = len(nxt.peer_messages) + len(nxt.owner_messages)
            nxt_base_ids = {m.msg_id for m in nxt.peer_messages} | {
                m.msg_id for m in nxt.owner_messages
            }
            nxt_extra_targets = _collect_resolved_peer_targets(
                nxt.owner_messages,
                block_msg_ids | nxt_base_ids,
                peer_reply_targets,
            )
            if msg_count + nxt_msgs + len(nxt_extra_targets) > max_messages:
                break
            block.append(nxt)
            extra_targets.extend(nxt_extra_targets)
            block_msg_ids.update(nxt_base_ids)
            block_msg_ids.update(m.msg_id for m in nxt_extra_targets)
            turn_count += 2
            msg_count += nxt_msgs + len(nxt_extra_targets)
            idx += 1

        if len(block) == 1:
            widened.append(first)
        else:
            combined_msgs: list[StyleCandidateMessage] = [*first_msgs]
            combined_peer: list[StyleCandidateMessage] = [*first.peer_messages]
            combined_owner: list[StyleCandidateMessage] = [*first.owner_messages]
            seen_ids = {m.msg_id for m in combined_msgs}
            for item in block[1:]:
                combined_peer.extend(item.peer_messages)
                combined_owner.extend(item.owner_messages)
                for msg in (*item.peer_messages, *item.owner_messages):
                    if msg.msg_id not in seen_ids:
                        seen_ids.add(msg.msg_id)
                        combined_msgs.append(msg)
            for target in extra_targets:
                if target.msg_id not in seen_ids:
                    seen_ids.add(target.msg_id)
                    combined_msgs.append(target)
            if extra_targets:
                combined_msgs.sort(key=lambda m: (m.timestamp, m.msg_id))
            combined_kind: StyleCandidateKind = (
                "quote_reply"
                if any(item.kind == "quote_reply" for item in block)
                else "reply"
            )
            widened.append(
                _SegmentedCandidateTurn(
                    kind=combined_kind,
                    peer_messages=combined_peer,
                    owner_messages=combined_owner,
                    start_ts=block[0].start_ts,
                    end_ts=block[-1].end_ts,
                    messages=tuple(combined_msgs),
                )
            )
        idx += 1
    return widened


def _segment_candidate_turns(
    dialog_rows: Sequence[aiosqlite.Row],
    authentic_owner_text_ids: set[int],
    *,
    daemon_sent_msg_ids: set[int],
    daemon_reactions: set[tuple[int, str]],
    max_prompt_gap_sec: int,
    sticker_meta_map: dict[str, tuple[str | None, str | None, bool]] | None = None,
    peer_reply_targets: Mapping[int, StyleCandidateMessage] | None = None,
) -> list[_SegmentedCandidateTurn]:
    """Group <60s consecutive authentic owner bubbles into turns with <= max_prompt_gap_sec peer bursts (Cadence Protocol v1.7, Envoy ADR 0012 §2)."""
    turns: list[_SegmentedCandidateTurn] = []
    pending_peer_burst: list[StyleCandidateMessage] = []
    current_peer_burst: list[StyleCandidateMessage] = []
    current_owner_msgs: list[StyleCandidateMessage] = []
    first_owner_ts: int | None = None
    last_owner_ts: int | None = None

    def _flush() -> None:
        nonlocal current_peer_burst, current_owner_msgs, first_owner_ts, last_owner_ts
        if current_owner_msgs:
            assert first_owner_ts is not None and last_owner_ts is not None
            has_resolved_peer_reply_target = bool(
                peer_reply_targets
                and any(
                    msg.reply_to_msg_id is not None
                    and msg.reply_to_msg_id in peer_reply_targets
                    for msg in current_owner_msgs
                )
            )
            turns.append(
                _SegmentedCandidateTurn(
                    kind=_classify_candidate_kind(
                        current_peer_burst,
                        current_owner_msgs,
                        has_resolved_peer_reply_target=has_resolved_peer_reply_target,
                    ),
                    peer_messages=current_peer_burst,
                    owner_messages=current_owner_msgs,
                    start_ts=first_owner_ts,
                    end_ts=last_owner_ts,
                )
            )
        current_peer_burst = []
        current_owner_msgs = []
        first_owner_ts = None
        last_owner_ts = None

    for row in dialog_rows:
        msg_id = int(row["msg_id"])
        ts = int(row["timestamp"])
        is_outgoing = bool(row["is_outgoing"])
        if not is_outgoing:
            _flush()
            peer_msg = _row_to_style_candidate_message(
                row,
                daemon_reactions=daemon_reactions,
                sticker_meta_map=sticker_meta_map,
            )
            if (
                pending_peer_burst
                and (ts - pending_peer_burst[-1].timestamp) > max_prompt_gap_sec
            ):
                pending_peer_burst = [peer_msg]
            else:
                pending_peer_burst.append(peer_msg)
        elif msg_id in authentic_owner_text_ids:
            owner_msg = _row_to_style_candidate_message(
                row,
                daemon_reactions=daemon_reactions,
                sticker_meta_map=sticker_meta_map,
            )
            if (
                current_owner_msgs
                and last_owner_ts is not None
                and (ts - last_owner_ts) < _STYLE_TURN_GAP_SEC
            ):
                current_owner_msgs.append(owner_msg)
            else:
                _flush()
                # Cadence Protocol v1.7 §4.2: attach preceding peer burst ONLY when gap <= max_prompt_gap_sec.
                if (
                    pending_peer_burst
                    and (ts - pending_peer_burst[-1].timestamp) <= max_prompt_gap_sec
                ):
                    current_peer_burst = list(pending_peer_burst)
                else:
                    current_peer_burst = []
                pending_peer_burst = []
                current_owner_msgs = [owner_msg]
                first_owner_ts = ts
            last_owner_ts = ts
        else:
            # Daemon messages or outgoing messages outside the window terminate any pending peer burst.
            pending_peer_burst = []
            if row["origin"] == "daemon" or msg_id in daemon_sent_msg_ids:
                _flush()

    _flush()
    return turns


def _compute_style_metrics(
    turns: Sequence[_SegmentedCandidateTurn],
    *,
    sticker_count: int,
    total_owner_messages: int,
    reaction_rate: float,
) -> tuple[StyleMetrics, list[str]]:
    """Compute deterministic numeric StyleMetrics and top_emojis (Cadence Protocol v1.7 §5)."""
    all_bubbles = [
        (msg.text or "").strip()
        for turn in turns
        for msg in turn.owner_messages
        if isinstance(msg.text, str) and msg.text.strip()
    ]
    mean_bubbles = round(len(all_bubbles) / len(turns), 4)
    raw_median = statistics.median(len(b) for b in all_bubbles)
    median_bubble_chars: int | float = (
        int(raw_median) if raw_median == int(raw_median) else round(float(raw_median), 2)
    )

    alpha_bubbles = [b for b in all_bubbles if b[0].isalpha()]
    lowercase_frac = (
        round(sum(1 for b in alpha_bubbles if b[0].islower()) / len(alpha_bubbles), 4)
        if alpha_bubbles
        else 0.0
    )
    trailing_period_frac = round(
        sum(1 for b in all_bubbles if b.endswith(".") and not b.endswith("..."))
        / len(all_bubbles),
        4,
    )

    emoji_counts: Counter[str] = Counter()
    bubbles_with_emoji = 0
    for bubble in all_bubbles:
        emojis = _extract_emojis(bubble)
        if emojis:
            bubbles_with_emoji += 1
            emoji_counts.update(emojis)
    top_emojis = [emoji for emoji, count in emoji_counts.most_common() if count >= 2][:5]
    emoji_rate = round(bubbles_with_emoji / len(all_bubbles), 4)

    sticker_share = round(
        sticker_count / total_owner_messages if total_owner_messages > 0 else 0.0,
        4,
    )
    return (
        StyleMetrics(
            mean_bubbles=mean_bubbles,
            median_bubble_chars=median_bubble_chars,
            lowercase_frac=lowercase_frac,
            trailing_period_frac=trailing_period_frac,
            emoji_rate=emoji_rate,
            sticker_share=sticker_share,
            reaction_rate=round(reaction_rate, 4),
        ),
        top_emojis,
    )


def _encode_inbox_cursor(has_msg: int, last_message_at: int, chat_id: int) -> str:
    payload = {"h": has_msg, "ts": last_message_at, "id": chat_id}
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _decode_inbox_cursor(cursor: str) -> tuple[int, int, int]:
    if not isinstance(cursor, str) or not cursor or len(cursor) % 4 == 1:
        raise ValueError("Invalid pagination cursor")
    padded = cursor + ("=" * (-len(cursor) % 4))
    try:
        decoded = base64.b64decode(padded.encode("ascii"), altchars=b"-_", validate=True)
        obj = json.loads(decoded.decode("utf-8"))
    except (binascii.Error, UnicodeDecodeError, UnicodeEncodeError, json.JSONDecodeError, ValueError) as exc:
        raise ValueError("Invalid pagination cursor") from exc
    if not isinstance(obj, dict) or set(obj.keys()) != {"h", "ts", "id"}:
        raise ValueError("Invalid pagination cursor")
    has_msg = _validate_int(obj["h"], "cursor.h")
    if has_msg not in (0, 1):
        raise ValueError("Invalid pagination cursor")
    ts = _validate_int(obj["ts"], "cursor.ts")
    chat_id = _validate_int(obj["id"], "cursor.id")
    return has_msg, ts, chat_id


def _denylist_ids(
    owner_user_id: int | None,
    denylisted_chat_ids: Iterable[int] = (),
) -> list[int]:
    id_set = set(IMMUTABLE_DENYLIST_CHAT_IDS)
    if owner_user_id is not None:
        id_set.add(owner_user_id)
    id_set.update(denylisted_chat_ids)
    return sorted(id_set)


def _denylist_sql_clause(
    column: str,
    owner_user_id: int | None,
    denylisted_chat_ids: Iterable[int] = (),
) -> tuple[str, list[int]]:
    ids = _denylist_ids(owner_user_id, denylisted_chat_ids)
    placeholders = ", ".join("?" for _ in ids)
    return f"{column} NOT IN ({placeholders})", ids


def _visibility_sql_clause(
    column: str,
    owner_user_id: int | None,
    denylisted_chat_ids: Iterable[int] = (),
    allowed_chat_ids: Collection[int] | None = None,
) -> tuple[str, list[int]]:
    deny_sql, deny_params = _denylist_sql_clause(
        column,
        owner_user_id,
        denylisted_chat_ids,
    )
    if allowed_chat_ids is None:
        return deny_sql, deny_params
    deny_set = set(deny_params)
    visible_allowed = sorted(cid for cid in allowed_chat_ids if cid not in deny_set)
    if not visible_allowed:
        return "1 = 0", []
    placeholders = ", ".join("?" for _ in visible_allowed)
    return f"{deny_sql} AND {column} IN ({placeholders})", [*deny_params, *visible_allowed]


def _row_to_contact(row: aiosqlite.Row) -> ContactRecord:
    return ContactRecord(
        chat_id=row["chat_id"],
        username=row["username"],
        display_name=row["display_name"],
        read_inbox_max_id=row["read_inbox_max_id"],
        last_human_activity_at=row["last_human_activity_at"],
        last_human_message_at=row["last_human_message_at"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


def _row_to_message(row: aiosqlite.Row) -> MessageRecord:
    raw_meta = row["media_meta_json"]
    media_meta = MediaMetadata.model_validate_json(raw_meta) if raw_meta is not None else None
    raw_reactions = row["reactions_json"]
    reactions = (
        [MessageReaction.model_validate(item) for item in json.loads(raw_reactions)]
        if raw_reactions is not None
        else []
    )
    return MessageRecord(
        chat_id=row["chat_id"],
        msg_id=row["msg_id"],
        sender_id=row["sender_id"],
        is_outgoing=bool(row["is_outgoing"]),
        origin=row["origin"],
        text=row["text"],
        media_type=row["media_type"],
        media_meta=media_meta,
        reply_to_msg_id=row["reply_to_msg_id"],
        timestamp=row["timestamp"],
        edited_at=row["edited_at"],
        deleted_at=row["deleted_at"],
        reactions=reactions,
        ingested_at=row["ingested_at"],
    )


def _deserialize_outbound_bubbles(
    raw_bubbles: str | None,
    legacy_reply_to_msg_id: int | None = None,
) -> list[OutboundBubble] | None:
    """Deserialize outbound_jobs.bubbles_json, upgrading legacy list[str] rows gracefully (Cadence Protocol v1.6)."""
    if raw_bubbles is None:
        return None
    parsed = json.loads(raw_bubbles)
    if not isinstance(parsed, list):
        raise ValueError("outbound_jobs.bubbles_json must be a JSON list")
    result: list[OutboundBubble] = []
    for idx, item in enumerate(parsed):
        if isinstance(item, str):
            reply_to = (
                legacy_reply_to_msg_id
                if idx == 0
                and isinstance(legacy_reply_to_msg_id, int)
                and not isinstance(legacy_reply_to_msg_id, bool)
                and legacy_reply_to_msg_id > 0
                else None
            )
            result.append(OutboundBubble(text=item, reply_to_msg_id=reply_to))
        elif isinstance(item, dict):
            result.append(OutboundBubble.model_validate(item))
        else:
            raise ValueError(
                f"Unsupported bubble entry at index {idx}: {type(item).__name__}"
            )
    return result


def _row_to_outbound_job(row: aiosqlite.Row) -> OutboundJobRecord:
    raw_bubbles = row["bubbles_json"]
    bubbles = _deserialize_outbound_bubbles(raw_bubbles, row["reply_to_msg_id"])
    raw_payload = row["payload_json"]
    payload = json.loads(raw_payload) if raw_payload is not None else None
    sent_msg_ids = json.loads(row["sent_msg_ids_json"])
    return OutboundJobRecord(
        job_id=row["job_id"],
        chat_id=row["chat_id"],
        job_type=row["job_type"],
        bubbles=bubbles,
        payload=payload,
        up_to_msg_id=row["up_to_msg_id"],
        mark_read=bool(row["mark_read"]),
        patience=row["patience"],
        status=row["status"],
        sent_msg_ids=sent_msg_ids,
        error=row["error"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class SqliteStore:
    """Async SQLite (WAL + trigram FTS5) repository for tg-cadence."""

    def __init__(
        self,
        db_path: str | Path,
        *,
        owner_user_id: int | None = None,
        human_takeover_cooldown_sec: int = 5,
        denylisted_chat_ids: Sequence[int] = (),
        allowed_chat_ids: Sequence[int] | None = None,
    ) -> None:
        self.db_path = db_path
        self.owner_user_id = (
            _validate_int(owner_user_id, "owner_user_id")
            if owner_user_id is not None
            else None
        )
        cooldown = _validate_int(human_takeover_cooldown_sec, "human_takeover_cooldown_sec")
        if cooldown < 1:
            raise ValueError("human_takeover_cooldown_sec must be >= 1")
        self.human_takeover_cooldown_sec = cooldown
        self.denylisted_chat_ids: frozenset[int] = frozenset(
            _validate_int(cid, "denylisted_chat_ids[]") for cid in denylisted_chat_ids
        )
        self.allowed_chat_ids: frozenset[int] | None = (
            frozenset(_validate_int(cid, "allowed_chat_ids[]") for cid in allowed_chat_ids)
            if allowed_chat_ids is not None
            else None
        )
        self._conn: aiosqlite.Connection | None = None
        self._write_lock = asyncio.Lock()

    @classmethod
    def from_settings(cls, settings: Settings) -> SqliteStore:
        """Construct a SqliteStore configured from validated Settings."""
        return cls(
            settings.db_path,
            owner_user_id=settings.owner_user_id,
            human_takeover_cooldown_sec=settings.human_takeover_cooldown_sec,
            denylisted_chat_ids=settings.denylisted_chat_ids,
            allowed_chat_ids=settings.allowed_chat_ids,
        )

    @property
    def connection(self) -> aiosqlite.Connection:
        """Return the active aiosqlite connection or raise RuntimeError if disconnected."""
        if self._conn is None:
            raise RuntimeError("SqliteStore is not connected; call connect() or use 'async with'")
        return self._conn

    async def __aenter__(self) -> SqliteStore:
        await self.connect()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.close()

    async def connect(self) -> None:
        """Open the SQLite connection, apply WAL/FK PRAGMAs, register UDFs, and ensure schema."""
        if self._conn is not None:
            return

        db_str = str(self.db_path)
        is_memory = db_str == ":memory:" or db_str.startswith("file::memory:")
        if not is_memory and not db_str.startswith("file:"):
            Path(self.db_path).expanduser().parent.mkdir(parents=True, exist_ok=True)

        conn = await aiosqlite.connect(db_str)
        conn.row_factory = aiosqlite.Row
        try:
            # ADR 0002 §4: WAL mode, 5s busy timeout, and strict foreign keys.
            await conn.execute("PRAGMA journal_mode=WAL;")
            await conn.execute("PRAGMA busy_timeout=5000;")
            await conn.execute("PRAGMA foreign_keys=ON;")
            # Register Unicode casefold() because SQLite LIKE is ASCII-only (ADR 0002 §4).
            await conn.create_function("casefold", 1, _sql_casefold, deterministic=True)
            await conn.executescript(_SCHEMA_SQL)
            await self._migrate_schema(conn)
            await conn.commit()
        except Exception:
            await conn.close()
            raise
        self._conn = conn

    async def _migrate_schema(self, conn: aiosqlite.Connection) -> None:
        """Idempotently migrate pre-v1.2 SQLite schemas to ADR 0002 §4 and ADR 0006 §1."""
        async with conn.execute("PRAGMA table_info(contacts)") as cur:
            contact_cols = {row["name"] for row in await cur.fetchall()}
        # ADR 0006 §1: Idempotently rebuild pre-v1.2 contacts tables to drop the 7 retired
        # policy columns and backfill last_human_message_at from origin='human' messages.
        if contact_cols & _RETIRED_CONTACT_COLUMNS:
            if "last_human_message_at" in contact_cols:
                human_msg_expr = (
                    "COALESCE(c.last_human_message_at, ("
                    "SELECT MAX(m.timestamp) FROM messages m "
                    "WHERE m.chat_id = c.chat_id AND m.origin = 'human'"
                    "))"
                )
            else:
                human_msg_expr = (
                    "(SELECT MAX(m.timestamp) FROM messages m "
                    "WHERE m.chat_id = c.chat_id AND m.origin = 'human')"
                )
            await conn.execute("BEGIN IMMEDIATE")
            try:
                await conn.execute("DROP TABLE IF EXISTS contacts_new")
                await conn.execute(
                    """
                    CREATE TABLE contacts_new (
                        chat_id                INTEGER PRIMARY KEY,
                        username               TEXT,
                        display_name           TEXT NOT NULL,
                        read_inbox_max_id      INTEGER NOT NULL DEFAULT 0,
                        last_human_activity_at INTEGER,
                        last_human_message_at  INTEGER,
                        created_at             INTEGER NOT NULL,
                        updated_at             INTEGER NOT NULL
                    )
                    """
                )
                await conn.execute(
                    f"""
                    INSERT INTO contacts_new (
                        chat_id, username, display_name, read_inbox_max_id,
                        last_human_activity_at, last_human_message_at,
                        created_at, updated_at
                    )
                    SELECT
                        c.chat_id,
                        c.username,
                        c.display_name,
                        c.read_inbox_max_id,
                        c.last_human_activity_at,
                        {human_msg_expr},
                        c.created_at,
                        c.updated_at
                    FROM contacts c
                    """
                )
                await conn.execute("DROP TABLE contacts")
                await conn.execute("ALTER TABLE contacts_new RENAME TO contacts")
                await conn.commit()
            except Exception:
                if conn.in_transaction:
                    await conn.rollback()
                raise
        elif "last_human_message_at" not in contact_cols:
            # ADR 0006 §1: Add factual last_human_message_at and backfill from origin='human' messages.
            await conn.execute("ALTER TABLE contacts ADD COLUMN last_human_message_at INTEGER")
            await conn.execute(
                """
                UPDATE contacts
                SET last_human_message_at = (
                    SELECT MAX(m.timestamp)
                    FROM messages m
                    WHERE m.chat_id = contacts.chat_id
                      AND m.origin = 'human'
                )
                """
            )
            await conn.commit()

        async with conn.execute("PRAGMA table_info(messages)") as cur:
            message_cols = {row["name"] for row in await cur.fetchall()}
        if "edited_at" not in message_cols:
            # ADR 0002 §4: Idempotently add nullable edited_at on pre-M3.1b SQLite DBs.
            await conn.execute("ALTER TABLE messages ADD COLUMN edited_at INTEGER")
            await conn.commit()
        if "deleted_at" not in message_cols:
            # ADR 0002 §4: Idempotently add nullable deleted_at on pre-M4.3 SQLite DBs.
            await conn.execute("ALTER TABLE messages ADD COLUMN deleted_at INTEGER")
            await conn.commit()
        if "reactions_json" not in message_cols:
            # ADR 0002 §4: Idempotently add nullable reactions_json on pre-M4.2 SQLite DBs.
            await conn.execute("ALTER TABLE messages ADD COLUMN reactions_json TEXT")
            await conn.commit()

        # Cadence Protocol v1.4 §4.2: covering index for multi-chat pacing-history queries.
        await conn.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_messages_chat_deleted_ts_msgid
                ON messages (chat_id, deleted_at, timestamp DESC, msg_id DESC)
            """
        )
        await conn.commit()

        async with conn.execute("PRAGMA table_info(outbound_jobs)") as cur:
            job_cols = {row["name"] for row in await cur.fetchall()}
        async with conn.execute(
            "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'outbound_jobs'"
        ) as cur:
            table_row = await cur.fetchone()
        table_sql = table_row["sql"] if table_row is not None and table_row["sql"] else ""

        has_job_type_check = bool(_JOB_TYPE_CHECK_RE.search(table_sql))
        needs_outbound_rebuild = (
            "abort_on_new_message" in job_cols
            or "patience" not in job_cols
            or "payload_json" not in job_cols
            or has_job_type_check
        )
        if not needs_outbound_rebuild:
            return

        if "abort_on_new_message" in job_cols and "patience" not in job_cols:
            patience_expr = "CASE WHEN abort_on_new_message = 0 THEN 0.0 ELSE NULL END"
        elif "patience" in job_cols:
            patience_expr = "patience"
        else:
            patience_expr = "NULL"
        payload_expr = "payload_json" if "payload_json" in job_cols else "NULL"

        await conn.execute("BEGIN IMMEDIATE")
        try:
            await conn.execute("DROP TABLE IF EXISTS outbound_jobs_new")
            await conn.execute(
                """
                CREATE TABLE outbound_jobs_new (
                    job_id            TEXT PRIMARY KEY,
                    chat_id           INTEGER NOT NULL,
                    job_type          TEXT NOT NULL,
                    bubbles_json      TEXT,
                    payload_json      TEXT,
                    up_to_msg_id      INTEGER,
                    mark_read         INTEGER NOT NULL DEFAULT 1 CHECK (mark_read IN (0, 1)),
                    patience          REAL CHECK (patience IS NULL OR (patience >= 0.0 AND patience <= 1.0)),
                    reply_to_msg_id   INTEGER,
                    status            TEXT NOT NULL CHECK (status IN (
                                          'queued', 'in_progress', 'sent', 'completed',
                                          'aborted_new_message', 'aborted_human_takeover',
                                          'cancelled', 'failed'
                                      )),
                    sent_msg_ids_json TEXT NOT NULL DEFAULT '[]',
                    error             TEXT,
                    created_at        INTEGER NOT NULL,
                    updated_at        INTEGER NOT NULL
                )
                """
            )
            await conn.execute(
                f"""
                INSERT INTO outbound_jobs_new (
                    job_id, chat_id, job_type, bubbles_json, payload_json, up_to_msg_id,
                    mark_read, patience, reply_to_msg_id, status, sent_msg_ids_json,
                    error, created_at, updated_at
                )
                SELECT
                    job_id, chat_id, job_type, bubbles_json, {payload_expr}, up_to_msg_id,
                    mark_read, {patience_expr}, reply_to_msg_id, status, sent_msg_ids_json,
                    error, created_at, updated_at
                FROM outbound_jobs
                """
            )
            await conn.execute("DROP TABLE outbound_jobs")
            await conn.execute("ALTER TABLE outbound_jobs_new RENAME TO outbound_jobs")
            await conn.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_outbound_jobs_chat_status
                    ON outbound_jobs (chat_id, status, created_at DESC)
                """
            )
            await conn.commit()
        except Exception:
            if conn.in_transaction:
                await conn.rollback()
            raise

    async def close(self) -> None:
        """Close the active aiosqlite connection."""
        if self._conn is not None:
            conn = self._conn
            self._conn = None
            await conn.close()

    def _require_allowed_chat_id(self, chat_id: int) -> int:
        validated = _validate_int(chat_id, "chat_id")
        # ADR 0002 §2 & ADR 0006 §2: Denylists always take precedence over ALLOWED_CHAT_IDS.
        if is_denylisted_chat_id(
            validated,
            owner_user_id=self.owner_user_id,
            denylisted_chat_ids=self.denylisted_chat_ids,
        ):
            raise DenylistedChatError(f"chat_id={validated} is on the denylist")
        if self.allowed_chat_ids is not None and validated not in self.allowed_chat_ids:
            raise ChatNotAllowedError(f"chat_id={validated} is not in ALLOWED_CHAT_IDS")
        return validated

    def _is_human_active_recently(self, last_human_activity_at: int | None, current_now: int) -> bool:
        if last_human_activity_at is None:
            return False
        return (current_now - last_human_activity_at) < self.human_takeover_cooldown_sec

    def _human_takeover_until(
        self, last_human_activity_at: int | None, current_now: int
    ) -> int | None:
        if not self._is_human_active_recently(last_human_activity_at, current_now):
            return None
        assert last_human_activity_at is not None
        return int(last_human_activity_at + self.human_takeover_cooldown_sec)

    async def _fetch_contact_row(
        self, conn: aiosqlite.Connection, chat_id: int
    ) -> ContactRecord | None:
        async with conn.execute("SELECT * FROM contacts WHERE chat_id = ?", (chat_id,)) as cur:
            row = await cur.fetchone()
        return _row_to_contact(row) if row is not None else None

    async def _insert_contact_row(
        self,
        conn: aiosqlite.Connection,
        *,
        chat_id: int,
        username: str | None,
        display_name: str,
        read_inbox_max_id: int,
        now_ts: int,
    ) -> None:
        await conn.execute(
            """
            INSERT INTO contacts (
                chat_id, username, display_name, read_inbox_max_id,
                last_human_activity_at, last_human_message_at,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, NULL, NULL, ?, ?)
            """,
            (
                chat_id,
                username,
                display_name,
                read_inbox_max_id,
                now_ts,
                now_ts,
            ),
        )

    async def _update_contact_row(
        self,
        conn: aiosqlite.Connection,
        *,
        chat_id: int,
        username: str | None,
        display_name: str,
        read_inbox_max_id: int,
        now_ts: int,
    ) -> None:
        await conn.execute(
            """
            UPDATE contacts
            SET username = ?,
                display_name = ?,
                read_inbox_max_id = ?,
                updated_at = ?
            WHERE chat_id = ?
            """,
            (
                username,
                display_name,
                read_inbox_max_id,
                now_ts,
                chat_id,
            ),
        )

    async def get_contact(self, chat_id: int) -> ContactRecord | None:
        """Return ContactRecord for chat_id, or None if absent; rejects denylisted chat IDs."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        return await self._fetch_contact_row(conn, target_chat_id)

    async def list_contacts(self) -> list[ContactRecord]:
        """List visible non-denylisted contacts ordered deterministically."""
        conn = self.connection
        vis_sql, params = _visibility_sql_clause(
            "chat_id",
            self.owner_user_id,
            self.denylisted_chat_ids,
            self.allowed_chat_ids,
        )
        sql = f"SELECT * FROM contacts WHERE {vis_sql} ORDER BY chat_id ASC"
        async with conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [_row_to_contact(row) for row in rows]

    async def upsert_contact(
        self,
        chat_id: int,
        *,
        display_name: str,
        username: str | None | _UnsetType = _UNSET,
        read_inbox_max_id: int | None = None,
        now: int | None = None,
    ) -> ContactRecord:
        """Insert a pure-mirror contact or update profile metadata and read_inbox_max_id."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        if not isinstance(display_name, str) or not display_name.strip():
            raise ValueError("display_name must not be empty")
        if read_inbox_max_id is not None:
            validated_max_id = _validate_int(read_inbox_max_id, "read_inbox_max_id")
            if validated_max_id < 0:
                raise ValueError("read_inbox_max_id must be >= 0")
        else:
            validated_max_id = None
        ts = _resolve_now(now)

        async with self._write_lock:
            existing = await self._fetch_contact_row(conn, target_chat_id)
            if existing is None:
                await self._insert_contact_row(
                    conn,
                    chat_id=target_chat_id,
                    username=None if username is _UNSET or not username else username,
                    display_name=display_name,
                    read_inbox_max_id=validated_max_id if validated_max_id is not None else 0,
                    now_ts=ts,
                )
            else:
                await self._update_contact_row(
                    conn,
                    chat_id=target_chat_id,
                    username=existing.username if username is _UNSET else (username or None),
                    display_name=display_name,
                    read_inbox_max_id=(
                        max(existing.read_inbox_max_id, validated_max_id)
                        if validated_max_id is not None
                        else existing.read_inbox_max_id
                    ),
                    now_ts=ts,
                )
            await conn.commit()
            updated = await self._fetch_contact_row(conn, target_chat_id)
        assert updated is not None
        return updated

    async def advance_read_inbox_max_id(
        self,
        chat_id: int,
        max_id: int,
        *,
        now: int | None = None,
    ) -> ContactRecord | None:
        """Monotonically advance contacts.read_inbox_max_id from server read receipts."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        validated_max_id = _validate_int(max_id, "max_id")
        if validated_max_id < 0:
            raise ValueError("max_id must be >= 0")
        ts = _resolve_now(now)

        async with self._write_lock:
            existing = await self._fetch_contact_row(conn, target_chat_id)
            if existing is None:
                return None
            if validated_max_id > existing.read_inbox_max_id:
                await conn.execute(
                    """
                    UPDATE contacts
                    SET read_inbox_max_id = ?,
                        updated_at = ?
                    WHERE chat_id = ?
                    """,
                    (validated_max_id, ts, target_chat_id),
                )
                await conn.commit()
                return await self._fetch_contact_row(conn, target_chat_id)
            return existing

    async def list_playable_media_in_range(
        self,
        chat_id: int,
        *,
        after_msg_id: int,
        up_to_msg_id: int,
    ) -> list[tuple[int, float]]:
        """Return chronological (msg_id, duration_sec) pairs for newly read peer voice/video_note messages (Cadence Protocol v1.11)."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        validated_after = _validate_int(after_msg_id, "after_msg_id")
        validated_up_to = _validate_int(up_to_msg_id, "up_to_msg_id")
        if validated_after < 0:
            raise ValueError("after_msg_id must be >= 0")
        if validated_up_to < 0:
            raise ValueError("up_to_msg_id must be >= 0")
        if validated_up_to <= validated_after:
            return []

        async with conn.execute(
            """
            SELECT msg_id, media_meta_json
            FROM messages
            WHERE chat_id = ?
              AND is_outgoing = 0
              AND deleted_at IS NULL
              AND msg_id > ?
              AND msg_id <= ?
              AND media_type IN (?, ?)
            ORDER BY msg_id ASC
            """,
            (target_chat_id, validated_after, validated_up_to, *_PLAYABLE_MEDIA_TYPES),
        ) as cur:
            rows = await cur.fetchall()

        results: list[tuple[int, float]] = []
        for row in rows:
            duration = _parse_media_duration_sec(row["media_meta_json"])
            results.append((int(row["msg_id"]), duration if duration is not None else 0.0))
        return results

    async def record_human_activity(
        self,
        chat_id: int,
        timestamp: int,
        *,
        is_human_message: bool = False,
        update_takeover_cooldown: bool = True,
        now: int | None = None,
    ) -> ContactRecord | None:
        """Persist per-chat manual owner activity timestamp and optional human message timestamp (ADR 0006 §1)."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        activity_ts = _validate_int(timestamp, "timestamp")
        if not isinstance(is_human_message, bool):
            raise ValueError("is_human_message must be a boolean")
        if not isinstance(update_takeover_cooldown, bool):
            raise ValueError("update_takeover_cooldown must be a boolean")
        ts = _resolve_now(now)

        async with self._write_lock:
            existing = await self._fetch_contact_row(conn, target_chat_id)
            if existing is None:
                return None
            if update_takeover_cooldown:
                new_activity_ts: int | None = (
                    activity_ts
                    if existing.last_human_activity_at is None
                    else max(existing.last_human_activity_at, activity_ts)
                )
            else:
                new_activity_ts = existing.last_human_activity_at
            # ADR 0006 §1: Update last_human_message_at strictly for manual outgoing messages, never read receipts.
            if is_human_message:
                new_human_message_ts: int | None = (
                    activity_ts
                    if existing.last_human_message_at is None
                    else max(existing.last_human_message_at, activity_ts)
                )
            else:
                new_human_message_ts = existing.last_human_message_at

            await conn.execute(
                """
                UPDATE contacts
                SET last_human_activity_at = ?,
                    last_human_message_at = ?,
                    updated_at = ?
                WHERE chat_id = ?
                """,
                (new_activity_ts, new_human_message_ts, ts, target_chat_id),
            )
            await conn.commit()
            return await self._fetch_contact_row(conn, target_chat_id)

    async def upsert_message(self, message: MessageRecord) -> None:
        """Idempotently insert or update a single message without altering read_inbox_max_id."""
        await self.upsert_messages([message])

    async def upsert_messages(self, messages: Sequence[MessageRecord]) -> int:
        """Idempotently mirror a batch of messages without altering read_inbox_max_id."""
        conn = self.connection
        if not messages:
            return 0

        params_batch: list[tuple[Any, ...]] = []
        for message in messages:
            self._require_allowed_chat_id(message.chat_id)
            media_meta_json = (
                message.media_meta.model_dump_json() if message.media_meta is not None else None
            )
            reactions_json = (
                json.dumps([r.model_dump() for r in message.reactions], ensure_ascii=False)
                if message.reactions
                else None
            )
            params_batch.append(
                (
                    message.chat_id,
                    message.msg_id,
                    message.sender_id,
                    int(message.is_outgoing),
                    message.origin,
                    message.text,
                    message.media_type,
                    media_meta_json,
                    message.reply_to_msg_id,
                    message.timestamp,
                    message.edited_at,
                    message.deleted_at,
                    reactions_json,
                    message.ingested_at,
                )
            )

        sql = """
        INSERT INTO messages (
            chat_id, msg_id, sender_id, is_outgoing, origin,
            text, media_type, media_meta_json, reply_to_msg_id,
            timestamp, edited_at, deleted_at, reactions_json, ingested_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(chat_id, msg_id) DO UPDATE SET
            sender_id = excluded.sender_id,
            is_outgoing = excluded.is_outgoing,
            origin = CASE
                WHEN messages.origin IN ('human', 'daemon', 'peer') AND excluded.origin = 'unknown'
                THEN messages.origin
                ELSE excluded.origin
            END,
            text = excluded.text,
            media_type = excluded.media_type,
            media_meta_json = excluded.media_meta_json,
            reply_to_msg_id = excluded.reply_to_msg_id,
            timestamp = excluded.timestamp,
            edited_at = COALESCE(excluded.edited_at, messages.edited_at),
            deleted_at = COALESCE(excluded.deleted_at, messages.deleted_at),
            reactions_json = excluded.reactions_json,
            ingested_at = excluded.ingested_at
        """

        async with self._write_lock:
            await conn.executemany(sql, params_batch)
            await conn.commit()
        return len(params_batch)

    async def mark_messages_deleted(
        self,
        msg_ids: Sequence[int],
        *,
        chat_id: int | None = None,
        deleted_at: int | None = None,
    ) -> int:
        """Soft-delete stored messages by stamping deleted_at when currently NULL (ADR 0002 §4)."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id) if chat_id is not None else None
        unique_ids = list(
            dict.fromkeys(_validate_int(mid, "msg_ids[]") for mid in msg_ids)
        )
        if not unique_ids:
            return 0
        ts = _resolve_now(deleted_at)

        updated = 0
        chunk_size = 500
        async with self._write_lock:
            for idx in range(0, len(unique_ids), chunk_size):
                chunk = unique_ids[idx : idx + chunk_size]
                placeholders = ", ".join("?" for _ in chunk)
                if target_chat_id is not None:
                    sql = f"""
                    UPDATE messages
                    SET deleted_at = ?
                    WHERE chat_id = ?
                      AND msg_id IN ({placeholders})
                      AND deleted_at IS NULL
                    """
                    params: list[Any] = [ts, target_chat_id, *chunk]
                else:
                    vis_sql, vis_params = _visibility_sql_clause(
                        "chat_id",
                        self.owner_user_id,
                        self.denylisted_chat_ids,
                        self.allowed_chat_ids,
                    )
                    sql = f"""
                    UPDATE messages
                    SET deleted_at = ?
                    WHERE chat_id > 0
                      AND {vis_sql}
                      AND msg_id IN ({placeholders})
                      AND deleted_at IS NULL
                    """
                    params = [ts, *vis_params, *chunk]

                async with conn.execute(sql, params) as cur:
                    if cur.rowcount is not None and cur.rowcount > 0:
                        updated += cur.rowcount
            await conn.commit()
        return updated

    async def update_message_reactions(
        self,
        chat_id: int,
        msg_id: int,
        reactions: Sequence[MessageReaction],
    ) -> MessageRecord | None:
        """Update reactions_json on an existing mirrored message without clobbering other columns."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        target_msg_id = _validate_int(msg_id, "msg_id")
        if target_msg_id <= 0:
            raise ValueError("msg_id must be a positive integer")
        validated = [
            r if isinstance(r, MessageReaction) else MessageReaction.model_validate(r)
            for r in reactions
        ]
        reactions_json = (
            json.dumps([r.model_dump() for r in validated], ensure_ascii=False)
            if validated
            else None
        )
        async with self._write_lock:
            cur = await conn.execute(
                """
                UPDATE messages
                SET reactions_json = ?
                WHERE chat_id = ? AND msg_id = ?
                """,
                (reactions_json, target_chat_id, target_msg_id),
            )
            if cur.rowcount == 0:
                return None
            await conn.commit()
            async with conn.execute(
                "SELECT * FROM messages WHERE chat_id = ? AND msg_id = ?",
                (target_chat_id, target_msg_id),
            ) as fetch_cur:
                row = await fetch_cur.fetchone()
        return _row_to_message(row) if row is not None else None

    async def get_message(self, chat_id: int, msg_id: int) -> MessageRecord | None:
        """Return mirrored MessageRecord for (chat_id, msg_id) or None; enforces denylist."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        target_msg_id = _validate_int(msg_id, "msg_id")
        async with conn.execute(
            "SELECT * FROM messages WHERE chat_id = ? AND msg_id = ?",
            (target_chat_id, target_msg_id),
        ) as cur:
            row = await cur.fetchone()
        return _row_to_message(row) if row is not None else None

    async def upsert_sticker(self, sticker: StickerRecord) -> StickerRecord:
        """Idempotently insert or update a mirrored sticker descriptor row (Cadence Protocol v1.8)."""
        await self.upsert_stickers([sticker])
        stored = await self.get_sticker(sticker.sticker_id)
        assert stored is not None
        return stored

    async def upsert_stickers(self, stickers: Sequence[StickerRecord]) -> int:
        """Idempotently mirror a batch of private Telegram sticker descriptors (Cadence Protocol v1.8)."""
        conn = self.connection
        if not stickers:
            return 0

        params_batch: list[tuple[Any, ...]] = []
        set_cache_batch: list[tuple[int, str, int]] = []
        for item in stickers:
            if item.source_chat_id is not None:
                self._require_allowed_chat_id(item.source_chat_id)
            params_batch.append(
                (
                    item.sticker_id,
                    int(item.document_id),
                    int(item.access_hash),
                    bytes(item.file_reference),
                    item.sticker_set_id,
                    item.sticker_set_name,
                    item.sticker_emoji,
                    item.mime_type,
                    int(bool(item.animated)),
                    item.source_chat_id,
                    item.source_msg_id,
                    int(item.updated_at),
                )
            )
            if item.sticker_set_id is not None and item.sticker_set_name:
                set_cache_batch.append(
                    (int(item.sticker_set_id), item.sticker_set_name, int(item.updated_at))
                )

        sql = """
        INSERT INTO stickers (
            sticker_id, document_id, access_hash, file_reference,
            sticker_set_id, sticker_set_name, sticker_emoji, mime_type,
            animated, source_chat_id, source_msg_id, updated_at
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(sticker_id) DO UPDATE SET
            document_id = excluded.document_id,
            access_hash = excluded.access_hash,
            file_reference = CASE
                WHEN length(excluded.file_reference) > 0 THEN excluded.file_reference
                ELSE stickers.file_reference
            END,
            sticker_set_id = COALESCE(excluded.sticker_set_id, stickers.sticker_set_id),
            sticker_set_name = COALESCE(excluded.sticker_set_name, stickers.sticker_set_name),
            sticker_emoji = COALESCE(excluded.sticker_emoji, stickers.sticker_emoji),
            mime_type = COALESCE(excluded.mime_type, stickers.mime_type),
            animated = excluded.animated,
            source_chat_id = COALESCE(excluded.source_chat_id, stickers.source_chat_id),
            source_msg_id = COALESCE(excluded.source_msg_id, stickers.source_msg_id),
            updated_at = excluded.updated_at
        """

        async with self._write_lock:
            await conn.executemany(sql, params_batch)
            if set_cache_batch:
                await conn.executemany(
                    """
                    INSERT INTO sticker_sets (sticker_set_id, sticker_set_name, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(sticker_set_id) DO UPDATE SET
                        sticker_set_name = excluded.sticker_set_name,
                        updated_at = excluded.updated_at
                    """,
                    set_cache_batch,
                )
            await conn.commit()
        return len(params_batch)

    async def get_sticker(self, sticker_id: str) -> StickerRecord | None:
        """Fetch an internal mirrored StickerRecord by opaque sticker_id, or None if absent."""
        conn = self.connection
        if not isinstance(sticker_id, str) or not sticker_id.strip():
            raise ValueError("sticker_id must be a non-empty string")
        async with conn.execute(
            "SELECT * FROM stickers WHERE sticker_id = ?",
            (sticker_id,),
        ) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        return StickerRecord(
            sticker_id=row["sticker_id"],
            document_id=int(row["document_id"]),
            access_hash=int(row["access_hash"]),
            file_reference=bytes(row["file_reference"]),
            sticker_set_id=row["sticker_set_id"],
            sticker_set_name=row["sticker_set_name"],
            sticker_emoji=row["sticker_emoji"],
            mime_type=row["mime_type"],
            animated=bool(row["animated"]),
            source_chat_id=row["source_chat_id"],
            source_msg_id=row["source_msg_id"],
            updated_at=int(row["updated_at"]),
        )

    async def get_sticker_set_name(self, sticker_set_id: int) -> str | None:
        """Return cached sticker_set_name for sticker_set_id from SQLite, or None if uncached."""
        conn = self.connection
        validated_id = _validate_int(sticker_set_id, "sticker_set_id")
        async with conn.execute(
            "SELECT sticker_set_name FROM sticker_sets WHERE sticker_set_id = ?",
            (validated_id,),
        ) as cur:
            row = await cur.fetchone()
        if row is not None and isinstance(row["sticker_set_name"], str) and row["sticker_set_name"]:
            return row["sticker_set_name"]
        async with conn.execute(
            """
            SELECT sticker_set_name
            FROM stickers
            WHERE sticker_set_id = ?
              AND sticker_set_name IS NOT NULL
              AND sticker_set_name != ''
            ORDER BY updated_at DESC
            LIMIT 1
            """,
            (validated_id,),
        ) as cur:
            fallback_row = await cur.fetchone()
        if (
            fallback_row is not None
            and isinstance(fallback_row["sticker_set_name"], str)
            and fallback_row["sticker_set_name"]
        ):
            return fallback_row["sticker_set_name"]
        return None

    async def cache_sticker_set_name(
        self,
        sticker_set_id: int,
        sticker_set_name: str,
        *,
        now: int | None = None,
    ) -> None:
        """Persist a resolved sticker_set_id -> sticker_set_name mapping and backfill NULL sticker rows."""
        conn = self.connection
        validated_id = _validate_int(sticker_set_id, "sticker_set_id")
        if not isinstance(sticker_set_name, str) or not sticker_set_name.strip():
            raise ValueError("sticker_set_name must be a non-empty string")
        cleaned_name = sticker_set_name.strip()
        ts = _resolve_now(now)
        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO sticker_sets (sticker_set_id, sticker_set_name, updated_at)
                VALUES (?, ?, ?)
                ON CONFLICT(sticker_set_id) DO UPDATE SET
                    sticker_set_name = excluded.sticker_set_name,
                    updated_at = excluded.updated_at
                """,
                (validated_id, cleaned_name, ts),
            )
            await conn.execute(
                """
                UPDATE stickers
                SET sticker_set_name = ?
                WHERE sticker_set_id = ?
                  AND (sticker_set_name IS NULL OR sticker_set_name = '')
                """,
                (cleaned_name, validated_id),
            )
            await conn.commit()

    async def _load_sticker_meta_map(
        self,
        sticker_ids: Collection[str],
    ) -> dict[str, tuple[str | None, str | None, bool]]:
        if not sticker_ids:
            return {}
        conn = self.connection
        unique_ids = sorted({sid for sid in sticker_ids if sid})
        if not unique_ids:
            return {}
        result: dict[str, tuple[str | None, str | None, bool]] = {}
        chunk_size = 500
        for idx in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[idx : idx + chunk_size]
            placeholders = ", ".join("?" for _ in chunk)
            async with conn.execute(
                f"""
                SELECT sticker_id, sticker_set_name, sticker_emoji, animated
                FROM stickers
                WHERE sticker_id IN ({placeholders})
                """,
                chunk,
            ) as cur:
                rows = await cur.fetchall()
            for row in rows:
                set_name = row["sticker_set_name"]
                emoji = row["sticker_emoji"]
                result[str(row["sticker_id"])] = (
                    set_name if isinstance(set_name, str) and set_name else None,
                    emoji if isinstance(emoji, str) and emoji else None,
                    bool(row["animated"]),
                )
        return result

    async def _load_daemon_sent_msg_ids(self, chat_id: int) -> set[int]:
        conn = self.connection
        daemon_sent_msg_ids: set[int] = set()
        async with conn.execute(
            "SELECT sent_msg_ids_json FROM outbound_jobs WHERE chat_id = ? AND sent_msg_ids_json != '[]'",
            (chat_id,),
        ) as cur:
            job_rows = await cur.fetchall()
        for job_row in job_rows:
            try:
                parsed_ids = json.loads(job_row["sent_msg_ids_json"])
            except (TypeError, json.JSONDecodeError):
                continue
            if isinstance(parsed_ids, list):
                for mid in parsed_ids:
                    if isinstance(mid, int) and not isinstance(mid, bool):
                        daemon_sent_msg_ids.add(mid)
        return daemon_sent_msg_ids

    async def _load_daemon_reactions(self, chat_id: int) -> set[tuple[int, str]]:
        # Cadence Protocol v1.9 §4.2: exclude daemon-placed send_reaction (msg_id, emoji) pairs
        # across both terminal success statuses ('sent', 'completed'), mirroring sent_msg_ids_json.
        conn = self.connection
        daemon_reactions: set[tuple[int, str]] = set()
        async with conn.execute(
            """
            SELECT payload_json
            FROM outbound_jobs
            WHERE chat_id = ? AND job_type = 'send_reaction' AND status IN ('sent', 'completed')
            """,
            (chat_id,),
        ) as cur:
            reaction_job_rows = await cur.fetchall()
        for job_row in reaction_job_rows:
            raw_payload = job_row["payload_json"]
            if not raw_payload:
                continue
            try:
                payload_obj = json.loads(raw_payload)
            except (TypeError, json.JSONDecodeError):
                continue
            if not isinstance(payload_obj, dict):
                continue
            target_mid = payload_obj.get("msg_id")
            emoji = payload_obj.get("emoji")
            if (
                isinstance(target_mid, int)
                and not isinstance(target_mid, bool)
                and isinstance(emoji, str)
            ):
                stripped = emoji.strip()
                if stripped:
                    daemon_reactions.add((target_mid, stripped))
        return daemon_reactions

    async def count_messages_after(self, chat_id: int, msg_id: int) -> int:
        """Count non-deleted mirrored messages in chat_id with msg_id > msg_id; enforces denylist."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        target_msg_id = _validate_int(msg_id, "msg_id")
        # ADR 0002 §4: Exclude soft-deleted rows so deleted messages do not inflate edit-wake depth.
        async with conn.execute(
            "SELECT COUNT(*) AS cnt FROM messages WHERE chat_id = ? AND msg_id > ? AND deleted_at IS NULL",
            (target_chat_id, target_msg_id),
        ) as cur:
            row = await cur.fetchone()
        return int(row["cnt"]) if row is not None else 0

    async def _count_unread_messages(
        self, conn: aiosqlite.Connection, chat_id: int, read_inbox_max_id: int
    ) -> int:
        # ADR 0002 §4–5: Server-truth unread count from contacts.read_inbox_max_id, excluding soft-deleted rows.
        async with conn.execute(
            """
            SELECT COUNT(*) AS cnt
            FROM messages
            WHERE chat_id = ? AND is_outgoing = 0 AND msg_id > ? AND deleted_at IS NULL
            """,
            (chat_id, read_inbox_max_id),
        ) as cur:
            unread_row = await cur.fetchone()
        return int(unread_row["cnt"]) if unread_row is not None else 0

    async def get_unread_count(
        self,
        chat_id: int,
        *,
        read_inbox_max_id: int | None = None,
    ) -> int:
        """Return server-truth unread incoming message count for a non-denylisted chat."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        if read_inbox_max_id is None:
            contact = await self._fetch_contact_row(conn, target_chat_id)
            effective_max_id = contact.read_inbox_max_id if contact is not None else 0
        else:
            effective_max_id = _validate_int(read_inbox_max_id, "read_inbox_max_id")
            if effective_max_id < 0:
                raise ValueError("read_inbox_max_id must be >= 0")
        return await self._count_unread_messages(conn, target_chat_id, effective_max_id)

    async def get_last_aborted_draft(self, chat_id: int) -> AbortedDraftSummary | None:
        """Return the latest post-delivery aborted send_message draft for chat_id, if any."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        return await self._compute_last_aborted_draft(conn, target_chat_id)

    async def _compute_last_aborted_draft(
        self, conn: aiosqlite.Connection, chat_id: int
    ) -> AbortedDraftSummary | None:
        # Order by FIFO creation/queue order (created_at, rowid) so an already-in_progress earlier job
        # finishing after a queued job aborted does not mask the aborted queued draft.
        async with conn.execute(
            """
            SELECT *, rowid AS job_rowid
            FROM outbound_jobs
            WHERE chat_id = ?
              AND job_type = 'send_message'
              AND status IN ('sent', 'aborted_new_message', 'aborted_human_takeover')
            ORDER BY created_at DESC, rowid DESC
            LIMIT 1
            """,
            (chat_id,),
        ) as cur:
            latest_row = await cur.fetchone()

        if latest_row is None:
            return None

        latest_job = _row_to_outbound_job(latest_row)
        if latest_job.status not in _ABORTED_JOB_STATUSES:
            return None

        latest_rowid = int(latest_row["job_rowid"])
        # Suppress stale aborted draft if a later outgoing message was delivered after the abort
        # (excluding messages sent by latest_job itself or earlier FIFO jobs completing later).
        async with conn.execute(
            """
            SELECT msg_id
            FROM messages
            WHERE chat_id = ?
              AND is_outgoing = 1
              AND timestamp > ?
            """,
            (chat_id, latest_job.updated_at),
        ) as cur:
            later_outgoing_rows = await cur.fetchall()

        if later_outgoing_rows:
            async with conn.execute(
                """
                SELECT sent_msg_ids_json
                FROM outbound_jobs
                WHERE chat_id = ?
                  AND job_type = 'send_message'
                  AND (
                    created_at < ?
                    OR (created_at = ? AND rowid <= ?)
                  )
                  AND sent_msg_ids_json != '[]'
                """,
                (chat_id, latest_job.created_at, latest_job.created_at, latest_rowid),
            ) as cur:
                prior_rows = await cur.fetchall()

            excluded_msg_ids: set[int] = set(latest_job.sent_msg_ids)
            for prior_row in prior_rows:
                for mid in json.loads(prior_row["sent_msg_ids_json"]):
                    if isinstance(mid, int) and not isinstance(mid, bool):
                        excluded_msg_ids.add(mid)

            if any(int(row["msg_id"]) not in excluded_msg_ids for row in later_outgoing_rows):
                return None

        bubbles = [bubble.text for bubble in (latest_job.bubbles or [])]
        sent_count = len(latest_job.sent_msg_ids)
        return AbortedDraftSummary(
            job_id=latest_job.job_id,
            status=latest_job.status,
            sent_bubbles=bubbles[:sent_count],
            unsent_bubbles=bubbles[sent_count:],
        )

    async def read_chat(
        self,
        chat_id: int,
        limit: int = 30,
        before_msg_id: int | None = None,
        around_msg_id: int | None = None,
        after_msg_id: int | None = None,
        *,
        now: int | None = None,
    ) -> ReadChatResponse:
        """Read ordered messages for chat_id with pagination, unread count, and outbound state."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        validated_limit = _validate_int(limit, "limit")
        if validated_limit < 1:
            raise ValueError("limit must be >= 1")
        if sum(cursor is not None for cursor in (before_msg_id, around_msg_id, after_msg_id)) > 1:
            raise ValueError(
                "Cannot specify more than one of before_msg_id, around_msg_id, and after_msg_id"
            )
        if before_msg_id is not None:
            before_msg_id = _validate_int(before_msg_id, "before_msg_id")
        if around_msg_id is not None:
            around_msg_id = _validate_int(around_msg_id, "around_msg_id")
        if after_msg_id is not None:
            after_msg_id = _validate_int(after_msg_id, "after_msg_id")

        current_now = _resolve_now(now)
        contact = await self._fetch_contact_row(conn, target_chat_id)
        read_inbox_max_id = contact.read_inbox_max_id if contact is not None else 0

        if around_msg_id is not None:
            async with conn.execute(
                """
                SELECT * FROM messages
                WHERE chat_id = ? AND msg_id < ?
                ORDER BY msg_id DESC
                LIMIT ?
                """,
                (target_chat_id, around_msg_id, validated_limit),
            ) as cur:
                older_rows_desc = await cur.fetchall()
            async with conn.execute(
                """
                SELECT * FROM messages
                WHERE chat_id = ? AND msg_id >= ?
                ORDER BY msg_id ASC
                LIMIT ?
                """,
                (target_chat_id, around_msg_id, validated_limit),
            ) as cur:
                newer_rows = await cur.fetchall()

            older_rows = list(reversed(older_rows_desc))
            older_target = (validated_limit - 1) // 2
            take_older = min(len(older_rows), older_target)
            take_newer = min(len(newer_rows), validated_limit - take_older)
            if take_older + take_newer < validated_limit:
                if len(older_rows) > take_older:
                    take_older = min(len(older_rows), validated_limit - take_newer)
                elif len(newer_rows) > take_newer:
                    take_newer = min(len(newer_rows), validated_limit - take_older)

            selected_rows = older_rows[len(older_rows) - take_older :] + newer_rows[:take_newer]
            messages = [_row_to_message(row) for row in selected_rows]
            if messages:
                async with conn.execute(
                    "SELECT EXISTS(SELECT 1 FROM messages WHERE chat_id = ? AND msg_id < ?) AS has_more",
                    (target_chat_id, messages[0].msg_id),
                ) as cur:
                    more_row = await cur.fetchone()
                has_more = bool(more_row["has_more"]) if more_row is not None else False
            else:
                has_more = False
            next_before_msg_id = messages[0].msg_id if (has_more and messages) else None
            next_after_msg_id = None
        elif after_msg_id is not None:
            async with conn.execute(
                """
                SELECT * FROM messages
                WHERE chat_id = ? AND msg_id > ?
                ORDER BY msg_id ASC
                LIMIT ?
                """,
                (target_chat_id, after_msg_id, validated_limit + 1),
            ) as cur:
                rows_asc = await cur.fetchall()
            has_more = len(rows_asc) > validated_limit
            selected_asc = rows_asc[:validated_limit]
            messages = [_row_to_message(row) for row in selected_asc]
            next_before_msg_id = None
            next_after_msg_id = messages[-1].msg_id if (has_more and messages) else None
        else:
            if before_msg_id is not None:
                sql = """
                SELECT * FROM messages
                WHERE chat_id = ? AND msg_id < ?
                ORDER BY msg_id DESC
                LIMIT ?
                """
                params: tuple[Any, ...] = (target_chat_id, before_msg_id, validated_limit + 1)
            else:
                sql = """
                SELECT * FROM messages
                WHERE chat_id = ?
                ORDER BY msg_id DESC
                LIMIT ?
                """
                params = (target_chat_id, validated_limit + 1)

            async with conn.execute(sql, params) as cur:
                rows_desc = await cur.fetchall()
            has_more = len(rows_desc) > validated_limit
            selected_desc = rows_desc[:validated_limit]
            messages = [_row_to_message(row) for row in reversed(selected_desc)]
            next_before_msg_id = messages[0].msg_id if (has_more and messages) else None
            next_after_msg_id = None

        unread_count = await self._count_unread_messages(conn, target_chat_id, read_inbox_max_id)

        # ADR 0002 & ADR 0004: Surface active send_message ahead of auxiliary jobs
        # (such as mark_as_read), prefer in_progress over queued, and break ties FIFO.
        async with conn.execute(
            """
            SELECT *
            FROM outbound_jobs
            WHERE chat_id = ? AND status IN ('queued', 'in_progress')
            ORDER BY
                CASE WHEN job_type = 'send_message' THEN 0 ELSE 1 END ASC,
                CASE WHEN status = 'in_progress' THEN 0 ELSE 1 END ASC,
                created_at ASC,
                rowid ASC
            LIMIT 1
            """,
            (target_chat_id,),
        ) as cur:
            active_job_row = await cur.fetchone()
        active_outbound_job = (
            _row_to_outbound_job(active_job_row) if active_job_row is not None else None
        )

        last_aborted_draft = await self._compute_last_aborted_draft(conn, target_chat_id)

        human_takeover_until = (
            self._human_takeover_until(contact.last_human_activity_at, current_now)
            if contact is not None
            else None
        )

        return ReadChatResponse(
            chat_id=target_chat_id,
            display_name=contact.display_name if contact is not None else str(target_chat_id),
            username=contact.username if contact is not None else None,
            unread_count=unread_count,
            human_active_in_chat_recently=(human_takeover_until is not None),
            human_takeover_until=human_takeover_until,
            last_human_message_at=(
                contact.last_human_message_at if contact is not None else None
            ),
            active_outbound_job=active_outbound_job,
            last_aborted_draft=last_aborted_draft,
            messages=messages,
            has_more=has_more,
            next_before_msg_id=next_before_msg_id,
            next_after_msg_id=next_after_msg_id,
        )

    async def get_inbox_status(
        self,
        *,
        limit: int = 20,
        cursor: str | None = None,
        unread_only: bool = False,
        chat_ids: Sequence[int] | None = None,
        since: int | None = None,
        include_preview: bool = True,
        preview_chars: int = 120,
        volume_window_days: int | None = None,
        now: int | None = None,
    ) -> InboxStatusResponse:
        """Return cursor-paginated inbox summary across visible non-denylisted contacts."""
        conn = self.connection
        validated_limit = _validate_int(limit, "limit")
        if validated_limit < 1:
            raise ValueError("limit must be >= 1")
        validated_preview_chars = _validate_int(preview_chars, "preview_chars")
        if validated_preview_chars < 0:
            raise ValueError("preview_chars must be >= 0")
        if since is not None:
            since = _validate_int(since, "since")
        validated_volume_window_days: int | None = None
        if volume_window_days is not None:
            validated_volume_window_days = _validate_int(
                volume_window_days, "volume_window_days"
            )
            if (
                validated_volume_window_days < _VOLUME_WINDOW_MIN_DAYS
                or validated_volume_window_days > _VOLUME_WINDOW_MAX_DAYS
            ):
                raise ValueError(
                    f"volume_window_days must be between {_VOLUME_WINDOW_MIN_DAYS} and {_VOLUME_WINDOW_MAX_DAYS}"
                )

        cursor_tuple = _decode_inbox_cursor(cursor) if cursor is not None else None
        current_now = _resolve_now(now)

        vis_sql, vis_params = _visibility_sql_clause(
            "c.chat_id",
            self.owner_user_id,
            self.denylisted_chat_ids,
            self.allowed_chat_ids,
        )
        inner_clauses = [vis_sql]
        inner_params: list[Any] = list(vis_params)

        if chat_ids is not None:
            allowed_filter_ids: list[int] = []
            for raw_id in chat_ids:
                cid = _validate_int(raw_id, "chat_ids[]")
                if is_chat_visible(
                    cid,
                    owner_user_id=self.owner_user_id,
                    denylisted_chat_ids=self.denylisted_chat_ids,
                    allowed_chat_ids=self.allowed_chat_ids,
                ):
                    if cid not in allowed_filter_ids:
                        allowed_filter_ids.append(cid)
            if not allowed_filter_ids:
                inner_clauses.append("1 = 0")
            else:
                placeholders = ", ".join("?" for _ in allowed_filter_ids)
                inner_clauses.append(f"c.chat_id IN ({placeholders})")
                inner_params.extend(allowed_filter_ids)

        outer_clauses: list[str] = []
        outer_params: list[Any] = []

        if unread_only:
            outer_clauses.append("unread_count > 0")
        if since is not None:
            outer_clauses.append("last_message_at IS NOT NULL AND last_message_at >= ?")
            outer_params.append(since)
        if cursor_tuple is not None:
            outer_clauses.append("(sort_has_msg, sort_ts, chat_id) < (?, ?, ?)")
            outer_params.extend(cursor_tuple)

        outer_where = f"WHERE {' AND '.join(outer_clauses)}" if outer_clauses else ""

        # ADR 0002 §4 & ADR 0006 §4: Exclude soft-deleted rows; emit pure-mirror columns only.
        sql = f"""
        WITH contact_stats AS (
            SELECT
                c.chat_id,
                c.username,
                c.display_name,
                c.last_human_activity_at,
                c.last_human_message_at,
                (
                    SELECT COUNT(*)
                    FROM messages m_unread
                    WHERE m_unread.chat_id = c.chat_id
                      AND m_unread.is_outgoing = 0
                      AND m_unread.msg_id > c.read_inbox_max_id
                      AND m_unread.deleted_at IS NULL
                ) AS unread_count,
                EXISTS (
                    SELECT 1
                    FROM outbound_jobs oj
                    WHERE oj.chat_id = c.chat_id
                      AND oj.status IN ('queued', 'in_progress')
                ) AS has_pending_outbound,
                (
                    SELECT m_last.rowid_pk
                    FROM messages m_last
                    WHERE m_last.chat_id = c.chat_id
                      AND m_last.deleted_at IS NULL
                    ORDER BY m_last.timestamp DESC, m_last.msg_id DESC
                    LIMIT 1
                ) AS last_msg_rowid
            FROM contacts c
            WHERE {' AND '.join(inner_clauses)}
        ),
        dialog_rows AS (
            SELECT
                cs.*,
                m.timestamp AS last_message_at,
                m.is_outgoing AS last_message_outgoing,
                m.origin AS last_message_origin,
                m.text AS last_message_text,
                m.media_type AS last_message_media_type,
                m.media_meta_json AS last_message_media_meta_json,
                CASE WHEN m.timestamp IS NOT NULL THEN 1 ELSE 0 END AS sort_has_msg,
                COALESCE(m.timestamp, 0) AS sort_ts
            FROM contact_stats cs
            LEFT JOIN messages m ON m.rowid_pk = cs.last_msg_rowid
        )
        SELECT *
        FROM dialog_rows
        {outer_where}
        ORDER BY sort_has_msg DESC, sort_ts DESC, chat_id DESC
        LIMIT ?
        """

        async with conn.execute(sql, [*inner_params, *outer_params, validated_limit + 1]) as cur:
            rows = await cur.fetchall()

        has_more = len(rows) > validated_limit
        selected_rows = rows[:validated_limit]

        volume_by_chat: dict[int, tuple[int, int | None]] = {}
        if validated_volume_window_days is not None and selected_rows:
            # Cadence Protocol v1.5 §4.2, §5: single grouped SQL aggregation across all non-deleted origins.
            cutoff_ts = current_now - validated_volume_window_days * 86400
            page_chat_ids = [int(row["chat_id"]) for row in selected_rows]
            placeholders = ", ".join("?" for _ in page_chat_ids)
            volume_sql = f"""
            SELECT
                chat_id,
                COALESCE(SUM(LENGTH(COALESCE(text, ''))), 0) AS volume_chars,
                MIN(msg_id) AS volume_min_msg_id
            FROM messages
            WHERE chat_id IN ({placeholders})
              AND deleted_at IS NULL
              AND timestamp >= ?
            GROUP BY chat_id
            """
            async with conn.execute(volume_sql, [*page_chat_ids, cutoff_ts]) as cur:
                volume_rows = await cur.fetchall()
            for vrow in volume_rows:
                v_min = vrow["volume_min_msg_id"]
                volume_by_chat[int(vrow["chat_id"])] = (
                    int(vrow["volume_chars"]),
                    int(v_min) if v_min is not None else None,
                )

        dialogs: list[InboxDialogSummary] = []
        for row in selected_rows:
            chat_id = int(row["chat_id"])
            last_message_at = row["last_message_at"]
            last_message_outgoing = (
                bool(row["last_message_outgoing"])
                if row["last_message_outgoing"] is not None
                else None
            )
            last_message_origin: MessageOrigin | None = row["last_message_origin"]
            preview: str | None = None
            if include_preview and last_message_at is not None:
                raw_meta = row["last_message_media_meta_json"]
                media_meta = (
                    MediaMetadata.model_validate_json(raw_meta)
                    if raw_meta is not None
                    else None
                )
                msg_stub = MessageRecord(
                    chat_id=chat_id,
                    msg_id=1,
                    is_outgoing=bool(row["last_message_outgoing"]),
                    origin=last_message_origin or "unknown",
                    text=row["last_message_text"],
                    media_type=row["last_message_media_type"],
                    media_meta=media_meta,
                    timestamp=last_message_at,
                    ingested_at=last_message_at,
                )
                preview = _truncate_preview(msg_stub.rendered_text(), validated_preview_chars)

            if validated_volume_window_days is not None:
                volume_chars: int | None
                volume_min_msg_id: int | None
                volume_chars, volume_min_msg_id = volume_by_chat.get(chat_id, (0, None))
            else:
                volume_chars = None
                volume_min_msg_id = None

            dialogs.append(
                InboxDialogSummary(
                    chat_id=chat_id,
                    display_name=row["display_name"],
                    username=row["username"],
                    unread_count=int(row["unread_count"]),
                    has_pending_outbound=bool(row["has_pending_outbound"]),
                    human_active_in_chat_recently=self._is_human_active_recently(
                        row["last_human_activity_at"], current_now
                    ),
                    last_human_message_at=row["last_human_message_at"],
                    last_message_at=last_message_at,
                    last_message_outgoing=last_message_outgoing,
                    last_message_origin=last_message_origin,
                    last_message_preview=preview,
                    volume_chars=volume_chars,
                    volume_min_msg_id=volume_min_msg_id,
                )
            )

        next_cursor: str | None = None
        if has_more and selected_rows:
            last_row = selected_rows[-1]
            next_cursor = _encode_inbox_cursor(
                int(last_row["sort_has_msg"]),
                int(last_row["sort_ts"]),
                int(last_row["chat_id"]),
            )

        global_vis_sql, global_vis_params = _visibility_sql_clause(
            "chat_id",
            self.owner_user_id,
            self.denylisted_chat_ids,
            self.allowed_chat_ids,
        )
        async with conn.execute(
            f"SELECT MAX(last_human_activity_at) AS max_ts FROM contacts WHERE {global_vis_sql}",
            global_vis_params,
        ) as cur:
            activity_row = await cur.fetchone()
        last_human_activity_at = (
            activity_row["max_ts"] if activity_row is not None else None
        )

        return InboxStatusResponse(
            last_human_activity_at=last_human_activity_at,
            dialogs=dialogs,
            next_cursor=next_cursor,
        )

    async def search_chat_history(
        self,
        chat_id: int,
        query: str,
        limit: int = 10,
    ) -> SearchChatHistoryResponse:
        """Search messages strictly within chat_id using trigram FTS5 (>=3 chars) or LIKE (<3)."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        if not isinstance(query, str):
            raise ValueError("query must be a string")
        validated_limit = _validate_int(limit, "limit")
        if validated_limit < 1:
            raise ValueError("limit must be >= 1")

        stripped = query.strip()
        if not stripped or "\x00" in query:
            return SearchChatHistoryResponse(chat_id=target_chat_id, query=query, matches=[])

        matches: list[SearchMatch] = []
        if len(stripped) >= 3:
            fts_expr = _escape_fts5_phrase(stripped)
            sql = """
            SELECT
                m.msg_id,
                m.timestamp,
                m.origin,
                m.is_outgoing,
                m.text,
                snippet(messages_fts, 0, '', '', '...', 48) AS fts_snippet
            FROM messages_fts
            JOIN messages m ON m.rowid_pk = messages_fts.rowid
            WHERE m.chat_id = ?
              AND m.deleted_at IS NULL
              AND messages_fts MATCH ?
            ORDER BY m.timestamp DESC, m.msg_id DESC
            LIMIT ?
            """
            async with conn.execute(sql, (target_chat_id, fts_expr, validated_limit)) as cur:
                rows = await cur.fetchall()
            for row in rows:
                text = row["text"]
                snippet = row["fts_snippet"] or _build_snippet(text or "", stripped)
                matches.append(
                    SearchMatch(
                        msg_id=row["msg_id"],
                        timestamp=row["timestamp"],
                        origin=row["origin"],
                        is_outgoing=bool(row["is_outgoing"]),
                        text=text,
                        snippet=snippet,
                    )
                )
        else:
            # ADR 0002 §4: <3-char fallback with escaped wildcards and Unicode casefold().
            like_pattern = f"%{_escape_like(stripped.casefold())}%"
            sql = """
            SELECT
                msg_id,
                timestamp,
                origin,
                is_outgoing,
                text
            FROM messages
            WHERE chat_id = ?
              AND deleted_at IS NULL
              AND text IS NOT NULL
              AND casefold(text) LIKE ? ESCAPE '\\'
            ORDER BY timestamp DESC, msg_id DESC
            LIMIT ?
            """
            async with conn.execute(sql, (target_chat_id, like_pattern, validated_limit)) as cur:
                rows = await cur.fetchall()
            for row in rows:
                text = row["text"]
                matches.append(
                    SearchMatch(
                        msg_id=row["msg_id"],
                        timestamp=row["timestamp"],
                        origin=row["origin"],
                        is_outgoing=bool(row["is_outgoing"]),
                        text=text,
                        snippet=_build_snippet(text or "", stripped),
                    )
                )

        return SearchChatHistoryResponse(chat_id=target_chat_id, query=query, matches=matches)

    async def create_outbound_job(self, job: OutboundJobRecord) -> OutboundJobRecord:
        """Persist a new OutboundJobRecord after verifying chat_id is not denylisted."""
        conn = self.connection
        self._require_allowed_chat_id(job.chat_id)
        bubbles_json = (
            json.dumps([b.model_dump() for b in job.bubbles], ensure_ascii=False)
            if job.bubbles is not None
            else None
        )
        payload_json = json.dumps(job.payload, ensure_ascii=False) if job.payload is not None else None
        sent_msg_ids_json = json.dumps(job.sent_msg_ids)

        async with self._write_lock:
            await conn.execute(
                """
                INSERT INTO outbound_jobs (
                    job_id, chat_id, job_type, bubbles_json, payload_json, up_to_msg_id,
                    mark_read, patience, reply_to_msg_id,
                    status, sent_msg_ids_json, error, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    job.job_id,
                    job.chat_id,
                    job.job_type,
                    bubbles_json,
                    payload_json,
                    job.up_to_msg_id,
                    int(job.mark_read),
                    job.patience,
                    None,
                    job.status,
                    sent_msg_ids_json,
                    job.error,
                    job.created_at,
                    job.updated_at,
                ),
            )
            await conn.commit()
        return job

    async def get_outbound_job(self, job_id: str) -> OutboundJobRecord | None:
        """Fetch an outbound job by job_id; raises DenylistedChatError if row is denylisted."""
        conn = self.connection
        async with conn.execute("SELECT * FROM outbound_jobs WHERE job_id = ?", (job_id,)) as cur:
            row = await cur.fetchone()
        if row is None:
            return None
        self._require_allowed_chat_id(row["chat_id"])
        return _row_to_outbound_job(row)

    async def update_outbound_job(
        self,
        job_id: str,
        *,
        status: OutboundJobStatus | None = None,
        sent_msg_ids: Sequence[int] | None = None,
        error: str | None | _UnsetType = _UNSET,
        updated_at: int | None = None,
    ) -> OutboundJobRecord | None:
        """Update status, sent_msg_ids, error, or updated_at on an existing outbound job."""
        conn = self.connection
        ts = _resolve_now(updated_at)

        async with self._write_lock:
            async with conn.execute("SELECT * FROM outbound_jobs WHERE job_id = ?", (job_id,)) as cur:
                row = await cur.fetchone()
            if row is None:
                return None

            existing = _row_to_outbound_job(row)
            self._require_allowed_chat_id(existing.chat_id)

            new_sent_msg_ids = (
                [_validate_int(mid, "sent_msg_ids[]") for mid in sent_msg_ids]
                if sent_msg_ids is not None
                else existing.sent_msg_ids
            )
            new_error = existing.error if error is _UNSET else error
            updated = existing.model_copy(
                update={
                    "status": status if status is not None else existing.status,
                    "sent_msg_ids": new_sent_msg_ids,
                    "error": new_error,
                    "updated_at": ts,
                }
            )
            # Re-validate updated fields against OutboundJobRecord Literal/model constraints.
            updated = OutboundJobRecord.model_validate(updated.model_dump())

            await conn.execute(
                """
                UPDATE outbound_jobs
                SET status = ?,
                    sent_msg_ids_json = ?,
                    error = ?,
                    updated_at = ?
                WHERE job_id = ?
                """,
                (
                    updated.status,
                    json.dumps(updated.sent_msg_ids),
                    updated.error,
                    updated.updated_at,
                    job_id,
                ),
            )
            await conn.commit()
        return updated

    async def list_active_outbound_jobs(
        self, chat_id: int | None = None
    ) -> list[OutboundJobRecord]:
        """Return queued or in_progress outbound jobs in FIFO creation order."""
        conn = self.connection
        clauses = ["status IN ('queued', 'in_progress')"]
        params: list[Any] = []
        if chat_id is not None:
            target_chat_id = self._require_allowed_chat_id(chat_id)
            clauses.append("chat_id = ?")
            params.append(target_chat_id)
        else:
            vis_sql, vis_params = _visibility_sql_clause(
                "chat_id",
                self.owner_user_id,
                self.denylisted_chat_ids,
                self.allowed_chat_ids,
            )
            clauses.append(vis_sql)
            params.extend(vis_params)

        sql = f"""
        SELECT *
        FROM outbound_jobs
        WHERE {' AND '.join(clauses)}
        ORDER BY created_at ASC, rowid ASC
        """
        async with conn.execute(sql, params) as cur:
            rows = await cur.fetchall()
        return [_row_to_outbound_job(row) for row in rows]

    async def cancel_active_outbound_jobs(
        self,
        chat_id: int | None = None,
        *,
        status: OutboundJobStatus = "cancelled",
        error: str | None = None,
        updated_at: int | None = None,
    ) -> list[OutboundJobRecord]:
        """Transition all queued/in_progress jobs (scoped or global) to a terminal abort/cancel status."""
        conn = self.connection
        if status not in _CANCELLABLE_TARGET_STATUSES:
            raise ValueError(
                f"status must be one of {_CANCELLABLE_TARGET_STATUSES}, got {status!r}"
            )
        ts = _resolve_now(updated_at)

        clauses = ["status IN ('queued', 'in_progress')"]
        where_params: list[Any] = []
        if chat_id is not None:
            target_chat_id = self._require_allowed_chat_id(chat_id)
            clauses.append("chat_id = ?")
            where_params.append(target_chat_id)
        else:
            vis_sql, vis_params = _visibility_sql_clause(
                "chat_id",
                self.owner_user_id,
                self.denylisted_chat_ids,
                self.allowed_chat_ids,
            )
            clauses.append(vis_sql)
            where_params.extend(vis_params)

        where_sql = " AND ".join(clauses)
        async with self._write_lock:
            async with conn.execute(
                f"SELECT * FROM outbound_jobs WHERE {where_sql} ORDER BY created_at ASC, rowid ASC",
                where_params,
            ) as cur:
                rows = await cur.fetchall()
            if not rows:
                return []

            set_clauses = ["status = ?"]
            update_params: list[Any] = [status]
            if error is not None:
                set_clauses.append("error = ?")
                update_params.append(error)
            set_clauses.append("updated_at = ?")
            update_params.append(ts)

            await conn.execute(
                f"UPDATE outbound_jobs SET {', '.join(set_clauses)} WHERE {where_sql}",
                [*update_params, *where_params],
            )
            await conn.commit()

        updated_jobs: list[OutboundJobRecord] = []
        for row in rows:
            existing = _row_to_outbound_job(row)
            updates: dict[str, Any] = {"status": status, "updated_at": ts}
            if error is not None:
                updates["error"] = error
            updated_jobs.append(
                OutboundJobRecord.model_validate(existing.model_copy(update=updates).model_dump())
            )
        return updated_jobs

    async def get_style_profile(
        self,
        chat_id: int,
        lookback_days: int | None = 180,
        *,
        now: int | None = None,
        max_candidates: int | None = _STYLE_DEFAULT_CANDIDATES,
        max_prompt_gap_sec: int | None = _STYLE_DEFAULT_PROMPT_GAP_SEC,
        max_exchange_turns: int | None = _STYLE_DEFAULT_EXCHANGE_TURNS,
    ) -> StyleProfile | None:
        """Build per-dialog mechanical StyleProfile or return None on cold start (Cadence Protocol v1.7 / v1.8 §4.2, ADR 0005 §3)."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        if lookback_days is None:
            validated_days = 180
        else:
            validated_days = _validate_int(lookback_days, "lookback_days")
            if validated_days < 1 or validated_days > _STYLE_MAX_LOOKBACK_DAYS:
                raise ValueError(
                    f"lookback_days must be between 1 and {_STYLE_MAX_LOOKBACK_DAYS}"
                )

        if max_candidates is None:
            effective_max_candidates = _STYLE_DEFAULT_CANDIDATES
        else:
            effective_max_candidates = _validate_int(max_candidates, "max_candidates")
            if (
                effective_max_candidates < _STYLE_MIN_CANDIDATES
                or effective_max_candidates > _STYLE_MAX_CANDIDATES
            ):
                raise ValueError(
                    f"max_candidates must be between {_STYLE_MIN_CANDIDATES} and {_STYLE_MAX_CANDIDATES}"
                )

        if max_prompt_gap_sec is None:
            effective_max_prompt_gap_sec = _STYLE_DEFAULT_PROMPT_GAP_SEC
        else:
            effective_max_prompt_gap_sec = _validate_int(
                max_prompt_gap_sec, "max_prompt_gap_sec"
            )
            if (
                effective_max_prompt_gap_sec < _STYLE_MIN_PROMPT_GAP_SEC
                or effective_max_prompt_gap_sec > _STYLE_MAX_PROMPT_GAP_SEC
            ):
                raise ValueError(
                    f"max_prompt_gap_sec must be between {_STYLE_MIN_PROMPT_GAP_SEC} and {_STYLE_MAX_PROMPT_GAP_SEC}"
                )

        if max_exchange_turns is None:
            effective_max_exchange_turns = _STYLE_DEFAULT_EXCHANGE_TURNS
        else:
            effective_max_exchange_turns = _validate_int(
                max_exchange_turns, "max_exchange_turns"
            )
            if (
                effective_max_exchange_turns < _STYLE_MIN_EXCHANGE_TURNS
                or effective_max_exchange_turns > _STYLE_MAX_EXCHANGE_TURNS
            ):
                raise ValueError(
                    f"max_exchange_turns must be between {_STYLE_MIN_EXCHANGE_TURNS} and {_STYLE_MAX_EXCHANGE_TURNS}"
                )

        current_now = _resolve_now(now)

        async with conn.execute("PRAGMA table_info(messages)") as cur:
            message_cols = {row["name"] for row in await cur.fetchall()}
        has_deleted_at = "deleted_at" in message_cols
        has_reactions_json = "reactions_json" in message_cols
        has_media_meta_json = "media_meta_json" in message_cols
        has_reply_to_msg_id = "reply_to_msg_id" in message_cols
        deleted_clause = "AND deleted_at IS NULL" if has_deleted_at else ""
        media_meta_col = (
            "media_meta_json" if has_media_meta_json else "NULL AS media_meta_json"
        )
        reply_to_col = (
            "reply_to_msg_id" if has_reply_to_msg_id else "NULL AS reply_to_msg_id"
        )
        reactions_col = (
            "reactions_json" if has_reactions_json else "NULL AS reactions_json"
        )

        daemon_sent_msg_ids = await self._load_daemon_sent_msg_ids(target_chat_id)
        daemon_ids_json = json.dumps(sorted(daemon_sent_msg_ids))
        daemon_reactions = (
            await self._load_daemon_reactions(target_chat_id)
            if has_reactions_json
            else set()
        )

        async def _load_window(
            cutoff_ts: int,
        ) -> tuple[
            list[_SegmentedCandidateTurn],
            list[aiosqlite.Row],
            dict[int, StyleCandidateMessage],
            list[aiosqlite.Row],
            dict[str, tuple[str | None, str | None, bool]],
        ]:
            # ADR 0002 §4 & Cadence Protocol v1.7 §4.2: exclude origin='daemon' and outbound_jobs.sent_msg_ids_json.
            async with conn.execute(
                f"""
                SELECT msg_id, is_outgoing, origin, text, media_type, timestamp
                FROM messages
                WHERE chat_id = ?
                  AND timestamp >= ?
                  {deleted_clause}
                  AND is_outgoing = 1
                  AND (
                      origin = 'human'
                      OR (
                          origin = 'unknown'
                          AND NOT EXISTS (
                              SELECT 1
                              FROM json_each(?) AS d
                              WHERE d.value = messages.msg_id
                          )
                      )
                  )
                ORDER BY timestamp DESC, msg_id DESC
                LIMIT ?
                """,
                (target_chat_id, cutoff_ts, daemon_ids_json, _STYLE_SCAN_LIMIT),
            ) as cur:
                owner_rows_desc = await cur.fetchall()

            if not owner_rows_desc:
                return [], [], {}, [], {}

            owner_rows = list(reversed(owner_rows_desc))
            authentic_owner_text_ids = {
                int(row["msg_id"])
                for row in owner_rows
                if isinstance(row["text"], str) and row["text"].strip()
            }
            if not authentic_owner_text_ids:
                return [], owner_rows, {}, [], {}

            min_ts = int(owner_rows[0]["timestamp"])
            min_msg_id = int(owner_rows[0]["msg_id"])
            max_ts = int(owner_rows[-1]["timestamp"])
            max_msg_id = int(owner_rows[-1]["msg_id"])

            async with conn.execute(
                f"""
                SELECT msg_id, is_outgoing, origin, text, media_type,
                       {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
                FROM messages
                WHERE chat_id = ?
                  {deleted_clause}
                  AND (timestamp < ? OR (timestamp = ? AND msg_id < ?))
                ORDER BY timestamp DESC, msg_id DESC
                LIMIT ?
                """,
                (
                    target_chat_id,
                    min_ts,
                    min_ts,
                    min_msg_id,
                    _STYLE_PRECEDING_BURST_LIMIT,
                ),
            ) as cur:
                leading_rows_desc = await cur.fetchall()

            async with conn.execute(
                f"""
                SELECT msg_id, is_outgoing, origin, text, media_type,
                       {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
                FROM messages
                WHERE chat_id = ?
                  {deleted_clause}
                  AND (timestamp > ? OR (timestamp = ? AND msg_id >= ?))
                  AND (timestamp < ? OR (timestamp = ? AND msg_id <= ?))
                ORDER BY timestamp ASC, msg_id ASC
                """,
                (target_chat_id, min_ts, min_ts, min_msg_id, max_ts, max_ts, max_msg_id),
            ) as cur:
                window_dialog_rows = await cur.fetchall()

            dialog_rows = [*reversed(leading_rows_desc), *window_dialog_rows]
            dialog_rows_by_id = {int(row["msg_id"]): row for row in dialog_rows}
            referenced_reply_ids: set[int] = set()
            for row in dialog_rows:
                if int(row["msg_id"]) not in authentic_owner_text_ids:
                    continue
                raw_reply_to = row["reply_to_msg_id"]
                if raw_reply_to is not None and not isinstance(raw_reply_to, bool):
                    referenced_reply_ids.add(int(raw_reply_to))

            missing_reply_ids = sorted(
                rid for rid in referenced_reply_ids if rid not in dialog_rows_by_id
            )
            fetched_reply_rows: list[aiosqlite.Row] = []
            if missing_reply_ids:
                chunk_size = 500
                for idx in range(0, len(missing_reply_ids), chunk_size):
                    chunk = missing_reply_ids[idx : idx + chunk_size]
                    placeholders = ", ".join("?" for _ in chunk)
                    async with conn.execute(
                        f"""
                        SELECT msg_id, is_outgoing, origin, text, media_type,
                               {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
                        FROM messages
                        WHERE chat_id = ?
                          {deleted_clause}
                          AND is_outgoing = 0
                          AND msg_id IN ({placeholders})
                        """,
                        [target_chat_id, *chunk],
                    ) as cur:
                        fetched_reply_rows.extend(await cur.fetchall())

            sticker_ids_in_dialog: set[str] = set()
            for row in (*dialog_rows, *fetched_reply_rows):
                _, sid, _, _ = _parse_sticker_meta_fields(row["media_meta_json"])
                if sid is not None:
                    sticker_ids_in_dialog.add(sid)
            sticker_meta_map = await self._load_sticker_meta_map(sticker_ids_in_dialog)

            peer_reply_targets: dict[int, StyleCandidateMessage] = {}
            for rid in referenced_reply_ids:
                row = dialog_rows_by_id.get(rid)
                if row is not None and not bool(row["is_outgoing"]):
                    peer_reply_targets[rid] = _row_to_style_candidate_message(
                        row,
                        daemon_reactions=daemon_reactions,
                        sticker_meta_map=sticker_meta_map,
                    )
            for row in fetched_reply_rows:
                rid = int(row["msg_id"])
                peer_reply_targets[rid] = _row_to_style_candidate_message(
                    row,
                    daemon_reactions=daemon_reactions,
                    sticker_meta_map=sticker_meta_map,
                )

            turns = _segment_candidate_turns(
                dialog_rows,
                authentic_owner_text_ids,
                daemon_sent_msg_ids=daemon_sent_msg_ids,
                daemon_reactions=daemon_reactions,
                max_prompt_gap_sec=effective_max_prompt_gap_sec,
                sticker_meta_map=sticker_meta_map,
                peer_reply_targets=peer_reply_targets,
            )
            return turns, owner_rows, peer_reply_targets, dialog_rows, sticker_meta_map

        primary_cutoff_ts = current_now - (validated_days * 86400)
        active_cutoff_ts = primary_cutoff_ts
        (
            segmented_turns,
            owner_rows,
            peer_reply_targets,
            dialog_rows,
            sticker_meta_map,
        ) = await _load_window(primary_cutoff_ts)

        if len(segmented_turns) < _STYLE_MIN_TURNS and validated_days < _STYLE_MAX_LOOKBACK_DAYS:
            fallback_cutoff_ts = current_now - (_STYLE_MAX_LOOKBACK_DAYS * 86400)
            (
                segmented_turns,
                owner_rows,
                peer_reply_targets,
                dialog_rows,
                sticker_meta_map,
            ) = await _load_window(fallback_cutoff_ts)
            active_cutoff_ts = fallback_cutoff_ts

        if len(segmented_turns) < _STYLE_MIN_TURNS:
            return None

        latest_owner_msg_id = (
            max(int(row["msg_id"]) for row in owner_rows) if owner_rows else None
        )
        sticker_count = sum(1 for row in owner_rows if row["media_type"] == "sticker")

        widened_turns = _widen_candidate_turns(
            segmented_turns,
            max_exchange_turns=effective_max_exchange_turns,
            max_prompt_gap_sec=effective_max_prompt_gap_sec,
            peer_reply_targets=peer_reply_targets,
        )

        reaction_rate = 0.0
        top_reactions: list[str] = []
        reaction_turns: list[_SegmentedCandidateTurn] = []
        if has_reactions_json:
            async with conn.execute(
                f"""
                SELECT msg_id, is_outgoing, origin, text, media_type,
                       {media_meta_col}, {reply_to_col}, timestamp, reactions_json
                FROM messages
                WHERE chat_id = ?
                  AND timestamp >= ?
                  {deleted_clause}
                  AND is_outgoing = 0
                ORDER BY timestamp ASC, msg_id ASC
                """,
                (target_chat_id, active_cutoff_ts),
            ) as cur:
                peer_rows = await cur.fetchall()

            qualifying_reaction_rows: list[aiosqlite.Row] = []
            if peer_rows and any(
                isinstance(row["reactions_json"], str) and row["reactions_json"].strip() != ""
                for row in peer_rows
            ):
                owner_positions = [
                    (int(row["timestamp"]), int(row["msg_id"])) for row in owner_rows
                ]
                min_owner_pos = (
                    owner_positions[0] if len(owner_rows) == _STYLE_SCAN_LIMIT else None
                )
                reaction_counts: Counter[str] = Counter()
                reacted_peer_count = 0
                for peer_row in peer_rows:
                    peer_msg_id = int(peer_row["msg_id"])
                    peer_ts = int(peer_row["timestamp"])
                    parsed_rxns = _parse_style_reactions(
                        peer_row["reactions_json"],
                        msg_id=peer_msg_id,
                        is_outgoing=False,
                        daemon_reactions=daemon_reactions,
                    )
                    chosen_emojis = list(
                        dict.fromkeys(r.emoji for r in parsed_rxns if r.chosen)
                    )
                    if not chosen_emojis:
                        continue
                    reacted_peer_count += 1
                    for emoji in chosen_emojis:
                        reaction_counts[emoji] += 1

                    # Cadence Protocol v1.9 §4.2: extract authentic owner reaction-only turns
                    # (no subsequent authentic owner message within max_prompt_gap_sec).
                    if min_owner_pos is not None and (peer_ts, peer_msg_id) < min_owner_pos:
                        continue
                    next_owner_idx = bisect_right(owner_positions, (peer_ts, peer_msg_id))
                    has_subsequent_owner_msg = (
                        next_owner_idx < len(owner_positions)
                        and (owner_positions[next_owner_idx][0] - peer_ts)
                        <= effective_max_prompt_gap_sec
                    )
                    if not has_subsequent_owner_msg:
                        qualifying_reaction_rows.append(peer_row)

                reaction_rate = reacted_peer_count / len(peer_rows)
                top_reactions = [
                    emoji for emoji, count in reaction_counts.most_common() if count >= 2
                ][:5]

            if qualifying_reaction_rows:
                text_turn_msg_ids: set[int] = set()
                for wt in widened_turns:
                    wt_msgs = (
                        wt.messages
                        if wt.messages is not None
                        else (*wt.peer_messages, *wt.owner_messages)
                    )
                    for msg in wt_msgs:
                        text_turn_msg_ids.add(msg.msg_id)

                remaining_reaction_rows = [
                    qrow
                    for qrow in qualifying_reaction_rows
                    if int(qrow["msg_id"]) not in text_turn_msg_ids
                ]
                if remaining_reaction_rows:
                    max_owner_ts = int(owner_rows[-1]["timestamp"])
                    max_owner_msg_id = int(owner_rows[-1]["msg_id"])
                    async with conn.execute(
                        f"""
                        SELECT msg_id, is_outgoing, origin, text, media_type,
                               {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
                        FROM messages
                        WHERE chat_id = ?
                          {deleted_clause}
                          AND (timestamp > ? OR (timestamp = ? AND msg_id > ?))
                        ORDER BY timestamp ASC, msg_id ASC
                        """,
                        (target_chat_id, max_owner_ts, max_owner_ts, max_owner_msg_id),
                    ) as cur:
                        trailing_rows = await cur.fetchall()

                    timeline_rows = [*dialog_rows, *trailing_rows]
                    timeline_idx_by_id = {
                        int(row["msg_id"]): idx for idx, row in enumerate(timeline_rows)
                    }

                    pending_windows: list[list[aiosqlite.Row]] = []
                    claimed_reaction_msg_ids: set[int] = set()
                    extra_sticker_ids: set[str] = set()

                    for qrow in remaining_reaction_rows:
                        q_mid = int(qrow["msg_id"])
                        q_ts = int(qrow["timestamp"])
                        if q_mid in text_turn_msg_ids or q_mid in claimed_reaction_msg_ids:
                            continue

                        t_idx = timeline_idx_by_id.get(q_mid)
                        if t_idx is not None:
                            candidate_slice = timeline_rows[
                                max(0, t_idx - (_STYLE_MAX_SNIPPET_MESSAGES - 1)) : t_idx + 1
                            ]
                        else:
                            async with conn.execute(
                                f"""
                                SELECT msg_id, is_outgoing, origin, text, media_type,
                                       {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
                                FROM messages
                                WHERE chat_id = ?
                                  {deleted_clause}
                                  AND (timestamp < ? OR (timestamp = ? AND msg_id <= ?))
                                ORDER BY timestamp DESC, msg_id DESC
                                LIMIT ?
                                """,
                                (
                                    target_chat_id,
                                    q_ts,
                                    q_ts,
                                    q_mid,
                                    _STYLE_MAX_SNIPPET_MESSAGES,
                                ),
                            ) as cur:
                                slice_desc = await cur.fetchall()
                            candidate_slice = list(reversed(slice_desc))

                        window_desc: list[aiosqlite.Row] = [qrow]
                        next_ts = q_ts
                        for prev_row in reversed(candidate_slice[:-1]):
                            if len(window_desc) >= _STYLE_MAX_SNIPPET_MESSAGES:
                                break
                            prev_mid = int(prev_row["msg_id"])
                            prev_ts = int(prev_row["timestamp"])
                            if bool(prev_row["is_outgoing"]):
                                break
                            if (
                                prev_mid in text_turn_msg_ids
                                or prev_mid in claimed_reaction_msg_ids
                            ):
                                break
                            if (next_ts - prev_ts) > effective_max_prompt_gap_sec:
                                break
                            window_desc.append(prev_row)
                            next_ts = prev_ts

                        window_rows = list(reversed(window_desc))
                        for wrow in window_rows:
                            claimed_reaction_msg_ids.add(int(wrow["msg_id"]))
                            _, wsid, _, _ = _parse_sticker_meta_fields(wrow["media_meta_json"])
                            if wsid is not None and wsid not in sticker_meta_map:
                                extra_sticker_ids.add(wsid)
                        pending_windows.append(window_rows)

                    if extra_sticker_ids:
                        sticker_meta_map = {
                            **sticker_meta_map,
                            **(await self._load_sticker_meta_map(extra_sticker_ids)),
                        }

                    for window_rows in pending_windows:
                        cand_msgs = [
                            _row_to_style_candidate_message(
                                r,
                                daemon_reactions=daemon_reactions,
                                sticker_meta_map=sticker_meta_map,
                            )
                            for r in window_rows
                        ]
                        reaction_turns.append(
                            _SegmentedCandidateTurn(
                                kind="reaction",
                                peer_messages=cand_msgs,
                                owner_messages=[],
                                start_ts=cand_msgs[0].timestamp,
                                end_ts=cand_msgs[-1].timestamp,
                                messages=tuple(cand_msgs),
                            )
                        )

        metrics, top_emojis = _compute_style_metrics(
            segmented_turns,
            sticker_count=sticker_count,
            total_owner_messages=len(owner_rows),
            reaction_rate=reaction_rate,
        )
        all_candidate_turns = sorted(
            [*widened_turns, *reaction_turns],
            key=lambda t: (
                t.start_ts,
                t.end_ts,
                t.messages[-1].msg_id if t.messages else 0,
            ),
        )
        candidates = _select_style_candidates(
            all_candidate_turns,
            max_candidates=effective_max_candidates,
        )
        return StyleProfile(
            sample_size_turns=len(segmented_turns),
            latest_owner_msg_id=latest_owner_msg_id,
            top_emojis=top_emojis,
            top_reactions=top_reactions,
            metrics=metrics,
            candidates=candidates,
        )

    async def get_sticker_emoji_context(
        self,
        chat_id: int,
        *,
        lookback_days: int | None = _STICKER_CTX_DEFAULT_LOOKBACK_DAYS,
        max_stickers: int = _STICKER_CTX_DEFAULT_STICKERS,
        max_emojis: int = _STICKER_CTX_DEFAULT_EMOJIS,
        max_reactions: int = _STICKER_CTX_DEFAULT_REACTIONS,
        samples_per_item: int = _STICKER_CTX_DEFAULT_SAMPLES,
        context_messages_before: int = _STICKER_CTX_DEFAULT_CONTEXT_BEFORE,
        now: int | None = None,
    ) -> StickerEmojiContextResponse:
        """Return entity-grouped authentic owner sticker, recurring inline-emoji, and reaction usage with context windows (Cadence Protocol v1.8 / v1.9 §4.2, §5)."""
        conn = self.connection
        target_chat_id = self._require_allowed_chat_id(chat_id)
        if target_chat_id <= 0:
            raise ValueError("chat_id must be a positive integer")

        if lookback_days is None:
            validated_days = _STICKER_CTX_DEFAULT_LOOKBACK_DAYS
        else:
            validated_days = _validate_int(lookback_days, "lookback_days")
            if (
                validated_days < _STICKER_CTX_MIN_LOOKBACK_DAYS
                or validated_days > _STICKER_CTX_MAX_LOOKBACK_DAYS
            ):
                raise ValueError(
                    f"lookback_days must be between {_STICKER_CTX_MIN_LOOKBACK_DAYS} and {_STICKER_CTX_MAX_LOOKBACK_DAYS}"
                )

        validated_max_stickers = _validate_int(max_stickers, "max_stickers")
        if (
            validated_max_stickers < _STICKER_CTX_MIN_STICKERS
            or validated_max_stickers > _STICKER_CTX_MAX_STICKERS
        ):
            raise ValueError(
                f"max_stickers must be between {_STICKER_CTX_MIN_STICKERS} and {_STICKER_CTX_MAX_STICKERS}"
            )

        validated_max_emojis = _validate_int(max_emojis, "max_emojis")
        if (
            validated_max_emojis < _STICKER_CTX_MIN_EMOJIS
            or validated_max_emojis > _STICKER_CTX_MAX_EMOJIS
        ):
            raise ValueError(
                f"max_emojis must be between {_STICKER_CTX_MIN_EMOJIS} and {_STICKER_CTX_MAX_EMOJIS}"
            )

        validated_max_reactions = _validate_int(max_reactions, "max_reactions")
        if (
            validated_max_reactions < _STICKER_CTX_MIN_REACTIONS
            or validated_max_reactions > _STICKER_CTX_MAX_REACTIONS
        ):
            raise ValueError(
                f"max_reactions must be between {_STICKER_CTX_MIN_REACTIONS} and {_STICKER_CTX_MAX_REACTIONS}"
            )

        validated_samples = _validate_int(samples_per_item, "samples_per_item")
        if (
            validated_samples < _STICKER_CTX_MIN_SAMPLES
            or validated_samples > _STICKER_CTX_MAX_SAMPLES
        ):
            raise ValueError(
                f"samples_per_item must be between {_STICKER_CTX_MIN_SAMPLES} and {_STICKER_CTX_MAX_SAMPLES}"
            )

        validated_context_before = _validate_int(
            context_messages_before, "context_messages_before"
        )
        if (
            validated_context_before < _STICKER_CTX_MIN_CONTEXT_BEFORE
            or validated_context_before > _STICKER_CTX_MAX_CONTEXT_BEFORE
        ):
            raise ValueError(
                f"context_messages_before must be between {_STICKER_CTX_MIN_CONTEXT_BEFORE} and {_STICKER_CTX_MAX_CONTEXT_BEFORE}"
            )

        current_now = _resolve_now(now)
        cutoff_ts = current_now - (validated_days * 86400)

        async with conn.execute("PRAGMA table_info(messages)") as cur:
            message_cols = {row["name"] for row in await cur.fetchall()}
        has_deleted_at = "deleted_at" in message_cols
        has_reactions_json = "reactions_json" in message_cols
        has_media_meta_json = "media_meta_json" in message_cols
        has_reply_to_msg_id = "reply_to_msg_id" in message_cols
        deleted_clause = "AND deleted_at IS NULL" if has_deleted_at else ""
        media_meta_col = (
            "media_meta_json" if has_media_meta_json else "NULL AS media_meta_json"
        )
        reply_to_col = (
            "reply_to_msg_id" if has_reply_to_msg_id else "NULL AS reply_to_msg_id"
        )
        reactions_col = (
            "reactions_json" if has_reactions_json else "NULL AS reactions_json"
        )

        daemon_sent_msg_ids = await self._load_daemon_sent_msg_ids(target_chat_id)
        daemon_ids_json = json.dumps(sorted(daemon_sent_msg_ids))
        daemon_reactions = (
            await self._load_daemon_reactions(target_chat_id)
            if has_reactions_json
            else set()
        )

        async with conn.execute(
            f"""
            SELECT msg_id, is_outgoing, origin, text, media_type,
                   {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
            FROM messages
            WHERE chat_id = ?
              AND timestamp >= ?
              {deleted_clause}
              AND is_outgoing = 1
              AND (
                  origin = 'human'
                  OR (
                      origin = 'unknown'
                      AND NOT EXISTS (
                          SELECT 1
                          FROM json_each(?) AS d
                          WHERE d.value = messages.msg_id
                      )
                  )
              )
            ORDER BY timestamp ASC, msg_id ASC
            """,
            (target_chat_id, cutoff_ts, daemon_ids_json),
        ) as cur:
            owner_rows = await cur.fetchall()

        reaction_candidate_rows: list[aiosqlite.Row] = []
        if has_reactions_json:
            async with conn.execute(
                f"""
                SELECT msg_id, is_outgoing, origin, text, media_type,
                       {media_meta_col}, {reply_to_col}, timestamp, reactions_json
                FROM messages
                WHERE chat_id = ?
                  AND timestamp >= ?
                  {deleted_clause}
                  AND reactions_json IS NOT NULL
                  AND reactions_json != ''
                  AND reactions_json != '[]'
                ORDER BY timestamp ASC, msg_id ASC
                """,
                (target_chat_id, cutoff_ts),
            ) as cur:
                reaction_candidate_rows = await cur.fetchall()

        latest_owner_msg_id = (
            max(int(row["msg_id"]) for row in owner_rows) if owner_rows else None
        )
        sample_size_sticker_msgs = sum(
            1 for row in owner_rows if row["media_type"] == "sticker"
        )

        sticker_groups: dict[str, list[aiosqlite.Row]] = {}
        emoji_groups: dict[str, list[aiosqlite.Row]] = {}
        sticker_ids_seen: set[str] = set()

        for row in owner_rows:
            if row["media_type"] == "sticker":
                _, sid, _, _ = _parse_sticker_meta_fields(row["media_meta_json"])
                if sid is not None:
                    sticker_ids_seen.add(sid)
                    sticker_groups.setdefault(sid, []).append(row)
            text = row["text"]
            if isinstance(text, str) and text.strip():
                for emoji in dict.fromkeys(_extract_emojis(text)):
                    emoji_groups.setdefault(emoji, []).append(row)

        # Cadence Protocol v1.9 §4.2: scan non-deleted messages (peer + rare self-reactions)
        # carrying >= 1 authentic non-daemon chosen=True reaction; reactions require no >= 2 threshold.
        sample_size_reaction_msgs = 0
        reaction_groups: dict[str, list[aiosqlite.Row]] = {}
        for row in reaction_candidate_rows:
            parsed_rxns = _parse_style_reactions(
                row["reactions_json"],
                msg_id=int(row["msg_id"]),
                is_outgoing=bool(row["is_outgoing"]),
                daemon_reactions=daemon_reactions,
            )
            chosen_emojis = list(dict.fromkeys(r.emoji for r in parsed_rxns if r.chosen))
            if not chosen_emojis:
                continue
            sample_size_reaction_msgs += 1
            for emoji in chosen_emojis:
                reaction_groups.setdefault(emoji, []).append(row)

        ranked_stickers = sorted(
            sticker_groups.items(),
            key=lambda kv: (
                -len(kv[1]),
                -int(kv[1][-1]["timestamp"]),
                -int(kv[1][-1]["msg_id"]),
                kv[0],
            ),
        )[:validated_max_stickers]

        # Recurring inline owner emojis match StyleProfile top_emojis threshold (>= 2 messages).
        ranked_emojis = sorted(
            ((emoji, rows) for emoji, rows in emoji_groups.items() if len(rows) >= 2),
            key=lambda kv: (
                -len(kv[1]),
                -int(kv[1][-1]["timestamp"]),
                -int(kv[1][-1]["msg_id"]),
                kv[0],
            ),
        )[:validated_max_emojis]

        ranked_reactions = sorted(
            reaction_groups.items(),
            key=lambda kv: (
                -len(kv[1]),
                -int(kv[1][-1]["timestamp"]),
                -int(kv[1][-1]["msg_id"]),
                kv[0],
            ),
        )[:validated_max_reactions]

        selected_target_rows: dict[int, aiosqlite.Row] = {}
        for _, rows in ranked_stickers:
            for target_row in rows[-validated_samples:]:
                selected_target_rows[int(target_row["msg_id"])] = target_row
        for _, rows in ranked_emojis:
            for target_row in rows[-validated_samples:]:
                selected_target_rows[int(target_row["msg_id"])] = target_row
        for _, rows in ranked_reactions:
            for target_row in rows[-validated_samples:]:
                target_mid = int(target_row["msg_id"])
                selected_target_rows[target_mid] = target_row
                _, rsid, _, _ = _parse_sticker_meta_fields(target_row["media_meta_json"])
                if rsid is not None:
                    sticker_ids_seen.add(rsid)

        preceding_by_target: dict[int, list[aiosqlite.Row]] = {}
        if validated_context_before > 0 and selected_target_rows:
            for target_msg_id, target_row in selected_target_rows.items():
                target_ts = int(target_row["timestamp"])
                async with conn.execute(
                    f"""
                    SELECT msg_id, is_outgoing, origin, text, media_type,
                           {media_meta_col}, {reply_to_col}, timestamp, {reactions_col}
                    FROM messages
                    WHERE chat_id = ?
                      {deleted_clause}
                      AND (timestamp < ? OR (timestamp = ? AND msg_id < ?))
                    ORDER BY timestamp DESC, msg_id DESC
                    LIMIT ?
                    """,
                    (
                        target_chat_id,
                        target_ts,
                        target_ts,
                        target_msg_id,
                        validated_context_before,
                    ),
                ) as cur:
                    before_desc = await cur.fetchall()
                before_asc = list(reversed(before_desc))
                for brow in before_asc:
                    _, bsid, _, _ = _parse_sticker_meta_fields(brow["media_meta_json"])
                    if bsid is not None:
                        sticker_ids_seen.add(bsid)
                preceding_by_target[target_msg_id] = before_asc

        sticker_meta_map = (
            await self._load_sticker_meta_map(sticker_ids_seen)
            if sticker_ids_seen
            else {}
        )

        def _build_sample(target_row: aiosqlite.Row) -> StickerEmojiContextSample:
            target_mid = int(target_row["msg_id"])
            ctx_rows = [*preceding_by_target.get(target_mid, ()), target_row]
            return StickerEmojiContextSample(
                messages=[
                    _row_to_style_candidate_message(
                        r,
                        daemon_reactions=daemon_reactions,
                        sticker_meta_map=sticker_meta_map,
                    )
                    for r in ctx_rows
                ]
            )

        sticker_items: list[StickerContextItem] = []
        for sid, rows in ranked_stickers:
            fb_set_name, fb_emoji, fb_animated = sticker_meta_map.get(sid, (None, None, False))
            resolved_set_name: str | None = None
            resolved_emoji: str | None = None
            resolved_animated: bool | None = None
            for row in reversed(rows):
                r_emoji, _, r_set_name, r_animated = _parse_sticker_meta_fields(
                    row["media_meta_json"]
                )
                if resolved_set_name is None and r_set_name is not None:
                    resolved_set_name = r_set_name
                if resolved_emoji is None and r_emoji is not None:
                    resolved_emoji = r_emoji
                if resolved_animated is None and r_animated is not None:
                    resolved_animated = r_animated
            if resolved_set_name is None:
                resolved_set_name = fb_set_name
            if resolved_emoji is None:
                resolved_emoji = fb_emoji
            if resolved_animated is None:
                resolved_animated = fb_animated

            latest_row = rows[-1]
            sample_rows = list(reversed(rows[-validated_samples:]))
            sticker_items.append(
                StickerContextItem(
                    sticker_id=sid,
                    sticker_set_name=resolved_set_name,
                    sticker_emoji=resolved_emoji,
                    animated=bool(resolved_animated),
                    owner_send_count=len(rows),
                    sample_msg_id=int(latest_row["msg_id"]),
                    samples=[_build_sample(r) for r in sample_rows],
                )
            )

        emoji_items: list[EmojiContextItem] = []
        for emoji, rows in ranked_emojis:
            sample_rows = list(reversed(rows[-validated_samples:]))
            emoji_items.append(
                EmojiContextItem(
                    emoji=emoji,
                    owner_send_count=len(rows),
                    samples=[_build_sample(r) for r in sample_rows],
                )
            )

        reaction_items: list[ReactionContextItem] = []
        for emoji, rows in ranked_reactions:
            sample_rows = list(reversed(rows[-validated_samples:]))
            reaction_items.append(
                ReactionContextItem(
                    emoji=emoji,
                    owner_reaction_count=len(rows),
                    samples=[_build_sample(r) for r in sample_rows],
                )
            )

        return StickerEmojiContextResponse(
            chat_id=target_chat_id,
            sample_size_sticker_msgs=sample_size_sticker_msgs,
            sample_size_reaction_msgs=sample_size_reaction_msgs,
            latest_owner_msg_id=latest_owner_msg_id,
            stickers=sticker_items,
            emojis=emoji_items,
            reactions=reaction_items,
        )

    async def get_pacing_history(
        self,
        *,
        chat_ids: Sequence[int] | None = None,
        since: int | None = None,
        until: int | None = None,
        max_chats: int = _PACING_DEFAULT_MAX_CHATS,
        max_messages_per_chat: int = _PACING_DEFAULT_MAX_MESSAGES_PER_CHAT,
        max_total_messages: int = _PACING_DEFAULT_MAX_TOTAL_MESSAGES,
        authorized_chat_ids: Collection[int] | None = None,
    ) -> PacingHistoryResponse:
        """Return bounded, privacy-safe chronological timing history for pacing calibration (Cadence Protocol v1.4 §4.2, §5)."""
        conn = self.connection

        validated_since: int | None = None
        if since is not None:
            validated_since = _validate_int(since, "since")
            if validated_since < 0:
                raise ValueError("since must be >= 0")

        validated_until: int | None = None
        if until is not None:
            validated_until = _validate_int(until, "until")
            if validated_until < 0:
                raise ValueError("until must be >= 0")

        if (
            validated_since is not None
            and validated_until is not None
            and validated_until < validated_since
        ):
            raise ValueError("until must be >= since")

        validated_max_chats = _validate_int(max_chats, "max_chats")
        if validated_max_chats < 1 or validated_max_chats > _PACING_MAX_CHATS:
            raise ValueError(f"max_chats must be between 1 and {_PACING_MAX_CHATS}")

        validated_max_per_chat = _validate_int(max_messages_per_chat, "max_messages_per_chat")
        if validated_max_per_chat < 1 or validated_max_per_chat > _PACING_MAX_MESSAGES_PER_CHAT:
            raise ValueError(
                f"max_messages_per_chat must be between 1 and {_PACING_MAX_MESSAGES_PER_CHAT}"
            )

        validated_max_total = _validate_int(max_total_messages, "max_total_messages")
        if validated_max_total < 1 or validated_max_total > _PACING_MAX_TOTAL_MESSAGES:
            raise ValueError(
                f"max_total_messages must be between 1 and {_PACING_MAX_TOTAL_MESSAGES}"
            )

        auth_set: frozenset[int] | None = (
            frozenset(authorized_chat_ids) if authorized_chat_ids is not None else None
        )

        requested_visible_ids: list[int] | None = None
        if chat_ids is not None:
            if len(chat_ids) > _PACING_MAX_CHATS:
                raise ValueError(f"chat_ids length must be <= {_PACING_MAX_CHATS}")
            requested_visible_ids = []
            seen_ids: set[int] = set()
            for raw_id in chat_ids:
                cid = _validate_int(raw_id, "chat_ids[]")
                if cid <= 0:
                    raise ValueError("chat_ids entries must be positive integers")
                if cid in seen_ids:
                    continue
                seen_ids.add(cid)
                # Cadence Protocol v1.4 §4.2: enforce visibility fuses without existence oracle.
                if not is_chat_visible(
                    cid,
                    owner_user_id=self.owner_user_id,
                    denylisted_chat_ids=self.denylisted_chat_ids,
                    allowed_chat_ids=self.allowed_chat_ids,
                ):
                    continue
                if auth_set is not None and cid not in auth_set:
                    continue
                requested_visible_ids.append(cid)
            if not requested_visible_ids:
                return PacingHistoryResponse(
                    since=validated_since,
                    until=validated_until,
                    truncated=False,
                    chats=[],
                )

        window_clauses: list[str] = ["m.deleted_at IS NULL"]
        window_params: list[Any] = []
        if validated_since is not None:
            window_clauses.append("m.timestamp >= ?")
            window_params.append(validated_since)
        if validated_until is not None:
            window_clauses.append("m.timestamp <= ?")
            window_params.append(validated_until)
        window_sql = " AND ".join(window_clauses)

        chats_truncated = False
        selected_chats: list[tuple[int, str]] = []

        if requested_visible_ids is not None:
            placeholders = ", ".join("?" for _ in requested_visible_ids)
            async with conn.execute(
                f"SELECT chat_id, display_name FROM contacts WHERE chat_id IN ({placeholders})",
                requested_visible_ids,
            ) as cur:
                contact_rows = await cur.fetchall()
            contact_by_id = {int(r["chat_id"]): str(r["display_name"]) for r in contact_rows}
            matched_chats = [
                (cid, contact_by_id[cid])
                for cid in requested_visible_ids
                if cid in contact_by_id
            ]
            chats_truncated = len(matched_chats) > validated_max_chats
            selected_chats = matched_chats[:validated_max_chats]
        else:
            vis_sql, vis_params = _visibility_sql_clause(
                "c.chat_id",
                self.owner_user_id,
                self.denylisted_chat_ids,
                self.allowed_chat_ids,
            )
            select_clauses = [vis_sql, window_sql]
            select_params: list[Any] = [*vis_params, *window_params]
            if auth_set is not None:
                if not auth_set:
                    return PacingHistoryResponse(
                        since=validated_since,
                        until=validated_until,
                        truncated=False,
                        chats=[],
                    )
                auth_sorted = sorted(auth_set)
                auth_placeholders = ", ".join("?" for _ in auth_sorted)
                select_clauses.append(f"c.chat_id IN ({auth_placeholders})")
                select_params.extend(auth_sorted)

            async with conn.execute(
                f"""
                SELECT c.chat_id, c.display_name, MAX(m.timestamp) AS last_ts
                FROM contacts c
                JOIN messages m ON m.chat_id = c.chat_id
                WHERE {' AND '.join(select_clauses)}
                GROUP BY c.chat_id, c.display_name
                ORDER BY last_ts DESC, c.chat_id ASC
                LIMIT ?
                """,
                [*select_params, validated_max_chats + 1],
            ) as cur:
                chat_rows = await cur.fetchall()
            chats_truncated = len(chat_rows) > validated_max_chats
            selected_chats = [
                (int(r["chat_id"]), str(r["display_name"]))
                for r in chat_rows[:validated_max_chats]
            ]

        if not selected_chats:
            return PacingHistoryResponse(
                since=validated_since,
                until=validated_until,
                truncated=chats_truncated,
                chats=[],
            )

        selected_ids = [cid for cid, _ in selected_chats]
        daemon_sent_by_chat: dict[int, set[int]] = {}
        id_placeholders = ", ".join("?" for _ in selected_ids)
        # Cadence Protocol v1.4 §4.2: normalize legacy outgoing origin='unknown'/blank rows
        # present in outbound_jobs.sent_msg_ids_json to 'daemon' (matching get_style_profile).
        async with conn.execute(
            f"""
            SELECT chat_id, sent_msg_ids_json
            FROM outbound_jobs
            WHERE chat_id IN ({id_placeholders}) AND sent_msg_ids_json != '[]'
            """,
            selected_ids,
        ) as cur:
            job_rows = await cur.fetchall()
        for job_row in job_rows:
            try:
                parsed_ids = json.loads(job_row["sent_msg_ids_json"])
            except (TypeError, json.JSONDecodeError):
                continue
            if isinstance(parsed_ids, list):
                cid_bucket = daemon_sent_by_chat.setdefault(int(job_row["chat_id"]), set())
                for mid in parsed_ids:
                    if isinstance(mid, int) and not isinstance(mid, bool):
                        cid_bucket.add(mid)

        # Cadence Protocol v1.4 §4.2: balanced multi-chat budgeting under max_total_messages.
        effective_per_chat = min(
            validated_max_per_chat,
            max(1, validated_max_total // len(selected_chats)),
        )
        remaining_total = validated_max_total

        plain_window_clauses: list[str] = ["chat_id = ?", "deleted_at IS NULL"]
        if validated_since is not None:
            plain_window_clauses.append("timestamp >= ?")
        if validated_until is not None:
            plain_window_clauses.append("timestamp <= ?")
        plain_window_sql = " AND ".join(plain_window_clauses)

        chat_results: list[PacingHistoryChat] = []
        for cid, display_name in selected_chats:
            chat_params: list[Any] = [cid, *window_params]
            async with conn.execute(
                f"SELECT COUNT(*) AS cnt FROM messages WHERE {plain_window_sql}",
                chat_params,
            ) as cur:
                cnt_row = await cur.fetchone()
            total_in_window = int(cnt_row["cnt"]) if cnt_row is not None else 0

            chat_budget = min(effective_per_chat, remaining_total)
            if total_in_window > 0 and chat_budget > 0:
                async with conn.execute(
                    f"""
                    SELECT msg_id, is_outgoing, origin, text, timestamp, media_type, media_meta_json
                    FROM messages
                    WHERE {plain_window_sql}
                    ORDER BY timestamp DESC, msg_id DESC
                    LIMIT ?
                    """,
                    [*chat_params, chat_budget],
                ) as cur:
                    rows_desc = await cur.fetchall()
                rows_asc = list(reversed(rows_desc))
            else:
                rows_asc = []

            daemon_ids = daemon_sent_by_chat.get(cid, ())
            messages: list[PacingHistoryMessage] = []
            for row in rows_asc:
                msg_id = int(row["msg_id"])
                is_outgoing = bool(row["is_outgoing"])
                raw_origin = row["origin"]
                if (
                    is_outgoing
                    and (raw_origin is None or raw_origin == "" or raw_origin == "unknown")
                    and msg_id in daemon_ids
                ):
                    normalized_origin: MessageOrigin = "daemon"
                elif raw_origin in ("peer", "human", "daemon", "unknown"):
                    normalized_origin = raw_origin
                else:
                    normalized_origin = "unknown"

                text = row["text"]
                if isinstance(text, str) and text:
                    char_len = len(text)
                    ends_with_question = text.rstrip().endswith(("?", "？"))
                else:
                    char_len = 0
                    ends_with_question = False

                raw_media_type = row["media_type"]
                normalized_media_type = (
                    raw_media_type.strip()
                    if isinstance(raw_media_type, str) and raw_media_type.strip()
                    else None
                )
                media_duration_sec = (
                    _parse_media_duration_sec(row["media_meta_json"])
                    if normalized_media_type is not None
                    else None
                )

                messages.append(
                    PacingHistoryMessage(
                        msg_id=msg_id,
                        is_outgoing=is_outgoing,
                        origin=normalized_origin,
                        timestamp=int(row["timestamp"]),
                        char_len=char_len,
                        ends_with_question=ends_with_question,
                        media_type=normalized_media_type,
                        media_duration_sec=media_duration_sec,
                    )
                )

            remaining_total -= len(messages)
            chat_truncated = total_in_window > len(messages)
            chat_results.append(
                PacingHistoryChat(
                    chat_id=cid,
                    display_name=display_name,
                    total_messages_in_window=total_in_window,
                    truncated=chat_truncated,
                    messages=messages,
                )
            )

        any_truncated = chats_truncated or any(c.truncated for c in chat_results)
        return PacingHistoryResponse(
            since=validated_since,
            until=validated_until,
            truncated=any_truncated,
            chats=chat_results,
        )
