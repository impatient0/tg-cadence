---
description: Defines the strict boundary between tg-cadence and external LLM agents, establishes the SQLite WAL + FTS5 schema, replaces workflow policy enums with contact tags plus a write-capability firewall, and hardcodes MTProto safety filters.
---

# ADR 0002: Domain Boundary, Contact Capability Model, and Local SQLite Mirror

## Status

Accepted (`StyleProfile` turn sampling refined by [ADR 0005](0005-cross-repo-delay-boundary-and-style-stratification.md) and [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.7`–`v1.8`; mutable per-contact policy columns in §3–4 superseded by [ADR 0006](0006-mechanical-transport-and-static-visibility-fuses.md); internal `stickers` / `sticker_sets` mirror tables and `MediaMetadata` sticker attributes added in [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.8`).

## Context

`tg-cadence` enables autonomous agents (such as multi-chat orchestrators and isolated per-dialog DM runners backed by external memory) to observe and participate in personal and business Telegram DMs via MTProto (`telethon`) in a way indistinguishable from a human user.
An earlier draft bundled agent-orchestration concerns—a second Telegram Control Bot (`aiogram`), scheduled Digest Sweepers, urgent-triage LLM classifiers, rolling `dossier_text` LLM summarizers, `agent_actions` / `digest_watermarks` tables, and rigid workflow policy enums (`AUTO_REPLY`, `DRAFT_ONLY`, `OBSERVE_ONLY`, `IGNORE`)—directly inside the MTProto daemon.
In addition, Telethon's `is_private` dialog filter includes Telegram official OTP/service notifications (`777000`, `42777`), `Saved Messages` (`me.id`), and bots, creating a severe credential-exfiltration hazard if ingested blindly.

## Decision

### 1. Strict Transport & State Boundary (Zero Embedded LLM or Bot API)

`tg-cadence` is strictly a single-process Python 3.12+ (`asyncio`) MTProto mirror, SQLite store, humanized outbound scheduler, MCP server, and optional incoming-burst webhook emitter:
- **Zero LLM calls inside `tg-cadence`:**
  Cognitive tasks—persona, urgency triage, cross-chat reasoning, contact profile synthesis, and memory—belong exclusively to the external agent layer (e.g., an external orchestrator and long-term memory service).
- **Zero second Telegram Bot inside `tg-cadence`:**
  Owner control, approvals, escalations, and periodic digests run over an external owner control channel and scheduler using read-only or admin MCP queries (`get_inbox_status(since=...)`).
- **Tier-1 conversation history lives in `tg-cadence`:**
  Per-dialog agents assemble their recent sliding conversation window directly from `read_chat` (so messages sent manually from the owner's phone with `origin = 'human'` are always reflected) and use `search_chat_history` (SQLite FTS5) for exact verbatim recall across long threads.

### 2. Immutable System & OTP Denylist

At both the Telethon ingestion boundary and every SQLite/MCP query boundary, `tg-cadence` hardcodes an immutable blocklist that never ingests, indexes, previews, or exposes:
- Telegram service and login-code accounts (`777000`, `42777`).
- `Saved Messages` (`chat_id == me.id`).
- Telegram bot accounts (`entity.bot == True`), unless a specific bot `chat_id` is explicitly added to `ALLOWED_BOT_IDS` in daemon configuration for controlled testing.

### 3. Contact Tags + Orthogonal Capability Flags

Instead of workflow-named policy tiers, each contact record carries open-ended routing metadata for agents alongside deterministic Python safety flags:
- `tags`:
  JSON array of strings (e.g., `["client", "vip"]`, `["colleague"]`, `["friend"]`, `["family"]`) returned in MCP responses and webhook payloads so external orchestrators route personas, calendar visibility, and external memory scopes.
- `external_peer_id`:
  Optional string linking a Telegram `chat_id` to a canonical cross-platform identity (such as an external memory peer ID).
- `ignored` (`0 | 1`, default `0`):
  When `1`, `tg-cadence` suppresses inbox listing, webhooks, and outbound writes for that `chat_id`.
- `allow_write` (`0 | 1`, seeded from configurable `DEFAULT_ALLOW_WRITE`, default `0`):
  Hard Python firewall gating all outbound write tools (`send_message`, `send_reaction`, `edit_message`, `delete_message`, and `mark_as_read`);
  when `0`, write tools immediately fail regardless of prompt or token.
- `autonomy_paused` (`0 | 1`, default `0`) + `autonomy_paused_reason`:
  Circuit-breaker flipped when a per-dialog agent calls `pause_autonomy` to escalate an ambiguous or sensitive turn;
  blocks autonomous writes and burst webhooks until cleared by owner admin action or settled manual owner reply (`origin = 'human'`).
- `typing_patience` (`REAL`, nullable `0.0..1.0`, default `NULL`):
  Optional per-contact override for the daemon's `DEFAULT_TYPING_PATIENCE` (`0.85`), governing how likely `tg-cadence` is to wait on peer typing indicators and yield or abort outbound jobs on mid-flight peer messages in this chat ([ADR 0004](0004-humanizer-cadence-and-debounced-webhooks.md)).

### 4. Canonical SQLite Schema (WAL + FTS5)

`tg-cadence` initializes SQLite with `PRAGMA journal_mode=WAL;`, `PRAGMA busy_timeout=5000;`, and `PRAGMA foreign_keys=ON;`:

```sql
CREATE TABLE contacts (
    chat_id                INTEGER PRIMARY KEY,
    username               TEXT,
    display_name           TEXT NOT NULL,
    tags_json              TEXT NOT NULL DEFAULT '[]',
    external_peer_id       TEXT,
    ignored                INTEGER NOT NULL DEFAULT 0 CHECK (ignored IN (0, 1)),
    allow_write            INTEGER NOT NULL DEFAULT 0 CHECK (allow_write IN (0, 1)),
    autonomy_paused        INTEGER NOT NULL DEFAULT 0 CHECK (autonomy_paused IN (0, 1)),
    autonomy_paused_reason TEXT,
    typing_patience        REAL CHECK (typing_patience IS NULL OR (typing_patience >= 0.0 AND typing_patience <= 1.0)),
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

CREATE INDEX idx_messages_chat_msgid ON messages (chat_id, msg_id DESC);
CREATE INDEX idx_messages_chat_ts ON messages (chat_id, timestamp DESC);
CREATE INDEX idx_messages_ts ON messages (timestamp DESC);

CREATE VIRTUAL TABLE messages_fts USING fts5(
    text,
    chat_id UNINDEXED,
    msg_id UNINDEXED,
    content='messages',
    content_rowid='rowid_pk',
    tokenize='trigram'
);

CREATE TABLE outbound_jobs (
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

CREATE INDEX idx_outbound_jobs_chat_status ON outbound_jobs (chat_id, status, created_at DESC);
```

Triggers keep `messages_fts` synchronized on `INSERT`, `UPDATE`, and `DELETE` against `messages`, using SQLite's built-in `trigram` tokenizer so substring and inflected queries work uniformly across Cyrillic and Latin scripts (falling back to `LIKE` for queries shorter than 3 characters).
Existing databases created before `messages.edited_at`, `messages.reactions_json`, or `messages.deleted_at` were introduced migrate additively on connect via `ALTER TABLE messages ADD COLUMN ...`.
`edited_at` is populated from Telegram's `edit_date` and surfaced on `MessageRecord` in `read_chat`;
`reactions_json` stores a JSON array of `{"emoji": str, "count": int, "chosen": bool}` entries mirrored from `UpdateMessageReactions` and message ingestion (with `chosen` reflecting whether the owner placed that reaction);
`deleted_at` records soft-deletion timestamps from inbound `events.MessageDeleted` or daemon `delete_message` calls, keeping rows visible with `deleted_at` in `read_chat` while excluding soft-deleted rows (`deleted_at IS NULL`) from `search_chat_history`.
`outbound_jobs.job_type` is validated by Pydantic (`OutboundJobType`) rather than a closed SQL `CHECK` constraint, paired with `payload_json`, so humanized actions (reactions, self-edits, self-deletes, stickers, staged attachments, and voice notes) require zero SQLite table rebuilds.
Daemon-sent messages are stamped `origin = 'daemon'` (and recorded in `outbound_jobs.sent_msg_ids_json`), live manual phone replies are stamped `origin = 'human'`, and historical backfills retain `origin = 'unknown'`, allowing per-dialog style grounding (`StyleProfile`) to sample authentic owner messages strictly within `chat_id` over a recency-bounded window (`STYLE_LOOKBACK_DAYS = 180`, dormant fallback capped at `365` days max, permanently excluding `origin = 'daemon'`, `outbound_jobs.sent_msg_ids_json`, and daemon-sent reaction jobs) into recency-weighted asymmetrical `(peer_prompt <= 80 chars, owner_bubbles)` micro-pairs plus deterministic qualitative descriptors (burstiness, bubble length, casing, trailing-period habit, emoji frequency + `top_emojis`, sticker frequency, and owner reaction frequency + `top_reactions` from `reactions_json` where `chosen == true`).

### 5. Unread Accuracy, Historical Backfill, and Media Metadata

- **Server-truth unread state:**
  Unread status is computed as `is_outgoing == 0 AND msg_id > contacts.read_inbox_max_id AND deleted_at IS NULL`, where `read_inbox_max_id` is seeded from Telethon `get_dialogs` on startup and updated live from `UpdateReadHistoryInbox` events and daemon `send_read_acknowledge` calls.
- **Hybrid non-intrusive backfill (zero read receipts):**
  1. Startup sync fetches the top `STARTUP_SYNC_DIALOGS` (default `50`) private dialogs and their latest `STARTUP_SYNC_MESSAGES` (default `30`) messages into SQLite without calling `send_read_acknowledge`.
  2. Lazy backfill inside `read_chat` transparently calls `client.get_messages` whenever a cursor query reaches past locally stored history for that `chat_id` and caches fetched rows into SQLite + FTS5.
  3. An explicit CLI command (`tg-cadence backfill <chat_id> --limit <N>`) deep-indexes older long-running threads into FTS5 with polite RPC pacing.
- **Metadata-first media with on-demand raw byte retrieval:**
  Non-text messages store caption text in `text`, media kind (`voice`, `photo`, `video_note`, `document`, `sticker`, etc.) in `media_type`, and structured attributes (`duration_sec`, `file_name`, `mime_type`, `sticker_emoji`, `size_bytes`) in `media_meta_json`, formatted cleanly in `read_chat` (e.g., `[voice, 14s]`) without downloading binary blobs on ingest or running local Whisper/VLM models inside `tg-cadence`.
  When an external agent needs media bytes, `TelegramAdapter.download_message_media` (backing both HTTP `/media/...` routes and the `get_message_media` MCP tool in [ADR 0003](0003-dual-mcp-surfaces-and-hmac-tokens.md)) fetches the attachment (or largest JPEG preview when `thumb_only=true`) strictly on demand via `get_messages(chat_id, ids=msg_id)` and `download_media` without ever calling `send_read_acknowledge`.
  Every download fails closed on the immutable denylist (`denylisted_chat`), missing or soft-deleted SQLite rows (`message_not_found`, `message_deleted`), non-media or non-downloadable attachments such as polls, contacts, and locations (`no_media`, `media_type_unsupported`), missing remote Telegram media (`media_unavailable`), and hard pre-download and post-download size ceilings (`MEDIA_MAX_BYTES` default `20 MiB` globally, `MEDIA_MCP_MAX_BYTES` default `4 MiB` for inline base64 MCP blocks -> `media_too_large`).
  Live MTProto downloads are bounded by `MEDIA_DOWNLOAD_CONCURRENCY` (default `2`) and cached short-lived on disk (`MEDIA_CACHE_DIR` default `<db_path.parent>/media_cache`, directory `0o700`, files `0o600`, `MEDIA_CACHE_TTL_SEC` default `900s`, `MEDIA_CACHE_MAX_BYTES` default `100 MiB`, evicted oldest-first and on message deletion, while still re-checking `deleted_at IS NULL` and caller `max_bytes` on every cache hit).

## Rejected Alternatives

- **In-daemon Control Bot, Digest Sweeper, `agent_actions`, `digest_watermarks`, and `dossier_text` auto-summarizer:**
  Rejected because they duplicate the external orchestrator and memory layer while introducing LLM credentials and UI state into a transport daemon.
- **4-tier `policy_tier` enum (`AUTO_REPLY`, `DRAFT_ONLY`, `OBSERVE_ONLY`, `IGNORE`):**
  Rejected in favor of `tags` + `allow_write` + `ignored` + `autonomy_paused`, which separates hard write safety from flexible agent-layer routing.
- **Forward-only SQLite capture (no backfill) or row-level `is_read_by_owner` flag:**
  Rejected because forward-only capture leaves existing client threads empty on Day 1, and row-level read flags drift if the owner reads chats on a phone while the daemon restarts.
- **Embedded Whisper transcription or automatic media downloading on ingest:**
  Rejected to keep `tg-cadence` lightweight, zero-LLM, and CPU-minimal;
  media bytes are retrieved strictly on demand via `/media/...` and `get_message_media` when requested by external multimodal agents.

## Consequences

`tg-cadence` remains deterministic, fast to test with pure `pytest` fixtures, safe against Telegram OTP leakage, and compatible with both multi-chat orchestrators and isolated per-dialog runners.
