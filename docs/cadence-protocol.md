---
description: Canonical Cadence Protocol v1 wire specification between Envoy and messenger transport connectors.
---

# Cadence Protocol Specification (`v1`)

> [!IMPORTANT] **Canonical Authority:**
> Envoy owns this specification;
> messenger transport servers (with `tg-cadence` as the `v1` reference implementation) implement it.
> Copies vendored into connector repositories should mirror Envoy's copy verbatim and track the source commit via the header comment below.

<!-- cadence-protocol-version: 1.11 -->
<!-- canonical-source: envoy -->
<!-- synced-from: envoy@384b863 -->

## 1. Overview & Roles

The **Cadence Protocol** defines the wire contract between **Envoy** (the LLM runtime, policy engine, per-chat contact-settings/pause store, unified probabilistic `focus` pacing engine, memory synchronizer, and mission runner) and a **Cadence-compatible messenger transport connector** (such as `tg-cadence`).

- **Connector responsibilities:**
  own the native messenger session/protocol, mirror visible private 1-to-1 conversation history, enforce immutable system denylists plus static config-only visibility and write fuses (`DENYLISTED_CHAT_IDS`, optional `ALLOWED_CHAT_IDS`, `READ_ONLY_MODE`), enforce daemon-only mutation and a short mechanical real-time human-takeover write-collision fuse (`~5s` default in `v1.6`), enforce the global single-focus viewport lock (`len(open_chats) <= 1`), emit immediate V2-signed raw inbound webhooks (`peer_message`, `peer_typing`, `human_takeover`, `daemon_activity`) without suppressing `peer_message` or `peer_typing` during takeover cooldowns, execute low-level motor cadence (sticky typing, inter-bubble pauses, `1.0s` motor-commit inertia, mid-typing peer-collision aborts, reactive `0.1–0.3s` live-viewport read acks, and Envoy-parameterized post-action viewport hold / offline teardown), support explicit control-surface `origin = "human"` manual sends, and serve authenticated Streamable HTTP MCP and binary media endpoints.
- **Envoy responsibilities:**
  own all mutable per-chat settings (`tags`, `mode_override`, `external_peer_id`, `typing_patience`), `autonomy_paused` circuit-breaker state, and 3-tier behavioral takeover blackout windows (`takeover_cooldown.*`), receive signed raw webhooks (short-circuiting `ignore`, `observe_only`, and paused chats at ingress while optionally tracking observability-only `peer_typing` and `daemon_activity` state), mint scoped `"ro"` / `"rw"` single-chat tokens via `/mcp` `mint_dialog_token`, own typing-aware burst settling, continuous probabilistic `focus` attention/presence scheduling, and universal content-aware ingestion delays (`v1.11`), resolve 3-tier behavioral policies, run per-dialog LLM turns over isolated single-chat MCP sessions, process media metadata-first, synchronize long-term memory, and orchestrate owner escalations, brief manual Dashboard takeovers, and missions.
- **Zero shared signing secret:**
  Envoy never holds the connector's token-signing secret;
  it uses static scoped Bearer tokens for `/mcp` (`mode: "control"` for token minting, cross-chat job cancellation, and explicit `origin = "human"` manual sends) and `/mcp/ro` (`mode: "ro"` for inbox polling with optional rolling volume sums, passive history sync, cold-start `StyleProfile` lookup, sticker/emoji/reaction pragmatics context lookup, sticker thumbnail previews, and privacy-safe pacing-history sampling), plus short-lived single-chat Bearer tokens minted via `mint_dialog_token`.

---

## 2. Transport Surfaces & Authentication

A `v1` connector exposes five HTTP surfaces on its private internal base URL (for example, `http://127.0.0.1:8765`), all authenticated with `Authorization: Bearer <token>`:

| Surface | Transport | Required Token Scope | Purpose |
| :--- | :--- | :--- | :--- |
| `POST /mcp` | MCP Streamable HTTP | `mode: "control"` (multi-chat) | Orchestrator control surface; Envoy calls `mint_dialog_token`, `cancel_outbound_jobs`, and `send_human_message` only. |
| `POST /mcp/ro` | MCP Streamable HTTP | `mode: "ro"` (multi-chat) | Read-only inbox polling, passive history sync, cold-start `StyleProfile` lookup, sticker/emoji/reaction pragmatics context lookup, and privacy-safe pacing-history sampling. |
| `POST /mcp/dialog` | MCP Streamable HTTP | Single-chat token (`chats: [<chat_id>]`, `mode` in `{"ro", "rw"}`) | Isolated per-dialog runtime; **zero** tools accept a `chat_id` parameter. |
| `GET /media/dialog/{msg_id}` | HTTP GET (binary stream) | Single-chat token (`chats: [<chat_id>]`) | On-demand attachment or thumbnail download (`?thumb_only=true`). |
| `GET /media/sticker/{sticker_id}` | HTTP GET (binary stream) | Multi-chat `mode: "ro"` or `mode: "control"` token | (`v1.8`) Read-only sticker image or static preview thumbnail download (`?thumb_only=true`) keyed by opaque stable `sticker_id`. |

### Auth & Isolation Invariants

1. **Missing, malformed, or expired Bearer token:**
   return HTTP `401 Unauthorized` with `{"error": "...", "detail": "..."}`.
2. **Scope violation** (wrong `mode`, multi-chat or wildcard token sent to `/mcp/dialog` or `/media/dialog/{msg_id}`, denylisted `chat_id`, or `chat_id` outside configured `ALLOWED_CHAT_IDS`):
   return HTTP `403 Forbidden`.
3. **Mechanical write enforcement:**
   every daemon outbound write tool (`send_message`, `send_reaction`, `send_sticker`, `edit_message`, `delete_message`, `mark_as_read`) MUST require **all** of:
   token `mode in {"rw", "control"}`, `!READ_ONLY_MODE`, chat visibility (non-denylisted and within `ALLOWED_CHAT_IDS` when configured), contact row present in mirror, and `!human_active_in_chat_recently`.
   The explicit control-surface `send_human_message` tool (`v1.5`) MUST require token `mode == "control"`, `!READ_ONLY_MODE`, chat visibility (non-denylisted and within `ALLOWED_CHAT_IDS` when configured), and contact row present in mirror, and MUST NOT block on `human_active_in_chat_recently` because the call represents direct owner intent.
4. **Zero implicit read receipts:**
   reading messages (`get_inbox_status`, `read_chat`, `search_chat_history`, `get_pacing_history`) MUST NOT send read acknowledgements to the remote messenger;
   only explicit `mark_as_read`, write tools with `mark_read: true`, or reactive live-viewport acks while `in_chat` is open under an active Envoy hold may mark messages read.
5. **Daemon-only mutation firewall:**
   `edit_message` and `delete_message` MUST reject messages with `origin != "daemon"` or older than the connector's mutation recency window.

---

## 3. Inbound Raw Webhook Events

Connectors deliver immediate, un-debounced peer and takeover events to Envoy's webhook receiver (`v1` path: `POST /webhooks/tg-cadence`) with `Content-Type: application/json`;
Envoy owns all burst settling, ingress policy filtering, and pickup timing.

### V2 Signature Headers

| Header | Format | Verification Rule |
| :--- | :--- | :--- |
| `X-Webhook-Timestamp` | ASCII Unix epoch seconds (digits only) | Reject if `abs(now_sec - timestamp) > replay_window_sec` (default `300s`). |
| `X-Webhook-Signature-V2` | 64-char lowercase hex | Constant-time compare against `HMAC-SHA256(secret, "<timestamp>." || raw_body_bytes)`. |

### Acknowledgement Contract

- Envoy verifies the signature against raw body bytes, short-circuits `ignore`, `observe_only`, and paused chats immediately (or enqueues/applies active events asynchronously), and returns **`202 Accepted`** immediately (well within the connector's `10s` timeout):
  `{"status": "accepted", "chat_id": 1001}`.
- Invalid or expired signatures return `401 Unauthorized`;
  unconfigured webhook secret returns `503 Service Unavailable`;
  malformed JSON, unknown `event`, or invalid required fields return `400 Bad Request`.

### Pre-Flight Connector Suppression

Before emitting `peer_message`, `peer_typing`, `human_takeover`, or `daemon_activity`, the connector MUST suppress events strictly for denylisted chats (immutable denylist plus `DENYLISTED_CHAT_IDS`) or chats outside `ALLOWED_CHAT_IDS` (when configured).
In `v1.6`, the connector MUST NOT suppress `peer_message` or `peer_typing` on `human_active_in_chat_recently`:
Envoy owns behavioral takeover blackout clamping, so delivering peer events during takeover keeps Envoy's Live Monitor current and allows Envoy to schedule post-blackout wakes.
`human_takeover` is coalesced/throttled per chat so rapid manual owner replies or draft keystrokes do not cause webhook storms, and `daemon_activity` is emitted best-effort on state transitions without blocking motor execution.

### 3.1 `peer_message` Event

Emitted immediately on every incoming non-suppressed peer message or gated on-screen peer edit (`origin == "peer"`).
To keep raw transport events policy-free and credential-free, `peer_message` omits `style_profile`, per-chat policy fields (`tags`, `external_peer_id`, `allow_write`, `typing_patience`), and `/mcp/dialog` tokens;
Envoy resolves contact policy locally and mints scoped `/mcp/dialog` tokens via `/mcp` `mint_dialog_token` only for active turns.

- **Required fields:**
  `event` (`"peer_message"`), `chat_id` (positive integer), `display_name` (string), `unread_count` (integer `>= 0`), `message` (object with `msg_id`, `text`, `reply_to_msg_id`, `media_type`, `media_meta`, ISO-8601 UTC `timestamp`, `edited`, `previous_text`).
- **Optional / nullable fields:**
  `username`, `aborted_draft`, `daemon_in_chat` (default `false`), `last_daemon_in_chat_at` (Unix epoch seconds).

```json
{
  "event": "peer_message",
  "chat_id": 1001,
  "display_name": "Alex",
  "username": "alex_dev",
  "unread_count": 2,
  "daemon_in_chat": false,
  "last_daemon_in_chat_at": 1795975100,
  "message": {
    "msg_id": 402,
    "text": null,
    "reply_to_msg_id": null,
    "media_type": "voice",
    "media_meta": {
      "duration_sec": 12.4,
      "file_name": null,
      "mime_type": "audio/ogg",
      "sticker_emoji": null,
      "size_bytes": 41200
    },
    "timestamp": "2026-11-29T18:10:05Z",
    "edited": false,
    "previous_text": null
  },
  "aborted_draft": null
}
```

### 3.2 `peer_typing` Event

Edge-triggered and throttled typing signal emitted when a non-suppressed peer starts typing, refreshed at most once every `~4s` while typing continues, and cleared immediately on typing-cancel updates (`typing: false`, `expires_in_sec: 0`).

- **Required fields:**
  `event` (`"peer_typing"`), `chat_id` (positive integer), `typing` (boolean), `expires_in_sec` (non-negative finite float; `0.0` when `typing == false`, typically `6.0` when `typing == true`).

```json
{
  "event": "peer_typing",
  "chat_id": 1001,
  "typing": true,
  "expires_in_sec": 6.0
}
```

### 3.3 `human_takeover` Event

Coalesced push emitted when manual owner activity (non-daemon outgoing message, non-daemon read receipt, or in `v1.6` a non-empty MTProto `UpdateDraftMessage`) triggers human takeover in `chat_id`, allowing Envoy to immediately zero `focus`, cancel pending burst-settling, pre-takeover `incoming_burst` wakes, and in-flight pre-commit turns, activate Envoy's 3-tier behavioral blackout window, and clear `autonomy_paused` strictly on `"outgoing_message"` without waiting for a write failure.
Empty/cleared draft updates MUST NOT emit `trigger_reason: "draft"`.

- **Required fields:**
  `event` (`"human_takeover"`), `chat_id` (positive integer), `trigger_reason` (string: `"outgoing_message"`, `"read_receipt"`, or `"draft"` in `v1.6`), `last_human_activity_at` (Unix epoch seconds).
- **Optional / nullable fields (`v1.6`):**
  `human_takeover_until` (Unix epoch seconds when the connector's short mechanical write-collision fuse expires, e.g., `last_human_activity_at + 5`, or `null`).

```json
{
  "event": "human_takeover",
  "chat_id": 1001,
  "trigger_reason": "outgoing_message",
  "last_human_activity_at": 1795975900,
  "human_takeover_until": 1795975905
}
```

### 3.4 `daemon_activity` Event (`v1.5`)

Best-effort state-transition push emitted by the connector whenever a visible chat's daemon viewport, typing, motor sub-phase, active outbound job, or newly mirrored daemon/human outbound `msg_id` changes, enabling zero-poll live observability in Envoy's Dashboard without waiting on `/mcp/ro read_chat` polling.
Emission MUST be non-blocking and MUST NOT delay motor cadence;
because delivery is best-effort, Envoy reconciles authoritative connector state from `ReadChatResponse` on initial Live Monitor load or SSE reconnect.

- **Required fields:**
  `event` (`"daemon_activity"`), `chat_id` (positive integer), `daemon_in_chat` (boolean), `daemon_typing` (boolean), `motor_phase` (string enum: `"idle"`, `"reading_pause"`, `"pre_typing_delay"`, `"typing"`, `"choosing_sticker"` (`v1.10`), `"inter_bubble_pause"`, `"yielding_to_peer_typing"`, `"viewport_hold"`, `"offline_teardown"`), `timestamp` (Unix epoch seconds).
- **Optional / nullable fields:**
  `viewport_hold_remaining_sec` (non-negative finite float when `daemon_in_chat == true` under an active hold, else `null`), `last_daemon_in_chat_at` (Unix epoch seconds), `active_outbound_job` (`OutboundJobRecord | null`), `latest_msg_id` (positive integer when a message was just delivered/mirrored so Envoy can trigger incremental chat-stream fetches, else `null`).

```json
{
  "event": "daemon_activity",
  "chat_id": 1001,
  "daemon_in_chat": true,
  "daemon_typing": true,
  "motor_phase": "typing",
  "viewport_hold_remaining_sec": null,
  "last_daemon_in_chat_at": 1795975912,
  "active_outbound_job": {
    "job_id": "job_8f9a2c1d",
    "chat_id": 1001,
    "job_type": "send_message",
    "bubbles": [
      { "text": "sec, checking on my laptop", "reply_to_msg_id": null }
    ],
    "payload": null,
    "up_to_msg_id": null,
    "mark_read": true,
    "patience": 0.65,
    "status": "in_progress",
    "sent_msg_ids": [],
    "error": null,
    "created_at": 1795975910,
    "updated_at": 1795975912
  },
  "latest_msg_id": null,
  "timestamp": 1795975912
}
```

---

## 4. MCP Tool Surfaces

All MCP tool responses serialize JSON into MCP text content;
clients MUST ignore unknown JSON fields for forward compatibility.

### 4.1 Control Surface (`/mcp`)

Envoy calls only three tools on `/mcp` using its `mode: "control"` Bearer token (never exposed to any LLM):

| Tool | Arguments | Returns | Notes |
| :--- | :--- | :--- | :--- |
| `mint_dialog_token` | `chat_id` (int, req), `mode` (`"ro" \| "rw"`, opt, default `"ro"`), `ttl_sec` (int, opt) | `MintedDialogTokenResponse` | Used by Envoy to mint a scoped single-chat `/mcp/dialog` token (`"ro"` for `shadow_draft` turns, `"rw"` for `autonomous` turns and owner-approved `approve_draft`). |
| `cancel_outbound_jobs` | `chat_id` (int, req), `reason` (str, opt) | `CancelOutboundJobsResponse` | Drains queued jobs, aborts any active job, and immediately closes any open viewport hold for `chat_id` (used when Envoy pauses a chat outside an open `/mcp/dialog` session). |
| `send_human_message` | `chat_id` (int, req), `text` (str, req, non-blank), `reply_to_msg_id` (int, opt), `mark_read` (bool, opt, default `true`), `suppress_takeover_cooldown` (bool, opt, default `true`) | `SendHumanMessageResponse` | (`v1.5`) Synchronous owner-initiated manual send for brief Dashboard takeover; cancels any queued/active daemon outbound jobs for `chat_id` first, bypasses daemon motor typing/cadence and `human_active_in_chat_recently` checks, mirrors `origin = "human"` and updates `last_human_message_at`, and when `suppress_takeover_cooldown == true` avoids setting `human_active_in_chat_recently` or emitting a `human_takeover` lockout webhook; omitted from `/mcp/dialog` and `/mcp/ro`. |

#### `send_human_message` Invariants (`v1.5`)

- **Strict control-surface isolation:**
  exposed solely on `POST /mcp` (`mode: "control"`) and NEVER on `/mcp/dialog`, ensuring single-chat LLM dialog tokens can never forge `origin = "human"`.
- **Safety fuses without self-lockout:**
  rejects missing/non-positive `chat_id`, blank `text`, `READ_ONLY_MODE`, denylisted chats, chats outside `ALLOWED_CHAT_IDS`, or unknown/unmirrored contacts using standard `[<reason>]` write-policy error codes;
  does NOT reject when `human_active_in_chat_recently == true`.
- **Preemption & immediate synchronous delivery:**
  drains queued daemon jobs, aborts any active daemon outbound job, and closes any open daemon viewport hold for `chat_id` before sending the single message immediately over the native messenger transport (optionally marking unread messages read when `mark_read == true`).
- **Honest provenance without unwanted takeover lockout:**
  mirrors the sent message into `messages` with `origin = "human"` and updates factual `last_human_message_at` (so prompt attribution, Honcho 3-peer provenance, `StyleProfile`, pacing calibration, and offline pause reconciliation treat it identically to an authentic owner message);
  when `suppress_takeover_cooldown == true` (default), MUST NOT mark `human_active_in_chat_recently = true` and MUST NOT emit a `human_takeover` webhook lockout, while still emitting a `daemon_activity` webhook carrying the newly mirrored `latest_msg_id` so live monitors refresh immediately.

### 4.2 Multi-Chat Read-Only Surface (`/mcp/ro`)

Envoy uses `/mcp/ro` for passive memory sync, mission target validation, contact discovery, cold-start style grounding, and privacy-safe pacing calibration:

| Tool | Arguments | Returns | Notes |
| :--- | :--- | :--- | :--- |
| `get_inbox_status` | `limit` (int, default `20`), `cursor` (str, opt), `unread_only` (bool, default `false`), `chat_ids` (list[int], opt), `since` (int epoch sec, opt), `include_preview` (bool, default `true`), `preview_chars` (int, default `120`), `volume_window_days` (int `1..90`, opt, `v1.5`) | `InboxStatusResponse` | Cursor-paginated summary of visible private dialogs plus global owner presence; when `volume_window_days` is provided, populates `volume_chars` and `volume_min_msg_id` per dialog over `[now - window, now]`. |
| `read_chat` | `chat_id` (int, req), `limit` (int, default `30`), `before_msg_id` (int, opt), `around_msg_id` (int, opt), `after_msg_id` (int, opt) | `ReadChatResponse` | Reads ordered messages without sending read receipts. |
| `get_style_profile` | `chat_id` (int, req), `lookback_days` (int `1..365`, opt, default `180`), `max_candidates` (int `1..100`, opt, default `40`, `v1.7`), `max_prompt_gap_sec` (int `60..86400`, opt, default `1800`, `v1.7`), `max_exchange_turns` (int `1..12`, opt, default `6`, `v1.8`) | `StyleProfile \| null` | (`v1.7` / `v1.8` / `v1.9`) Returns per-dialog authentic owner `metrics`, `latest_owner_msg_id`, `top_emojis`, `top_reactions` (excluding daemon-placed reactions in `v1.9`), and gap-bounded multi-turn `candidates` snippets widened up to `max_exchange_turns` alternating turns plus `kind: "reaction"` pure reaction-only turns (`v1.9`) (retiring legacy `descriptors` and `sample_turns`) or `null` on cold start; omitted from `/mcp/dialog` and `read_chat`. |
| `get_sticker_emoji_context` | `chat_id` (int, req), `lookback_days` (int `1..365`, opt, default `180`), `max_stickers` (int `1..50`, opt, default `15`), `max_emojis` (int `1..30`, opt, default `10`), `max_reactions` (int `1..30`, opt, default `10`, `v1.9`), `samples_per_item` (int `1..10`, opt, default `3`), `context_messages_before` (int `0..10`, opt, default `4`) | `StickerEmojiContextResponse` | (`v1.8` / `v1.9`) Returns entity-grouped authentic owner sticker, recurring inline-emoji, and owner-chosen reaction (`v1.9`) usage occurrences with surrounding context messages for Envoy's per-chat pragmatics curator; strictly excludes `origin = "daemon"`, daemon-placed reactions from `outbound_jobs`, and deleted rows; omitted from `/mcp/dialog` and `/mcp`. |
| `get_pacing_history` | `chat_ids` (list[int], opt), `since` (int epoch sec, opt), `until` (int epoch sec, opt), `max_chats` (int, default `25`, max `100`), `max_messages_per_chat` (int, default `500`, max `2000`), `max_total_messages` (int, default `10000`, max `25000`) | `PacingHistoryResponse` | (`v1.4` / `v1.11`) Returns bounded, privacy-safe chronological timing history (`msg_id`, `is_outgoing`, `origin`, `timestamp`, `char_len`, `ends_with_question`, optional `media_type` and `media_duration_sec` in `v1.11`, zero plaintext bodies) for Envoy's pacing curve workbench; omitted from `/mcp/dialog` and `/mcp`. |

#### `get_pacing_history` Invariants (`v1.4` / `v1.11`)

- **Strict privacy & zero MTProto I/O:**
  reads strictly from the local SQLite mirror (`contacts`, `messages`, and `outbound_jobs` for legacy daemon-origin hygiene) without triggering Telegram network calls or read receipts, and MUST NOT emit plaintext `text`, `snippet`, `last_message_preview`, `reactions`, raw `media_meta` objects (such as `file_name` or sticker identifiers), or `username`.
- **Visibility fuses without existence oracle:**
  enforces the immutable denylist, `DENYLISTED_CHAT_IDS`, and optional `ALLOWED_CHAT_IDS`;
  matching `get_inbox_status(chat_ids=...)`, denylisted, out-of-allowlist, or unknown `chat_id`s are silently omitted from `chats` rather than failing the batch or distinguishing denylisted from unmirrored IDs.
  When `chat_ids` is omitted (`null`), selects up to `max_chats` visible private chats with the most recent non-deleted activity in `[since, until]`.
- **Validation bounds:**
  rejects non-positive `chat_id` entries, `len(chat_ids) > 100`, negative `since` or `until`, `until < since`, or out-of-range limits (`max_chats` outside `[1, 100]`, `max_messages_per_chat` outside `[1, 2000]`, `max_total_messages` outside `[1, 25000]`) with an MCP tool error.
- **Deleted exclusion & full origin retention:**
  excludes rows where `deleted_at IS NOT NULL`, retains ALL non-deleted origins (`"peer"`, `"human"`, `"daemon"`, `"unknown"`) so Envoy can terminate pending peer turns on daemon replies without corrupting authentic human reply latencies, and normalizes legacy outgoing `origin = "unknown"` (or blank) rows present in `outbound_jobs.sent_msg_ids_json` to `"daemon"`.
- **Newest-first truncation returned chronologically ascending:**
  when a chat exceeds its per-chat message budget in `[since, until]`, selects the **most recent** `N` messages (`ORDER BY timestamp DESC, msg_id DESC LIMIT N`) and returns them in **ascending chronological order** (`timestamp ASC, msg_id ASC`) with `truncated: true` and `total_messages_in_window` reporting the pre-truncation count.
- **Balanced multi-chat budgeting under `max_total_messages`:**
  when `len(selected_chats) * max_messages_per_chat > max_total_messages`, caps each chat fairly (`effective_per_chat = min(max_messages_per_chat, max(1, max_total_messages // len(selected_chats)))`) rather than starving later chats, and marks affected chats plus the top-level response `truncated: true`.
- **Structural fields without plaintext:**
  `char_len` is `len(text)` (`0` when `text` is `NULL`/empty), `ends_with_question` is `true` iff `text` is non-empty and ends with `"?"` or `"？"` after stripping trailing whitespace, and in `v1.11` optional `media_type` (`string | null`, normalized per §7) and `media_duration_sec` (`number | null`, non-negative seconds parsed from `media_meta.duration_sec` for duration-bearing media) expose strictly non-plaintext media timing metadata.

#### `get_style_profile` Invariants (`v1.7` / `v1.8` / `v1.9`)

- **Strictly mechanical extraction & zero MTProto I/O:**
  reads strictly from the local SQLite mirror (`messages` and `outbound_jobs`) without triggering Telegram network calls or read receipts, and emits zero English prompt prose (retiring `descriptors` and `sample_turns` in `v1.7`; Envoy owns prompt wording and LLM curation).
- **Visibility fuses & validation bounds:**
  enforces the immutable denylist, `DENYLISTED_CHAT_IDS`, and optional `ALLOWED_CHAT_IDS`, and rejects out-of-range `lookback_days` (`1..365`), `max_candidates` (`1..100`), `max_prompt_gap_sec` (`60..86400`), or `max_exchange_turns` (`1..12`) with an MCP tool error.
- **Authentic owner hygiene (`v1.9` daemon-reaction exclusion):**
  excludes `deleted_at IS NOT NULL`, `origin = "daemon"`, and legacy outgoing `origin = "unknown"` rows listed in `outbound_jobs.sent_msg_ids_json` from both owner `metrics` and candidate snippets;
  in `v1.9`, also excludes daemon-placed `(msg_id, emoji)` reaction pairs recorded in `outbound_jobs` (`job_type = 'send_reaction'`, `status IN ('sent', 'completed')`, non-null `payload.emoji`) when computing `top_reactions`, `reaction_rate`, and `kind: "reaction"` candidates;
  returns `null` when fewer than the connector's minimum authentic owner turns exist in the lookback window.
- **Gap-bounded multi-turn & reaction-only candidate snippets (`v1.8` / `v1.9`):**
  groups consecutive authentic owner bubbles (`< 60s` intra-turn gap) into turns and widens reply snippets up to `max_exchange_turns` contiguous alternating peer↔owner turns (each consecutive turn gap `<= max_prompt_gap_sec`, default `1800s`, capped at a `30`-message safety ceiling per candidate), avoiding overlapping owner turns across distinct candidates;
  in `v1.9`, also extracts authentic owner reaction-only turns (non-deleted peer messages carrying at least one authentic non-daemon `chosen: true` reaction with no subsequent authentic owner message within `max_prompt_gap_sec`, paired with preceding context messages) tagged `kind: "reaction"`;
  each snippet message preserves `msg_id`, `role` (`"peer"` | `"owner"`), `timestamp`, `text`, `reply_to_msg_id`, `media_type`, `sticker_emoji`, optional `v1.8` `sticker_id` / `sticker_set_name` / `sticker_animated`, and `reactions`, tags `kind` (`"reply"` | `"owner_initiated"` | `"quote_reply"` | `"reaction_or_short"` | `"reaction"`), and stratifies up to `max_candidates` across recency, multi-bubble replies, owner-initiated openers, authentic quote-reply turns (`reply_to_msg_id != null`), and authentic reaction-only turns (`v1.9`).

#### `get_sticker_emoji_context` Invariants (`v1.8` / `v1.9`)

- **Strictly mechanical & zero MTProto I/O:**
  reads strictly from the local SQLite mirror (`messages`, `outbound_jobs`, and the connector's internal sticker metadata table) without triggering Telegram network calls or read receipts.
- **Visibility fuses & validation bounds:**
  enforces the immutable denylist, `DENYLISTED_CHAT_IDS`, and optional `ALLOWED_CHAT_IDS`, and rejects out-of-range `lookback_days` (`1..365`), `max_stickers` (`1..50`), `max_emojis` (`1..30`), `max_reactions` (`1..30`, `v1.9`), `samples_per_item` (`1..10`), or `context_messages_before` (`0..10`) with an MCP tool error.
- **Authentic owner hygiene & entity grouping (`v1.9` reactions):**
  excludes `deleted_at IS NOT NULL`, `origin = "daemon"`, and legacy `outbound_jobs.sent_msg_ids_json` messages when counting `owner_send_count` or selecting target sticker/emoji occurrences, and in `v1.9` excludes daemon-placed `(msg_id, emoji)` pairs recorded in `outbound_jobs` (`job_type = 'send_reaction'`, `status IN ('sent', 'completed')`, non-null `payload.emoji`) when counting `owner_reaction_count` or selecting target reaction occurrences;
  groups owner stickers by opaque stable `sticker_id` (returning top `max_stickers` by frequency/recency with `sticker_set_name`, `sticker_emoji`, `animated`, `owner_send_count`, a representative `sample_msg_id` for media/thumbnail download, and up to `samples_per_item` context windows containing up to `context_messages_before` preceding messages plus the target owner message), groups recurring inline owner emojis similarly (top `max_emojis` by frequency/recency), and in `v1.9` groups authentic owner-chosen reactions (`chosen == true` on non-deleted messages in `lookback_days`, returning `sample_size_reaction_msgs` and top `max_reactions` by frequency/recency with `emoji`, `owner_reaction_count`, and up to `samples_per_item` context windows containing up to `context_messages_before` preceding messages ending with the reacted-to target message with `reactions[]` intact).

### 4.3 Isolated Single-Dialog Surface (`/mcp/dialog`)

Zero tools on `/mcp/dialog` accept a `chat_id` argument;
the connector binds `chat_id` exclusively from the single-chat Bearer token.
Presence timing parameters (`hold_in_chat_sec`, `offline_delay_sec`, `patience`, `start_typing`, `typing_delay_sec`, `typing_credit_sec`, `reading_pause_sec`, and `media_ingestion_speed`) are injected exclusively by Envoy's runtime and MUST NOT be exposed to the main persona LLM.

| Tool | Arguments | Returns | LLM Visibility in Envoy |
| :--- | :--- | :--- | :--- |
| `read_chat` | `limit` (int, default `30`), `before_msg_id` (int, opt), `around_msg_id` (int, opt), `after_msg_id` (int, opt) | `ReadChatResponse` | Exposed |
| `search_chat_history` | `query` (str, req), `limit` (int, default `10`) | `SearchChatHistoryResponse` | Exposed |
| `send_message` | `bubbles` (`list[{ text: str, reply_to_msg_id?: int \| null }]`, req, non-empty, `v1.6`), `mark_read` (bool, default `true`), `patience` (float `[0,1]`, opt, runner-injected), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected), `typing_credit_sec` (float `>= 0`, opt, runner-injected), `reading_pause_sec` (float `>= 0`, opt, runner-injected, `v1.11`), `media_ingestion_speed` (float `> 0`, opt, default `1.25`, runner-injected, `v1.11`) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only; `bubbles` and `mark_read` only) |
| `send_reaction` | `msg_id` (int, req), `emoji` (`str \| null`, req), `mark_read` (bool, default `true`), `patience` (float `[0,1]`, opt, runner-injected), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected), `reading_pause_sec` (float `>= 0`, opt, runner-injected, `v1.11`), `media_ingestion_speed` (float `> 0`, opt, default `1.25`, runner-injected, `v1.11`) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only; msg_id/emoji/mark_read only) |
| `send_sticker` | `sticker_id` (str, req, non-blank), `reply_to_msg_id` (int, opt, positive), `mark_read` (bool, default `true`), `patience` (float `[0,1]`, opt, runner-injected), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected), `reading_pause_sec` (float `>= 0`, opt, runner-injected, `v1.11`), `media_ingestion_speed` (float `> 0`, opt, default `1.25`, runner-injected, `v1.11`) | `OutboundJobQueuedResponse` | (`v1.8`) Exposed (`autonomous` mode only, dynamically gated by Envoy on a grounded per-chat sticker library; `sticker_id`, `reply_to_msg_id`, and `mark_read` only) |
| `edit_message` | `msg_id` (int, req), `text` (str, req) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only) |
| `delete_message` | `msg_id` (int, req) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only) |
| `mark_as_read` | `up_to_msg_id` (int, req), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected), `start_typing` (bool, default `false`, runner-injected), `typing_delay_sec` (float `>= 0`, opt, default `0.5`, runner-injected), `media_ingestion_speed` (float `> 0`, opt, default `1.25`, runner-injected, `v1.11`) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only; up_to_msg_id only) |
| `leave_chat` | `after_sec` (float `>= 0`, default `0.0`), `offline_delay_sec` (float `>= 0`, opt) | `LeaveChatResponse` | **Runner-internal only** (never exposed to LLM; trims an active `hold_in_chat_sec` and cancels any active pre-send typing indicator after `early_read_before_llm` -> `noop`) |
| `cancel_outbound_jobs` | `reason` (str, opt) | `CancelOutboundJobsResponse` | **Runner-internal only** (never exposed to LLM; called by Envoy escalation/pause handlers to cancel queued/active jobs and close viewport without mutating connector policy state) |
| `get_job_status` | `job_id` (str, req) | `OutboundJobRecord` | **Runner-internal only** (never exposed to LLM) |
| `get_message_media` | `msg_id` (int, req), `thumb_only` (bool, default `false`) | MCP media content blocks | **Runner-internal / unused by Envoy** (Envoy streams via HTTP `/media/dialog/{msg_id}`) |

---

## 5. Core JSON Payload Examples

### `MintedDialogTokenResponse` (`mint_dialog_token`)

```json
{
  "chat_id": 1001,
  "mode": "rw",
  "exp": 1795976900,
  "dialog_mcp_url": "http://tg-cadence:8765/mcp/dialog",
  "dialog_mcp_token": "<single-chat-bearer-token>"
}
```

### `SendHumanMessageResponse` (`send_human_message`, `v1.5`)

```json
{
  "status": "sent",
  "chat_id": 1001,
  "msg_id": 405,
  "timestamp": 1795975950,
  "origin": "human",
  "cancelled_jobs": 1
}
```

### `InboxStatusResponse` (`get_inbox_status`)

When `volume_window_days` (`v1.5`, valid integer `1..90`) is omitted or `null`, the connector skips volume aggregation and omits (or sets `null` on) `volume_chars` and `volume_min_msg_id`.
When `volume_window_days` is provided, `volume_chars` equals `SUM(LENGTH(COALESCE(text, '')))` across all non-deleted (`deleted_at IS NULL`) messages (`peer`, `human`, and `daemon`) for that chat with `timestamp >= now - volume_window_days * 86400` (`0` when no messages fall in the window), and `volume_min_msg_id` equals `MIN(msg_id)` in that window (`null` when no messages fall in the window) so Envoy can align local `media_artifacts` STT transcript lengths to the exact same message window.

```json
{
  "owner_status": "offline",
  "owner_active_recently": false,
  "last_human_activity_at": 1795971000,
  "dialogs": [
    {
      "chat_id": 1001,
      "display_name": "Alex",
      "username": "alex_dev",
      "online_status": "online",
      "last_seen": 1795975805,
      "is_typing": false,
      "unread_count": 2,
      "has_pending_outbound": false,
      "human_active_in_chat_recently": false,
      "last_human_message_at": 1795974000,
      "last_message_at": 1795975805,
      "last_message_outgoing": false,
      "last_message_origin": "peer",
      "last_message_preview": "[voice, 12s]",
      "volume_chars": 8420,
      "volume_min_msg_id": 310
    }
  ],
  "next_cursor": null
}
```

### `ReadChatResponse` (`read_chat`)

Messages are returned in chronological order;
`origin` MUST accurately distinguish `"peer"`, `"human"` (owner acted directly), and `"daemon"` (sent via connector MCP write tool) so Envoy's 3-peer memory anti-poisoning holds (`"unknown"` falls back fail-safe to `"daemon"` for outgoing messages).

```json
{
  "chat_id": 1001,
  "display_name": "Alex",
  "username": "alex_dev",
  "online_status": "online",
  "last_seen": 1795975805,
  "is_typing": false,
  "unread_count": 2,
  "human_active_in_chat_recently": false,
  "human_takeover_until": null,
  "last_human_message_at": 1795974000,
  "daemon_in_chat": false,
  "last_daemon_in_chat_at": 1795975100,
  "daemon_typing": false,
  "motor_phase": "idle",
  "viewport_hold_remaining_sec": null,
  "active_outbound_job": null,
  "last_aborted_draft": null,
  "messages": [
    {
      "chat_id": 1001,
      "msg_id": 400,
      "sender_id": 9999,
      "is_outgoing": true,
      "origin": "human",
      "text": "let's grab ramen tonight",
      "media_type": null,
      "media_meta": null,
      "reply_to_msg_id": null,
      "timestamp": 1795974000,
      "edited_at": null,
      "deleted_at": null,
      "reactions": [
        { "emoji": "👍", "count": 1, "chosen": false }
      ],
      "ingested_at": 1795974001
    },
    {
      "chat_id": 1001,
      "msg_id": 401,
      "sender_id": 1001,
      "is_outgoing": false,
      "origin": "peer",
      "text": "hey, still on for dinner?",
      "media_type": null,
      "media_meta": null,
      "reply_to_msg_id": 400,
      "timestamp": 1795975802,
      "edited_at": null,
      "deleted_at": null,
      "reactions": [],
      "ingested_at": 1795975802
    }
  ],
  "has_more": true,
  "next_before_msg_id": 400,
  "next_after_msg_id": 401
}
```

### `PacingHistoryResponse` (`get_pacing_history`, `v1.4` / `v1.11`)

```json
{
  "since": 1788199200,
  "until": null,
  "truncated": false,
  "chats": [
    {
      "chat_id": 1001,
      "display_name": "Alex",
      "total_messages_in_window": 42,
      "truncated": false,
      "messages": [
        {
          "msg_id": 400,
          "is_outgoing": false,
          "origin": "peer",
          "timestamp": 1795974000,
          "char_len": 25,
          "ends_with_question": true,
          "media_type": null,
          "media_duration_sec": null
        },
        {
          "msg_id": 401,
          "is_outgoing": true,
          "origin": "human",
          "timestamp": 1795974018,
          "char_len": 14,
          "ends_with_question": false,
          "media_type": null,
          "media_duration_sec": null
        },
        {
          "msg_id": 402,
          "is_outgoing": false,
          "origin": "peer",
          "timestamp": 1795975050,
          "char_len": 0,
          "ends_with_question": false,
          "media_type": "voice",
          "media_duration_sec": 42.0
        },
        {
          "msg_id": 403,
          "is_outgoing": true,
          "origin": "daemon",
          "timestamp": 1795975100,
          "char_len": 19,
          "ends_with_question": false,
          "media_type": null,
          "media_duration_sec": null
        }
      ]
    }
  ]
}
```

### `SearchChatHistoryResponse` (`search_chat_history`)

```json
{
  "chat_id": 1001,
  "query": "ramen",
  "matches": [
    {
      "msg_id": 400,
      "timestamp": 1795974000,
      "origin": "human",
      "is_outgoing": true,
      "text": "let's grab ramen tonight",
      "snippet": "let's grab [ramen] tonight"
    }
  ]
}
```

### `StyleProfile` (`get_style_profile`, `v1.7` / `v1.8`)

```json
{
  "sample_size_turns": 116,
  "latest_owner_msg_id": 862655,
  "top_emojis": [],
  "top_reactions": ["👍", "🔥"],
  "metrics": {
    "mean_bubbles": 2.33,
    "median_bubble_chars": 24,
    "lowercase_frac": 0.12,
    "trailing_period_frac": 0.04,
    "emoji_rate": 0.03,
    "sticker_share": 0.06,
    "reaction_rate": 0.08
  },
  "candidates": [
    {
      "snippet_id": "s1",
      "kind": "quote_reply",
      "messages": [
        {
          "msg_id": 862648,
          "role": "owner",
          "timestamp": 1796677073,
          "text": "Активно поддерживай диалог 15 минут",
          "reply_to_msg_id": null,
          "media_type": null,
          "sticker_emoji": null,
          "reactions": []
        },
        {
          "msg_id": 862654,
          "role": "peer",
          "timestamp": 1796677100,
          "text": "лучше моим матчам такую задачу дай",
          "reply_to_msg_id": 862648,
          "media_type": null,
          "sticker_emoji": null,
          "reactions": []
        },
        {
          "msg_id": 862655,
          "role": "owner",
          "timestamp": 1796677110,
          "text": "Impossiburu",
          "reply_to_msg_id": 862654,
          "media_type": null,
          "sticker_emoji": null,
          "reactions": []
        }
      ]
    }
  ]
}
```

### `StickerEmojiContextResponse` (`get_sticker_emoji_context`, `v1.8` / `v1.9`)

```json
{
  "chat_id": 1001,
  "sample_size_sticker_msgs": 18,
  "sample_size_reaction_msgs": 14,
  "latest_owner_msg_id": 862710,
  "stickers": [
    {
      "sticker_id": "AgAD_example_unique_id",
      "sticker_set_name": "cat_memes_pack",
      "sticker_emoji": "💀",
      "animated": true,
      "owner_send_count": 5,
      "sample_msg_id": 862701,
      "samples": [
        {
          "messages": [
            {
              "msg_id": 862700,
              "role": "peer",
              "timestamp": 1796678000,
              "text": "I deployed straight to prod on Friday",
              "reply_to_msg_id": null,
              "media_type": null,
              "sticker_emoji": null,
              "sticker_id": null,
              "sticker_set_name": null,
              "sticker_animated": null,
              "reactions": []
            },
            {
              "msg_id": 862701,
              "role": "owner",
              "timestamp": 1796678012,
              "text": null,
              "reply_to_msg_id": null,
              "media_type": "sticker",
              "sticker_emoji": "💀",
              "sticker_id": "AgAD_example_unique_id",
              "sticker_set_name": "cat_memes_pack",
              "sticker_animated": true,
              "reactions": []
            }
          ]
        }
      ]
    }
  ],
  "emojis": [
    {
      "emoji": "✨",
      "owner_send_count": 9,
      "samples": [
        {
          "messages": [
            {
              "msg_id": 862709,
              "role": "peer",
              "timestamp": 1796679000,
              "text": "the build broke again",
              "reply_to_msg_id": null,
              "media_type": null,
              "sticker_emoji": null,
              "sticker_id": null,
              "sticker_set_name": null,
              "sticker_animated": null,
              "reactions": []
            },
            {
              "msg_id": 862710,
              "role": "owner",
              "timestamp": 1796679015,
              "text": "love that for us ✨",
              "reply_to_msg_id": null,
              "media_type": null,
              "sticker_emoji": null,
              "sticker_id": null,
              "sticker_set_name": null,
              "sticker_animated": null,
              "reactions": []
            }
          ]
        }
      ]
    }
  ],
  "reactions": [
    {
      "emoji": "🔥",
      "owner_reaction_count": 6,
      "samples": [
        {
          "messages": [
            {
              "msg_id": 862714,
              "role": "peer",
              "timestamp": 1796679500,
              "text": "booked the ramen place for 8pm",
              "reply_to_msg_id": null,
              "media_type": null,
              "sticker_emoji": null,
              "sticker_id": null,
              "sticker_set_name": null,
              "sticker_animated": null,
              "reactions": [
                { "emoji": "🔥", "count": 1, "chosen": true }
              ]
            }
          ]
        }
      ]
    }
  ]
}
```

### `OutboundJobQueuedResponse`, `OutboundJobRecord`, `LeaveChatResponse`, & `CancelOutboundJobsResponse`

Write tools enqueue work asynchronously and return an immediate receipt:

```json
{
  "status": "queued",
  "job_id": "job_8f9a2c1d",
  "queue_position": 1
}
```

Runner-internal `get_job_status(job_id)` returns the persisted job state (used by Envoy's Soft-Stall escalation drain before cancelling/pausing):

```json
{
  "job_id": "job_8f9a2c1d",
  "chat_id": 1001,
  "job_type": "send_message",
  "bubbles": [
    { "text": "sec, checking on my laptop", "reply_to_msg_id": 401 }
  ],
  "payload": null,
  "up_to_msg_id": null,
  "mark_read": true,
  "patience": 0.65,
  "status": "sent",
  "sent_msg_ids": [403],
  "error": null,
  "created_at": 1795975810,
  "updated_at": 1795975816
}
```

Runner-internal `leave_chat(after_sec, offline_delay_sec)` trims or closes an active viewport hold for the bound `chat_id` (no-op if the chat is not currently held open):

```json
{
  "status": "scheduled",
  "chat_id": 1001,
  "in_chat": true
}
```

Runner-internal `cancel_outbound_jobs(reason)` (and control-surface `cancel_outbound_jobs(chat_id, reason)`) drains queued jobs, aborts any active job, and immediately closes any open viewport hold for `chat_id`:

```json
{
  "status": "cancelled",
  "chat_id": 1001,
  "cancelled_jobs": 1,
  "closed_viewport": true
}
```

---

## 6. Error Codes, Viewport Hold, & Outbound Job State Machine

### Write-Policy Tool Error Format

When a write tool fails a mechanical or safety check, the connector MUST return an MCP tool error (`isError: true`) formatted with a leading machine-readable bracketed reason prefix:
`[<reason>] <human-readable detail>`.

| Reason Code | Envoy Behavior |
| :--- | :--- |
| `human_takeover_active` | **Clean silent abort:** do not retry, do not pause autonomy, do not alert the owner control plane. |
| `read_only_mode`, `chat_not_allowed`, `contact_not_found`, `denylisted_chat` | Non-retryable transport safety refusal. |
| `message_not_found`, `message_already_deleted`, `message_not_daemon_origin`, `mutation_window_expired` | Non-retryable mutation firewall refusal. |
| `media_unavailable` | Non-retryable media refusal. |
| `sticker_not_found` | (`v1.8`) Non-retryable refusal when `sticker_id` is not present in the connector's mirrored sticker metadata store. |

### Outbound Job Statuses & Motor-Delay Boundary

- **Non-terminal:**
  `queued`, `in_progress`.
- **Terminal:**
  `sent`, `completed`, `aborted_human_takeover`, `aborted_new_message`, `cancelled`, `failed`.
- **Motor-delay & viewport-hold contract:**
  - Connectors do NOT add a pre-entry noticing delay (Envoy owns entry timing).
  - **Unified Envoy-computed `reading_pause_sec` (`v1.11`):**
    when `reading_pause_sec` (`float >= 0`) is supplied on `send_message`, `send_reaction`, or `send_sticker`, the connector executes an interruptible `reading_pause` of exactly `reading_pause_sec` seconds inside `ctx.in_chat(allow_peer_abort=True)` (reporting `motor_phase = "reading_pause"`, treating `0.0` as an explicit skip, and cancelling any pending `pre_send_typing` timer from an earlier `mark_as_read` so delays never double-count);
    only when `reading_pause_sec` is omitted (`null`) does the connector fall back to its legacy `unread_chars > 0` length-scaled reading pause.
  - When `mark_as_read` is invoked with `start_typing: true` and `hold_in_chat_sec > 0` (used by Envoy on active in-chat turns), the connector waits `typing_delay_sec` (default `0.5s` when omitted; Envoy injects its content-aware ingestion delay in `v1.11`) before refreshing `typing` while holding the viewport open, seamlessly hands off to the subsequent `send_message` without cancel flicker (cancelling any pending delay if `send_message` arrives earlier), and emits a best-effort typing cancel if the viewport closes via `leave_chat`, `cancel_outbound_jobs`, hold expiry, or `human_takeover` without sending a message.
  - When `send_message` includes `typing_credit_sec > 0` (runner-injected elapsed in-chat LLM time), the connector credits that duration against the first bubble's computed typing duration down to a bounded motor floor (`0.3s`), leaving subsequent bubbles untouched.
  - When `hold_in_chat_sec > 0` is passed on `send_message`, `send_reaction`, `send_sticker`, or `mark_as_read`, the connector keeps `in_chat` open (with reactive `0.1–0.3s` live-viewport read acks) starting at exact job completion, bounded by a connector safety ceiling (e.g., `300s`), paused/extended while the peer is actively typing, and preempted immediately by `human_takeover`, `cancel_outbound_jobs`, another chat acquiring viewport focus, or `leave_chat`.
  - When `in_chat` closes and no jobs remain active/queued, offline teardown uses Envoy's `offline_delay_sec` (defaulting to a bounded safety fallback if omitted) and still honors `!owner_active_recently`.
  - **Per-bubble quote-replies (`v1.6`):**
    `send_message` accepts `bubbles: list[{ text: str, reply_to_msg_id?: int | null }]` and sends each bubble `i` as a native quote-reply to `bubbles[i].reply_to_msg_id` when non-null (positive integer), rejecting blank `text` or non-positive `reply_to_msg_id` values;
    `OutboundJobRecord.bubbles` mirrors this structured list while `aborted_draft.sent_bubbles` and `aborted_draft.unsent_bubbles` remain plain `list[str]` text summaries.
  - **Mechanical write-collision fuse (`v1.6`):**
    the connector's `human_active_in_chat_recently` fuse defaults to `~5s` (`human_takeover_cooldown_sec`), guards against simultaneous motor-write collisions, aborts mid-typing immediately, and reports its expiry via optional `human_takeover_until` on `human_takeover` and `ReadChatResponse`, while Envoy owns behavioral takeover blackouts (`15m` / `2m` / `3m` defaults).
  - **Live motor-phase telemetry (`v1.5` / `v1.10`):**
    connectors report `daemon_typing` (`boolean`), `motor_phase` (`"idle" | "reading_pause" | "pre_typing_delay" | "typing" | "choosing_sticker" | "inter_bubble_pause" | "yielding_to_peer_typing" | "viewport_hold" | "offline_teardown"`), and `viewport_hold_remaining_sec` (`float >= 0` while `daemon_in_chat == true` under an active hold, else `null`) both on `ReadChatResponse` (for initial load and reconnect reconciliation) and on `daemon_activity` webhooks whenever phase, typing, viewport hold, active outbound job, or newly delivered outbound `latest_msg_id` transitions.
  - **Per-chat FIFO batch continuity & bridge-hold preemption (`v1.10`):**
    queued outbound jobs for the same `chat_id` MUST execute strictly FIFO;
    while another job is queued for `chat_id`, the connector keeps `in_chat` open without starting an idle post-job hold or offline teardown, and cancels any active post-job hold from an earlier completed job immediately when the next queued job starts (enabling Envoy to pass a short non-blocking bridge hold such as `5.0s` on intermediate writes in an ordered batch with zero delay penalty once the next job is queued).
  - **Batch-wide peer-message interruption & trailing-queue abort (`v1.10`):**
    connectors MUST record enqueue-time peer message sequence and apply stale-queue / pre-start `aborted_new_message` checks across **all** interruptible outbound write job types (`send_message`, `send_sticker`, `send_reaction`, `edit_message`, `delete_message` — excluding `mark_as_read`);
    whenever an active outbound write job exits with `aborted_new_message`, the connector MUST also drain all trailing `queued` interruptible write jobs for that `chat_id` as `aborted_new_message` so orphaned stickers, reactions, or edits never fire after an aborted draft.
  - **Sticker, reaction, & inter-job motor cadence (`v1.10`):**
    `send_sticker` MUST apply a length-scaled `reading_pause` when `unread_chars > 0`, `yield_for_peer_typing()`, and a short interruptible sticker-choosing delay (e.g., `1.0–3.0s` with a `0.5–1.0s` motor-commit window) emitting native sticker-choosing status (`SendMessageChooseStickerAction`, reporting `motor_phase = "choosing_sticker"`, and best-effort `SendMessageCancelAction` on abort);
    `send_reaction` MUST apply a brief interruptible pause (reading pause when `unread_chars > 0` plus a short natural tap beat);
    and consecutive back-to-back queued jobs for the same `chat_id` MUST apply a brief interruptible inter-job beat before executing the next job so batched writes (`send_message` → `send_sticker`, `send_reaction` → `send_message`) pace naturally and remain interruptible between tools.
  - **Connector-native async listen receipts (`ReadMessageContents`) & `media_ingestion_speed` (`v1.11`):**
    whenever the connector executes `ReadHistory` (`mark_as_read`, write tool `mark_read: true`, or a reactive live-viewport ack while `in_chat` is open), it inspects newly acknowledged peer messages for `media_type in ("voice", "video_note")`.
    For each such item, the connector schedules an asynchronous per-chat listen-receipt task that waits a brief tap-play jitter (scaled inversely by `media_ingestion_speed`, default `1.25`), calls native `messages.ReadMessageContents` (`ReadMessageContentsRequest(id=[msg_id])`) to clear the unread/unplayed dot, and enforces a per-chat cooldown of `duration_sec / media_ingestion_speed` (plus light jitter) before marking the next queued voice or video note as played — mimicking sequential messenger auto-play.
    Connectors MUST validate `media_ingestion_speed` as finite and `> 0` (rejecting non-positive values with an MCP tool error, defaulting to `1.25` when omitted, and retaining the last supplied speed per `chat_id` for reactive live-viewport acks during the same `in_chat` hold), and MUST cancel all pending queued listen-receipt tasks for that `chat_id` immediately when `in_chat` closes (`leave_chat`, viewport hold expiry, offline teardown), on `human_takeover`, or on `pause_autonomy` / `cancel_outbound_jobs`.
- **Takeover race invariant:**
  if a Soft-Stall job ends in `aborted_human_takeover`, Envoy MUST treat it as a clean silent abort (skip local pause and skip owner alert).
- **Partial-send visibility:**
  if a multi-bubble job aborts mid-delivery due to a new peer message, the connector populates `aborted_draft` (`job_id`, `status`, `sent_bubbles`, `unsent_bubbles`) on the next `peer_message` webhook and `last_aborted_draft` on `read_chat`.

---

## 7. HTTP Binary Media Download & Media Taxonomy

Envoy evaluates media policies strictly on webhook / `read_chat` metadata **before** fetching any attachment bytes.
When downloading an approved attachment or escalation thumbnail, Envoy calls `GET /media/dialog/{msg_id}` (or `?thumb_only=true`) against the connector base URL with `Authorization: Bearer <dialog_mcp_token>`.
For Dashboard sticker previews keyed by opaque `sticker_id` (`v1.8`), Envoy calls `GET /media/sticker/{sticker_id}?thumb_only=true` with a multi-chat `mode: "ro"` or `mode: "control"` Bearer token (`Authorization: Bearer <ro_or_control_token>`);
this route is strictly read-only (works under `READ_ONLY_MODE=true`, emits zero read receipts or viewport opens), returns static `.webp` bytes or JPEG/WebP preview thumbnails for animated `.tgs` / `.webm` stickers (`X-Tg-Cadence-Media-Type: sticker`, `X-Tg-Cadence-Thumb: "true" | "false"`, `Cache-Control: private, max-age=86400` or `private, no-store`), and returns `404 {"error": "sticker_not_found", ...}` when `sticker_id` is unknown or `404 {"error": "media_unavailable", ...}` when no static thumbnail exists.

### Success Response (`200 OK`)

- **Body:**
  raw attachment or JPEG thumbnail bytes.
- **Headers:**
  - `Content-Type`:
    resolved MIME type (for example, `image/jpeg`, `audio/ogg`, `application/pdf`).
  - `Cache-Control: private, no-store`.
  - `Content-Disposition`:
    optional `inline; filename="..."` (RFC 5987 `filename*=UTF-8''...` when non-ASCII).
  - `X-Tg-Cadence-Media-Type`:
    normalized media type string.
  - `X-Tg-Cadence-Thumb`:
    `"true"` or `"false"`.

### Error Responses

Non-2xx responses return JSON `{"error": "<reason>", "detail": "..."}` with:

| HTTP Status | Error Reason(s) |
| :--- | :--- |
| `400` | `invalid_request` |
| `401` | unauthorized / expired token |
| `403` | `forbidden`, `denylisted_chat`, `chat_not_allowed` |
| `404` | `message_not_found`, `message_deleted`, `no_media`, `sticker_not_found`, `media_unavailable` |
| `413` | `media_too_large` (Envoy also enforces its own streaming byte cap) |
| `415` | `media_type_unsupported` |
| `503` | `adapter_unavailable` |

### `v1` Normalized `media_type` Values

`photo`, `sticker` (static `.webp` vs. `.tgs`/`.webm` animated; in `v1.8`, `media_meta` adds optional `sticker_id`, `sticker_set_name`, and `sticker_animated`, and `?thumb_only=true` serves JPEG-transcoded preview thumbnails for animated `.tgs`/`.webm` stickers when available), `voice`, `audio`, `video_note`, `video`, `gif`, `document`.
Unknown values fall back to the policy's `unknown_media_action`.

---

## 8. Planned `v2` Multi-Messenger Evolution (Non-Normative)

`v1` reflects the current live wire format implemented by `tg-cadence` and consumed by Envoy.
To support one Envoy instance serving multiple heterogeneous messengers concurrently (for example, Telegram, WhatsApp, Signal, Slack, or Matrix), a future `v2` revision is planned with:

- **Opaque string identifiers:**
  `chat_id` and `msg_id` as strings rather than positive integers, plus opaque sync cursors instead of assuming monotonic integer `msg_id` ordering.
- **Explicit connector / channel identity:**
  `channel` / `connector_id` scoping so one Envoy instance routes webhooks, policies, Honcho scopes (`<channel>_dm_<chat_id>`), and missions across multiple connectors without ID collisions.
- **Messenger-neutral HTTP surface:**
  generic webhook path (`POST /webhooks/cadence/{connector_id}`), generic media headers (`X-Cadence-Media-Type`, `X-Cadence-Thumb`), and connector-advertised optional capability flags (for example, synchronous send without `get_job_status` polling, or optional `send_reaction` / `edit_message` / `get_style_profile`).
