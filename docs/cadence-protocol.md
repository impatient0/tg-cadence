---
description: Canonical Cadence Protocol v1 wire specification between Envoy and messenger transport connectors.
---

# Cadence Protocol Specification (`v1`)

> [!IMPORTANT] **Canonical Authority:**
> Envoy owns this specification;
> messenger transport servers (with `tg-cadence` as the `v1` reference implementation) implement it.
> Copies vendored into connector repositories should mirror Envoy's copy verbatim and track the source commit via the header comment below.

<!-- cadence-protocol-version: 1.4 -->
<!-- canonical-source: envoy -->
<!-- synced-from: envoy@18b6905 -->

## 1. Overview & Roles

The **Cadence Protocol** defines the wire contract between **Envoy** (the LLM runtime, policy engine, per-chat contact-settings/pause store, unified probabilistic `focus` pacing engine, memory synchronizer, and mission runner) and a **Cadence-compatible messenger transport connector** (such as `tg-cadence`).

- **Connector responsibilities:**
  own the native messenger session/protocol, mirror visible private 1-to-1 conversation history, enforce immutable system denylists plus static config-only visibility and write fuses (`DENYLISTED_CHAT_IDS`, optional `ALLOWED_CHAT_IDS`, `READ_ONLY_MODE`), enforce daemon-only mutation and real-time human-takeover firewalls, enforce the global single-focus viewport lock (`len(open_chats) <= 1`), emit immediate V2-signed raw inbound webhooks (`peer_message`, `peer_typing`, `human_takeover`), execute low-level motor cadence (sticky typing, inter-bubble pauses, `1.0s` motor-commit inertia, mid-typing peer-collision aborts, reactive `0.1–0.3s` live-viewport read acks, and Envoy-parameterized post-action viewport hold / offline teardown), and serve authenticated Streamable HTTP MCP and binary media endpoints.
- **Envoy responsibilities:**
  own all mutable per-chat settings (`tags`, `mode_override`, `external_peer_id`, `typing_patience`) and `autonomy_paused` circuit-breaker state, receive signed raw webhooks (short-circuiting `ignore`, `observe_only`, and paused chats at ingress), mint scoped `"ro"` / `"rw"` single-chat tokens via `/mcp` `mint_dialog_token`, own typing-aware burst settling and continuous probabilistic `focus` attention/presence scheduling, resolve 3-tier behavioral policies (including policy-gated `early_read_before_llm` after pre-LLM media checks), run per-dialog LLM turns over isolated single-chat MCP sessions, process media metadata-first, synchronize long-term memory, and orchestrate owner escalations and missions.
- **Zero shared signing secret:**
  Envoy never holds the connector's token-signing secret;
  it uses static scoped Bearer tokens for `/mcp` (`mode: "control"` for token minting and cross-chat job cancellation) and `/mcp/ro` (`mode: "ro"` for inbox polling, passive history sync, cold-start `StyleProfile` lookup, and privacy-safe pacing-history sampling), plus short-lived single-chat Bearer tokens minted via `mint_dialog_token`.

---

## 2. Transport Surfaces & Authentication

A `v1` connector exposes four HTTP surfaces on its private internal base URL (for example, `http://127.0.0.1:8765`), all authenticated with `Authorization: Bearer <token>`:

| Surface | Transport | Required Token Scope | Purpose |
| :--- | :--- | :--- | :--- |
| `POST /mcp` | MCP Streamable HTTP | `mode: "control"` (multi-chat) | Orchestrator control surface; Envoy calls `mint_dialog_token` and `cancel_outbound_jobs` only. |
| `POST /mcp/ro` | MCP Streamable HTTP | `mode: "ro"` (multi-chat) | Read-only inbox polling, passive history sync, cold-start `StyleProfile` lookup, and privacy-safe pacing-history sampling. |
| `POST /mcp/dialog` | MCP Streamable HTTP | Single-chat token (`chats: [<chat_id>]`, `mode` in `{"ro", "rw"}`) | Isolated per-dialog runtime; **zero** tools accept a `chat_id` parameter. |
| `GET /media/dialog/{msg_id}` | HTTP GET (binary stream) | Single-chat token (`chats: [<chat_id>]`) | On-demand attachment or thumbnail download (`?thumb_only=true`). |

### Auth & Isolation Invariants

1. **Missing, malformed, or expired Bearer token:**
   return HTTP `401 Unauthorized` with `{"error": "...", "detail": "..."}`.
2. **Scope violation** (wrong `mode`, multi-chat or wildcard token sent to `/mcp/dialog` or `/media/dialog/{msg_id}`, denylisted `chat_id`, or `chat_id` outside configured `ALLOWED_CHAT_IDS`):
   return HTTP `403 Forbidden`.
3. **Mechanical write enforcement:**
   every outbound write tool (`send_message`, `send_reaction`, `edit_message`, `delete_message`, `mark_as_read`) MUST require **all** of:
   token `mode in {"rw", "control"}`, `!READ_ONLY_MODE`, chat visibility (non-denylisted and within `ALLOWED_CHAT_IDS` when configured), contact row present in mirror, and `!human_active_in_chat_recently`.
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

Before emitting `peer_message` or `peer_typing`, the connector MUST suppress events for denylisted chats (immutable denylist plus `DENYLISTED_CHAT_IDS`), chats outside `ALLOWED_CHAT_IDS` (when configured), or `human_active_in_chat_recently == true`.
`human_takeover` is suppressed only for denylisted chats or chats outside `ALLOWED_CHAT_IDS`, and is coalesced/throttled per chat so rapid manual owner replies do not cause webhook storms.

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

Coalesced push emitted when manual owner activity (non-daemon outgoing message or non-daemon read receipt) triggers human takeover in `chat_id`, allowing Envoy to immediately zero `focus`, cancel pending burst-settling or scheduled wake timers, and clear `autonomy_paused` on `"outgoing_message"` without waiting for a write failure.

- **Required fields:**
  `event` (`"human_takeover"`), `chat_id` (positive integer), `trigger_reason` (string: `"outgoing_message"` or `"read_receipt"`), `last_human_activity_at` (Unix epoch seconds).

```json
{
  "event": "human_takeover",
  "chat_id": 1001,
  "trigger_reason": "outgoing_message",
  "last_human_activity_at": 1795975900
}
```

---

## 4. MCP Tool Surfaces

All MCP tool responses serialize JSON into MCP text content;
clients MUST ignore unknown JSON fields for forward compatibility.

### 4.1 Control Surface (`/mcp`)

Envoy calls only two tools on `/mcp` using its `mode: "control"` Bearer token:

| Tool | Arguments | Returns | Notes |
| :--- | :--- | :--- | :--- |
| `mint_dialog_token` | `chat_id` (int, req), `mode` (`"ro" \| "rw"`, opt, default `"ro"`), `ttl_sec` (int, opt) | `MintedDialogTokenResponse` | Used by Envoy to mint a scoped single-chat `/mcp/dialog` token (`"ro"` for `shadow_draft` turns, `"rw"` for `autonomous` turns and owner-approved `approve_draft`). |
| `cancel_outbound_jobs` | `chat_id` (int, req), `reason` (str, opt) | `CancelOutboundJobsResponse` | Drains queued jobs, aborts any active job, and immediately closes any open viewport hold for `chat_id` (used when Envoy pauses a chat outside an open `/mcp/dialog` session). |

### 4.2 Multi-Chat Read-Only Surface (`/mcp/ro`)

Envoy uses `/mcp/ro` for passive memory sync, mission target validation, contact discovery, cold-start style grounding, and privacy-safe pacing calibration:

| Tool | Arguments | Returns | Notes |
| :--- | :--- | :--- | :--- |
| `get_inbox_status` | `limit` (int, default `20`), `cursor` (str, opt), `unread_only` (bool, default `false`), `chat_ids` (list[int], opt), `since` (int epoch sec, opt), `include_preview` (bool, default `true`), `preview_chars` (int, default `120`) | `InboxStatusResponse` | Cursor-paginated summary of visible private dialogs plus global owner presence. |
| `read_chat` | `chat_id` (int, req), `limit` (int, default `30`), `before_msg_id` (int, opt), `around_msg_id` (int, opt), `after_msg_id` (int, opt) | `ReadChatResponse` | Reads ordered messages without sending read receipts. |
| `get_style_profile` | `chat_id` (int, req), `max_samples` (int, opt) | `StyleProfile \| null` | Returns per-dialog authentic owner style profile with shape- and session-stratified `sample_turns` (bounded by `max_samples` when provided, else connector default) or `null` on cold start; omitted from `/mcp/dialog` and `read_chat`. |
| `get_pacing_history` | `chat_ids` (list[int], opt), `since` (int epoch sec, opt), `until` (int epoch sec, opt), `max_chats` (int, default `25`, max `100`), `max_messages_per_chat` (int, default `500`, max `2000`), `max_total_messages` (int, default `10000`, max `25000`) | `PacingHistoryResponse` | (`v1.4`) Returns bounded, privacy-safe chronological timing history (`msg_id`, `is_outgoing`, `origin`, `timestamp`, `char_len`, `ends_with_question`, zero plaintext bodies) for Envoy's pacing curve workbench; omitted from `/mcp/dialog` and `/mcp`. |

#### `get_pacing_history` Invariants (`v1.4`)

- **Strict privacy & zero MTProto I/O:**
  reads strictly from the local SQLite mirror (`contacts`, `messages`, and `outbound_jobs` for legacy daemon-origin hygiene) without triggering Telegram network calls or read receipts, and MUST NOT emit plaintext `text`, `snippet`, `last_message_preview`, `reactions`, `media_meta`, or `username`.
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
  `char_len` is `len(text)` (`0` when `text` is `NULL`/empty), and `ends_with_question` is `true` iff `text` is non-empty and ends with `"?"` or `"？"` after stripping trailing whitespace.

### 4.3 Isolated Single-Dialog Surface (`/mcp/dialog`)

Zero tools on `/mcp/dialog` accept a `chat_id` argument;
the connector binds `chat_id` exclusively from the single-chat Bearer token.
Presence timing parameters (`hold_in_chat_sec`, `offline_delay_sec`, `patience`, `start_typing`, `typing_delay_sec`, and `typing_credit_sec`) are injected exclusively by Envoy's runtime and MUST NOT be exposed to the main persona LLM.

| Tool | Arguments | Returns | LLM Visibility in Envoy |
| :--- | :--- | :--- | :--- |
| `read_chat` | `limit` (int, default `30`), `before_msg_id` (int, opt), `around_msg_id` (int, opt), `after_msg_id` (int, opt) | `ReadChatResponse` | Exposed |
| `search_chat_history` | `query` (str, req), `limit` (int, default `10`) | `SearchChatHistoryResponse` | Exposed |
| `send_message` | `text` (`str \| list[str]`, req), `mark_read` (bool, default `true`), `patience` (float `[0,1]`, opt, runner-injected), `reply_to_msg_id` (int, opt), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected), `typing_credit_sec` (float `>= 0`, opt, runner-injected) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only; text/reply_to/mark_read only) |
| `send_reaction` | `msg_id` (int, req), `emoji` (`str \| null`, req), `mark_read` (bool, default `true`), `patience` (float `[0,1]`, opt, runner-injected), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only; msg_id/emoji/mark_read only) |
| `edit_message` | `msg_id` (int, req), `text` (str, req) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only) |
| `delete_message` | `msg_id` (int, req) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only) |
| `mark_as_read` | `up_to_msg_id` (int, req), `hold_in_chat_sec` (float `>= 0`, opt, runner-injected), `offline_delay_sec` (float `>= 0`, opt, runner-injected), `start_typing` (bool, default `false`, runner-injected), `typing_delay_sec` (float `>= 0`, opt, default `0.5`, runner-injected) | `OutboundJobQueuedResponse` | Exposed (`autonomous` mode only; up_to_msg_id only) |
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

### `InboxStatusResponse` (`get_inbox_status`)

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
      "last_message_preview": "[voice, 12s]"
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
  "last_human_message_at": 1795974000,
  "daemon_in_chat": false,
  "last_daemon_in_chat_at": 1795975100,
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

### `PacingHistoryResponse` (`get_pacing_history`, `v1.4`)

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
          "ends_with_question": true
        },
        {
          "msg_id": 401,
          "is_outgoing": true,
          "origin": "human",
          "timestamp": 1795974018,
          "char_len": 14,
          "ends_with_question": false
        },
        {
          "msg_id": 402,
          "is_outgoing": true,
          "origin": "daemon",
          "timestamp": 1795975100,
          "char_len": 19,
          "ends_with_question": false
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
  "bubbles": ["sec, checking on my laptop"],
  "payload": null,
  "up_to_msg_id": null,
  "mark_read": true,
  "patience": 0.65,
  "reply_to_msg_id": null,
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

### Outbound Job Statuses & Motor-Delay Boundary

- **Non-terminal:**
  `queued`, `in_progress`.
- **Terminal:**
  `sent`, `completed`, `aborted_human_takeover`, `aborted_new_message`, `cancelled`, `failed`.
- **Motor-delay & viewport-hold contract:**
  - Connectors do NOT add a pre-entry noticing delay (Envoy owns entry timing).
  - On `send_message`, length-scaled reading pause runs **only** when `unread_chars > 0` at job entry;
    when messages were already marked read (`unread_chars == 0`, e.g., via `early_read_before_llm` or an already-open live viewport), typing begins immediately.
  - When `mark_as_read` is invoked with `start_typing: true` and `hold_in_chat_sec > 0` (used by Envoy on active in-chat `early_read_before_llm` turns), the connector waits `typing_delay_sec` (default `0.5s` when omitted; Envoy injects a char-scaled read/think beat in `v1.3`) before refreshing `typing` while holding the viewport open, seamlessly hands off to the subsequent `send_message` without cancel flicker (cancelling any pending delay if `send_message` arrives earlier), and emits a best-effort typing cancel if the viewport closes via `leave_chat`, `cancel_outbound_jobs`, hold expiry, or `human_takeover` without sending a message.
  - When `send_message` includes `typing_credit_sec > 0` (runner-injected elapsed in-chat LLM time), the connector credits that duration against the first bubble's computed typing duration down to a bounded motor floor (`0.3s`), leaving subsequent bubbles untouched.
  - When `hold_in_chat_sec > 0` is passed on `send_message`, `send_reaction`, or `mark_as_read`, the connector keeps `in_chat` open (with reactive `0.1–0.3s` live-viewport read acks) starting at exact job completion, bounded by a connector safety ceiling (e.g., `300s`), paused/extended while the peer is actively typing, and preempted immediately by `human_takeover`, `cancel_outbound_jobs`, another chat acquiring viewport focus, or `leave_chat`.
  - When `in_chat` closes and no jobs remain active/queued, offline teardown uses Envoy's `offline_delay_sec` (defaulting to a bounded safety fallback if omitted) and still honors `!owner_active_recently`.
- **Takeover race invariant:**
  if a Soft-Stall job ends in `aborted_human_takeover`, Envoy MUST treat it as a clean silent abort (skip local pause and skip owner alert).
- **Partial-send visibility:**
  if a multi-bubble job aborts mid-delivery due to a new peer message, the connector populates `aborted_draft` (`job_id`, `status`, `sent_bubbles`, `unsent_bubbles`) on the next `peer_message` webhook and `last_aborted_draft` on `read_chat`.

---

## 7. HTTP Binary Media Download & Media Taxonomy

Envoy evaluates media policies strictly on webhook / `read_chat` metadata **before** fetching any attachment bytes.
When downloading an approved attachment or escalation thumbnail, Envoy calls `GET /media/dialog/{msg_id}` (or `?thumb_only=true`) against the connector base URL with `Authorization: Bearer <dialog_mcp_token>`.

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
| `404` | `message_not_found`, `message_deleted`, `no_media`, `media_unavailable` |
| `413` | `media_too_large` (Envoy also enforces its own streaming byte cap) |
| `415` | `media_type_unsupported` |
| `503` | `adapter_unavailable` |

### `v1` Normalized `media_type` Values

`photo`, `sticker` (static vs. `.tgs`/`.webm` animated), `voice`, `audio`, `video_note`, `video`, `gif`, `document`.
Unknown values fall back to the policy's `unknown_media_action`.

---

## 8. Planned `v2` Multi-Messenger Evolution (Non-Normative)

`v1` reflects the current live wire format implemented by `tg-cadence` and consumed by Envoy.
To support one Envoy instance serving multiple heterogeneous messengers concurrently (for example, Telegram, WhatsApp, Signal, Slack, or Matrix), a future `v2` revision is planned with:

- **Opaque string identifiers:**
  `chat_id` and `msg_id` as strings rather than positive integers, plus opaque sync cursors instead of assuming monotonic integer `msg_id` ordering.
- **Explicit connector / channel identity:**
  `channel` / `connector_id` scoping so one Envoy instance routes webhooks, policies, external memory scopes (`<channel>_dm_<chat_id>`), and missions across multiple connectors without ID collisions.
- **Messenger-neutral HTTP surface:**
  generic webhook path (`POST /webhooks/cadence/{connector_id}`), generic media headers (`X-Cadence-Media-Type`, `X-Cadence-Thumb`), and connector-advertised optional capability flags (for example, synchronous send without `get_job_status` polling, or optional `send_reaction` / `edit_message` / `get_style_profile`).
