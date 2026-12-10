---
description: Specifies the dual multi-chat (/mcp, /mcp/ro) and chat_id-free single-dialog (/mcp/dialog) MCPServer HTTP surfaces and stateless HMAC capability tokens.
---

# ADR 0003: Dual MCP Surfaces and Stateless HMAC Capability Tokens

## Status

Accepted (`get_style_profile` `max_samples`, viewport-hold parameters, and `leave_chat` refined by [ADR 0005](0005-cross-repo-delay-boundary-and-style-stratification.md); `"admin"` token mode, webhook-embedded dialog tokens, `update_contact`, `pause_autonomy`, and per-contact policy fields superseded by [ADR 0006](0006-mechanical-transport-and-static-visibility-fuses.md); `/mcp/ro` `get_pacing_history`, `volume_window_days`, and `get_sticker_emoji_context`, `/mcp` `send_human_message`, structured per-bubble `send_message(bubbles=...)`, `send_sticker`, and `/media/sticker/{sticker_id}` refined in [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.4`–`v1.8`).

## Context

`tg-cadence` serves two fundamentally different classes of MCP clients:
1. **Multi-chat owner & digest sessions** (the owner's control-plane assistant and scheduled digest workers), which inspect inbox-wide state across many dialogs.
2. **Isolated per-dialog DM agents**, which handle a single external interlocutor and must never discover, read, search, or message any other conversation even under prompt injection, nor risk corrupting 10-digit `chat_id` integers in tool arguments.

At the same time, introducing stateful token tables, database revocation CRUD, or per-contact manual token provisioning would create unnecessary operational friction whenever a new person sends a DM.

## Decision

### 1. Stateless HMAC-SHA256 Capability Tokens

Every HTTP request to `tg-cadence` MCP routes must carry `Authorization: Bearer <token>`, verified by ASGI middleware using a single server secret (`MCP_SECRET` in `.env`, minimum 32 bytes):
- **Wire format:**
  `<payload_b64url>.<sig_b64url>`, where `sig_b64url = base64url_nopad(hmac_sha256(MCP_SECRET, payload_b64url))`, verified in constant time via `hmac.compare_digest`.
- **Payload JSON schema:**
  ```json
  {
    "chats": "*",
    "mode": "ro",
    "exp": 1763856000
  }
  ```
  - `chats`:
    Either `"*"` (all non-denylisted chats) or a non-empty list of integer `chat_id` values (e.g., `[123456789]`).
  - `mode`:
    `"ro"` (read-only), `"rw"` (read + humanized write/pause on permitted chats), or `"admin"` (full access including contact metadata/policy updates and unpausing).
  - `exp`:
    Optional integer Unix timestamp in seconds (`null` for long-lived local service tokens minted for control-plane or digest services).
- **Intersection invariant:**
  A token with `mode: "rw"` or `"admin"` **never** bypasses `contacts.allow_write == 0`, `contacts.ignored == 1`, `contacts.autonomy_paused == 1`, or `human_active_in_chat_recently` during any outbound write tool (`send_message`, `send_reaction`, `edit_message`, `delete_message`, or `mark_as_read`);
  both token capability and database state must allow the write.
- **Minting paths:**
  1. `tg-cadence token mint --chats '*' --mode admin|ro|rw [--ttl-sec N]` prints tokens for static agent configs.
  2. When firing an incoming burst webhook ([ADR 0004](0004-humanizer-cadence-and-debounced-webhooks.md)), `tg-cadence` automatically mints a short-lived single-chat token (`chats: [chat_id]`, `mode: "rw"` if `allow_write == 1` else `"ro"`, `exp: now + DIALOG_TOKEN_TTL_SEC`, default `900` seconds) inside the webhook payload so external DM runners never need `MCP_SECRET`.
  3. An authenticated `admin` caller on `/mcp` can invoke `mint_dialog_token(chat_id, ttl_sec=None)` to mint a short-lived single-chat token (`chats: [chat_id]`, `mode: "rw"` if `allow_write == 1` else `"ro"`, `ttl_sec` defaulting to `DIALOG_TOKEN_TTL_SEC` and bounded to `1..86400` seconds) alongside `dialog_mcp_url` and exact `exp`, failing closed on unknown or ignored contacts while still issuing tokens for paused or active-takeover chats so read-only `/mcp/dialog` reconciliation works.

### 2. Dual `MCPServer` Surfaces on One Uvicorn App

`tg-cadence` mounts Streamable HTTP `MCPServer` (`mcp>=2.0,<3`, formerly `FastMCP`) surfaces backed by the same core service layer (bound to `127.0.0.1:8765` by default).
Together with `/media/dialog/{msg_id}` and the V2-signed burst webhooks ([ADR 0004](0004-humanizer-cadence-and-debounced-webhooks.md)), these surfaces implement the `v1` Cadence Protocol wire specification vendored at [`docs/cadence-protocol.md`](../cadence-protocol.md) (canonical authority: Envoy).

#### A. `/mcp` — Multi-Chat Surface (Owner Assistant & Digest Sweeper)
Requires a valid Bearer token (`chats == "*"` or `chat_id in chats`):
- `get_inbox_status(limit=20, cursor=None, unread_only=False, include_ignored=False, tags=None, chat_ids=None, since=None, include_preview=True, preview_chars=120)` (`readOnlyHint: true`)
  - Returns `owner_status`, `owner_active_recently`, `last_human_activity_at`, `dialogs` (each with `chat_id`, `display_name`, `username`, `tags`, `external_peer_id`, `allow_write`, `autonomy_paused`, `ignored`, `typing_patience`, `online_status`, `last_seen`, `is_typing`, `unread_count`, `has_pending_outbound`, `human_active_in_chat_recently`, `last_message_at`, `last_message_outgoing`, `last_message_origin`, `last_message_preview`), and `next_cursor`.
- `read_chat(chat_id, limit=30, before_msg_id=None, around_msg_id=None, after_msg_id=None)` (`readOnlyHint: true`)
  - Returns dialog metadata (including `autonomy_paused_reason` and `typing_patience`), live presence/typing, `unread_count`, `human_active_in_chat_recently`, in-memory daemon viewport focus state (`daemon_in_chat`, `last_daemon_in_chat_at` recording the Unix epoch seconds when the daemon last exited an active `in_chat` viewport for `chat_id`, or `null` if it has not exited one since startup), `active_outbound_job` (if `queued` or `in_progress`), `last_aborted_draft` (if the latest job after the last delivered message aborted), ordered `messages`, `has_more`, `next_before_msg_id`, and `next_after_msg_id`.
- `search_chat_history(chat_id, query, limit=10)` (`readOnlyHint: true`)
  - Scoped strictly to `chat_id`;
    returns matching messages with `msg_id`, `timestamp`, `origin`, `is_outgoing`, `text`, and `snippet` context suitable for follow-up `read_chat(around_msg_id=...)`.
- `get_job_status(job_id)` (`readOnlyHint: true`)
  - Enforces `job.chat_id` authorization against token `chats`.
- `get_style_profile(chat_id)` (`readOnlyHint: true`)
  - Returns `StyleProfile | null` (deterministic qualitative descriptors, `top_emojis`, `top_reactions`, and 5–8 recency-weighted asymmetrical `(peer_prompt, owner_bubbles)` authentic owner turns) strictly for the Main Owner Assistant and read-only drafting workflows;
    omitted from `read_chat` and from `/mcp/dialog` so per-dialog agents receive `style_profile` once in their webhook bootstrap context without repeated tool reinjection.
- `get_message_media(chat_id, msg_id, thumb_only=False)` (`readOnlyHint: true`)
  - Downloads raw media bytes (or largest JPEG preview when `thumb_only=true`) on demand up to `MEDIA_MCP_MAX_BYTES` (default `4 MiB`) without sending read receipts, returning a metadata `TextContent` JSON block plus `ImageContent` (`image/*`), `AudioContent` (`audio/*`), or `EmbeddedResource` (`BlobResourceContents` for other types), and surfacing `MediaDownloadError` reasons as `ToolError` prefixed with `[<reason>]`.
- `send_message(chat_id, text, mark_read=True, patience=None, reply_to_msg_id=None)` (`readOnlyHint: false`; requires `mode in ("rw", "admin")`, `text: str | list[str]`, optional `patience: float | None` in `0.0..1.0` overriding per-contact and daemon defaults)
- `send_reaction(chat_id, msg_id, emoji, mark_read=True, patience=None)` (`readOnlyHint: false`; requires `mode in ("rw", "admin")`, `emoji: str | None` where `None` or empty clears the reaction)
- `edit_message(chat_id, msg_id, text)` (`readOnlyHint: false`; requires `mode in ("rw", "admin")`, subject to the daemon ownership and `DAEMON_MUTATION_WINDOW_SEC` recency firewall)
- `delete_message(chat_id, msg_id)` (`readOnlyHint: false`; requires `mode in ("rw", "admin")`, subject to the daemon ownership and `DAEMON_MUTATION_WINDOW_SEC` recency firewall)
- `mark_as_read(chat_id, up_to_msg_id)` (`readOnlyHint: false`; requires `mode in ("rw", "admin")`)
- `pause_autonomy(chat_id, reason)` (`readOnlyHint: false`; requires `mode in ("rw", "admin")`)
- `update_contact(chat_id, tags=None, external_peer_id=None, allow_write=None, ignored=None, autonomy_paused=None, typing_patience=None, clear_typing_patience=False)` (`readOnlyHint: false`; requires `mode == "admin"`)
- `mint_dialog_token(chat_id, ttl_sec=None)` (`readOnlyHint: false`; requires `mode == "admin"`, returns `chat_id`, `mode`, `exp`, `dialog_mcp_url`, and `dialog_mcp_token` for an existing non-ignored contact, omitted from `/mcp/ro` and `/mcp/dialog`)

*(Companion read-only mount `/mcp/ro` exposes only the six `readOnlyHint: true` tools above so `ro` clients such as Digest Sweeper do not even receive write tool schemas in `tools/list`.)*

#### B. `/mcp/dialog` — Single-Dialog Surface (Per-Chat DM Agents)
Requires a Bearer token scoped to **exactly one** `chat_id` (`len(chats) == 1`):
- `get_inbox_status`, `get_style_profile`, `update_contact`, and `mint_dialog_token` are **not registered**.
- **No tool accepts a `chat_id` parameter**;
  the server injects `bound_chat_id = token.chats[0]` on every call:
  - `read_chat(limit=30, before_msg_id=None, around_msg_id=None, after_msg_id=None)`
  - `search_chat_history(query, limit=10)`
  - `get_job_status(job_id)` (verifies `job.chat_id == bound_chat_id`)
  - `get_message_media(msg_id, thumb_only=False)` (`readOnlyHint: true`, bounded by `MEDIA_MCP_MAX_BYTES`)
  - `send_message(text, mark_read=True, patience=None, reply_to_msg_id=None)` (requires `mode in ("rw", "admin")`)
  - `send_reaction(msg_id, emoji, mark_read=True, patience=None)` (requires `mode in ("rw", "admin")`)
  - `edit_message(msg_id, text)` (requires `mode in ("rw", "admin")`)
  - `delete_message(msg_id)` (requires `mode in ("rw", "admin")`)
  - `mark_as_read(up_to_msg_id)` (requires `mode in ("rw", "admin")`)
  - `pause_autonomy(reason)` (requires `mode in ("rw", "admin")`)

#### C. Authenticated HTTP Media Routes (`/media/{chat_id}/{msg_id}` and `/media/dialog/{msg_id}`)
To serve attachments larger than inline MCP base64 budgets (up to `MEDIA_MAX_BYTES`, default `20 MiB`) over raw HTTP while preserving the exact multi-chat vs. single-dialog isolation boundary:
- `GET /media/{chat_id}/{msg_id}?thumb_only=true|false` enforces Bearer token `authorize_chat` and the immutable denylist.
- `GET /media/dialog/{msg_id}?thumb_only=true|false` requires a single-dialog token (`bind_dialog_chat_id`, returning `403` on `*` or multi-chat tokens) and exposes no `chat_id` path segment.
- `GET /media/sticker/{sticker_id}?thumb_only=true|false` requires a wildcard (`chats: "*"`) Bearer token with `mode in ("ro", "control")` (returning `403` on `rw` or chat-scoped tokens), serves read-only mirrored sticker bytes (or static preview thumbnails for animated `.tgs`/`.webm` stickers when `thumb_only=true`) with `Cache-Control: private, max-age=86400`, `X-Tg-Cadence-Media-Type: sticker`, and `X-Tg-Cadence-Thumb: true|false`, and returns `404` (`sticker_not_found` or `media_unavailable`) when absent or unrenderable.
- Successful responses return `200 OK` with raw bytes, `Content-Type`, `Content-Length`, `Cache-Control: private, no-store`, `X-Tg-Cadence-Media-Type`, `X-Tg-Cadence-Thumb: true|false`, and a sanitized `Content-Disposition` header when `file_name` is present.
- Failures return structured JSON `{"error": <reason>, "detail": <detail>}` mapped deterministically to `400` (invalid `msg_id` or `thumb_only`), `403` (`denylisted_chat` or unauthorized chat), `404` (`message_not_found`, `message_deleted`, `no_media`, `media_unavailable`), `413` (`media_too_large`), `415` (`media_type_unsupported`), and `503` (adapter unavailable).

#### D. Shared Write & Mutation Guardrails
- **Capability guardrails for mutation and attachment actions:**
  `edit_message` and `delete_message` enforce a hard Python ownership and recency firewall on **both `/mcp` and `/mcp/dialog`** (checked at both enqueue and execution time):
  the target `(chat_id, msg_id)` must exist in SQLite, have `deleted_at IS NULL`, have `origin == 'daemon'`, and satisfy `now - timestamp <= DAEMON_MUTATION_WINDOW_SEC` (default `300s`) so neither prompt-injected per-dialog agents nor owner assistants can alter or erase human/peer history.
  Any future outbound attachment tool must confine reads to a dedicated staging directory jail so host files (`.session`, `.env`) can never be exfiltrated.
- **Machine-readable write-policy error format:**
  Whenever a write tool (`send_message`, `mark_as_read`, `edit_message`, `delete_message`, `send_reaction`, `pause_autonomy`) on `/mcp` or `/mcp/dialog` is rejected by the Python write or mutation firewall (`WritePolicyError`), the MCP `ToolError` message is prefixed with `[<reason>] ` corresponding to `WritePolicyReason` values (e.g., `[human_takeover_active]`, `[autonomy_paused]`, `[allow_write_disabled]`, `[contact_ignored]`, `[message_not_daemon_origin]`, `[mutation_window_expired]`) followed by the human-readable detail so external agents can branch deterministically without parsing prose (`mint_dialog_token` follows the same prefix convention for `[contact_not_found]` and `[contact_ignored]`).

## Rejected Alternatives

- **Unauthenticated localhost MCP:**
  Rejected because containerized deployments on a 24/7 VPS expose loopback/bridge ports to SSRF or sibling-process confused-deputy risks.
- **Single shared `/mcp` surface requiring `chat_id` arguments from per-dialog agents:**
  Rejected because exposing `get_inbox_status` or `chat_id` parameters to untrusted DM sessions risks cross-chat prompt-injection exfiltration and 10-digit integer hallucinations.
- **Database-backed OAuth / stateful token tables:**
  Rejected as unnecessary state bloat compared to 35 lines of stdlib HMAC verification.

## Consequences

Per-dialog agents operate inside a `chat_id`-free, single-conversation capability sandbox with zero database token state, while Digest Sweepers and Owner sessions share the same daemon safely according to least privilege.
