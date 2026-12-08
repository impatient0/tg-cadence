---
description: Removes mutable per-contact policy columns and contact-admin surfaces from tg-cadence, adopts static transport visibility and write fuses, rebrands admin tokens to control with caller-scoped mint_dialog_token, adds cancel_outbound_jobs and last_human_message_at, and cuts over to Cadence Protocol v1.2.
---

# ADR 0006: Mechanical Transport Boundary, Static Visibility Fuses, and Cadence Protocol `v1.2`

## Status

Accepted (supersedes the mutable per-contact `tags`, `external_peer_id`, `ignored`, `allow_write`, `autonomy_paused`, `typing_patience`, `update_contact`, `pause_autonomy`, `WEBHOOK_ONLY_ALLOW_WRITE`, `v1.1` webhook token/policy fields, and `"admin"` token-mode sections of [ADR 0002](0002-domain-boundary-and-contact-model.md), [ADR 0003](0003-dual-mcp-surfaces-and-hmac-tokens.md), [ADR 0004](0004-humanizer-cadence-and-debounced-webhooks.md), and [ADR 0005](0005-cross-repo-delay-boundary-and-style-stratification.md); `human_active_in_chat_recently` suppression of `peer_message`/`peer_typing` and `human_takeover` fields in §4 superseded by [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.6`).

## Context

Following [ADR 0005](0005-cross-repo-delay-boundary-and-style-stratification.md), standalone `tg-cadence` operation without Envoy is a non-goal, yet six mutable per-chat policy columns remained in `contacts` (`tags_json`, `external_peer_id`, `ignored`, `allow_write`, `autonomy_paused` + `autonomy_paused_reason`, and `typing_patience`).
Those columns duplicated Envoy's policy engine, created a live contradiction between Envoy's `shadow_draft` mode and `tg-cadence`'s `allow_write` firewall, forced `typing_patience` to round-trip across services with mismatched defaults (`0.85` vs. `0.65`), kept `external_peer_id` (an external memory peer ID) inside a single messenger daemon, and required the owner control plane to hold a privileged `tg-cadence` `admin` token just to manage contact tags and unpauses.

## Decision

### 1. Pure Mirror `contacts` Table & Idempotent Rebuild Migration

`tg-cadence` reduces `contacts` in `src/tg_cadence/db.py` strictly to factual Telegram mirror state:

```sql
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
```

- `last_human_message_at` records the Unix epoch seconds of the latest `origin == 'human'` outgoing message in `chat_id` (untouched by read receipts), allowing Envoy to reconcile offline manual owner replies (`last_human_message_at > paused_at`) deterministically after restarts.
- `SqliteStore._migrate_schema` idempotently rebuilds pre-`v1.2` `contacts` tables (preserving `chat_id`, `username`, `display_name`, `read_inbox_max_id`, `last_human_activity_at`, `created_at`, and `updated_at`), backfills `last_human_message_at` from `SELECT MAX(timestamp) FROM messages WHERE chat_id = contacts.chat_id AND origin = 'human'`, and drops the 7 retired columns (`tags_json`, `external_peer_id`, `ignored`, `allow_write`, `autonomy_paused`, `autonomy_paused_reason`, `typing_patience`).
- `DEFAULT_ALLOW_WRITE`, `WEBHOOK_ONLY_ALLOW_WRITE`, `update_contact`, and `tg-cadence contact set` are removed (retaining `tg-cadence contact list` for mirror inspection and keeping `DEFAULT_TYPING_PATIENCE` strictly as a fallback when an outbound write omits `patience`).

### 2. Static Config-Only Transport Visibility & Write Fuses

Mutable per-chat policy flags are replaced by three static configuration fuses in `Settings` (`src/tg_cadence/config.py`, `.env` / `config.toml`, never mutable over MCP):

- **`DENYLISTED_CHAT_IDS: list[int] = []`:**
  Hard non-ingest privacy blocklist enforced identically to immutable `777000`, `42777`, `me.id`, and non-allowlisted bots across Telethon ingestion, SQLite queries, HTTP `/media/*`, MCP auth, and webhooks.
- **`ALLOWED_CHAT_IDS: list[int] | None = None`:**
  Optional static visibility/ingestion whitelist;
  when unset or blank (`None`), all non-denylisted private chats are visible, and when set to a non-empty list of positive chat IDs, `tg-cadence` strictly ingests, indexes, and exposes only those chats (with immutable + configured denylists always taking precedence).
  Non-visible chats outside `ALLOWED_CHAT_IDS` fail closed with `chat_not_allowed` (`403` on auth/media or `[chat_not_allowed]` on write policy checks).
- **`READ_ONLY_MODE: bool = False`:**
  Global transport write kill switch that fails closed on all outbound write tools (`send_message`, `send_reaction`, `edit_message`, `delete_message`, `mark_as_read`) with `[read_only_mode]` while keeping mirroring, reads, and webhooks operational.

### 3. Token Mode Rebrand (`"control"`) & Caller-Scoped `mint_dialog_token`

- Rebrand `TokenMode` in `src/tg_cadence/models.py`, `src/tg_cadence/auth.py`, `src/tg_cadence/mcp_server.py`, and `src/tg_cadence/cli.py` from `Literal["ro", "rw", "admin"]` to **`Literal["ro", "rw", "control"]`** (`ro < rw < control`; CLI: `tg-cadence token mint --chats '*' --mode control`).
- `mint_dialog_token(chat_id, mode="ro", ttl_sec=None)` on `/mcp` requires `mode == "control"`, validates chat visibility and existence in the mirror (`[contact_not_found]`, `[denylisted_chat]`, `[chat_not_allowed]`), and mints a single-chat token with the caller-requested `mode` (`"ro"` or `"rw"`, defaulting fail-closed to `"ro"`).

### 4. Cadence Protocol `v1.2` Webhooks, Mechanical `cancel_outbound_jobs`, & Slim Payloads

`tg-cadence` implements the vendored Cadence Protocol `v1.2` specification at [`docs/cadence-protocol.md`](../cadence-protocol.md):

- **Mechanical `cancel_outbound_jobs` replacing `pause_autonomy`:**
  Register `cancel_outbound_jobs(reason=None)` on `/mcp/dialog` (requiring `mode in {"rw", "control"}`) and `cancel_outbound_jobs(chat_id, reason=None)` on `/mcp` (requiring `mode == "control"`), draining queued jobs, aborting any active job, closing any open viewport hold, and returning `CancelOutboundJobsResponse` (`status: "cancelled"`, `chat_id`, `cancelled_jobs`, `closed_viewport`) without mutating any persistent pause flag.
- **Tokenless, policy-free `peer_message` webhooks:**
  Suppress `peer_message` and `peer_typing` only on visibility blocks (denylist / `ALLOWED_CHAT_IDS`) and `human_active_in_chat_recently`, and suppress `human_takeover` only on visibility blocks.
  Omit `tags`, `external_peer_id`, `allow_write`, `typing_patience`, `dialog_mcp_url`, and `dialog_mcp_token` from `peer_message`.
  Emit `"outgoing_message"` or `"read_receipt"` in `human_takeover.trigger_reason`.
- **Slim read surfaces:**
  Remove `tags`, `external_peer_id`, `allow_write`, `ignored`, `autonomy_paused`, `autonomy_paused_reason`, and `typing_patience` from `ContactRecord`, `InboxDialogSummary`, and `ReadChatResponse`, remove `tags` and `include_ignored` filters from `get_inbox_status`, and expose `last_human_message_at` on `ContactRecord`, `InboxDialogSummary`, and `ReadChatResponse`.
- **Mechanical `check_write_policy`:**
  Fail closed on `READ_ONLY_MODE` (`read_only_mode`), immutable + configured denylist (`denylisted_chat`), `ALLOWED_CHAT_IDS` exclusion (`chat_not_allowed`), missing contact row (`contact_not_found`), and active human takeover (`human_takeover_active`), while keeping the daemon-only mutation firewall (`edit_message` / `delete_message`) intact.

## Rejected Alternatives

- **Keeping mutable per-chat `allow_write`, `tags`, or `autonomy_paused` columns in `tg-cadence`:**
  Rejected because Envoy is the single consumer and control plane;
  retaining mutable policy state in `tg-cadence` forces dual-SQLite proxy logic and breaks `shadow_draft` token isolation.
- **Static `WRITE_ALLOWLIST_CHAT_IDS` instead of visibility `ALLOWED_CHAT_IDS`:**
  Rejected because a write-only allowlist duplicates Envoy policy and is awkward when fail-closed or pointless when fail-open, whereas optional `ALLOWED_CHAT_IDS` cleanly enforces hard non-ingest transport visibility alongside `DENYLISTED_CHAT_IDS` and global `READ_ONLY_MODE`.
- **Folding job cancellation into `leave_chat` instead of adding `cancel_outbound_jobs`:**
  Rejected because `leave_chat` is an idle viewport-hold trimmer (no-op when not in chat), whereas job cancellation is a distinct destructive abort needed on both `/mcp/dialog` and `/mcp`.
- **Retaining `dialog_mcp_token` inside `peer_message` webhooks:**
  Rejected to keep raw webhooks credential-free and avoid minting tokens for chats Envoy ignores at ingress.

## Consequences

`tg-cadence` becomes a strictly mechanical MTProto mirror, static safety fuse, and motor executor with a clean 8-column `contacts` table, zero per-chat policy state, zero admin contact-CRUD endpoints, and full Cadence Protocol `v1.2` compliance.
