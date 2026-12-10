# `tg-cadence`

`tg-cadence` is a single-process, self-hosted Python 3.12+ (`asyncio`) Telegram DM daemon and Model Context Protocol (MCP) server built on MTProto (`telethon`) and SQLite (`WAL` + `FTS5`).
It serves as the mechanical Cadence Protocol `v1.8` transport connector underneath Envoy—mirroring private Telegram conversations, executing humanized outbound MTProto cadence, and enforcing static safety fuses and capability-scoped token isolation.

---

## Core Capabilities

- **Passive, Zero-Receipt Mirroring:**
  Captures incoming and outgoing private Telegram DMs (including live edits, reactions, soft-deletes, and factual `last_human_message_at` timestamps) into a local SQLite database (with startup dialog sync, lazy historical backfill, and `trigram` FTS5 search) without ever sending implicit read receipts.
- **Humanized Outbound Cadence & Guarded Self-Correction:**
  Per-chat FIFO workers manage a unified `in_chat` viewport lifecycle (online transitions, automatic viewport read receipts with instant `0.1–0.3s` live in-chat acks, reading pauses scaled to unread message length, sticky `SetTypingRequest` multi-bubble typing at configurable `380–520 CPM`, `send_reaction`, `send_sticker`, guarded `edit_message` / `delete_message` restricted to recent `origin == 'daemon'` turns, `leave_chat` and `cancel_outbound_jobs` viewport controls, unconditional human-takeover collision aborts, and conditional offline teardown).
- **Dual MCP Surfaces, Authenticated Media Routes, & Stateless HMAC Capability Tokens:**
  - `/mcp` and read-only `/mcp/ro`:
    Multi-chat surfaces for Envoy's connector—`/mcp` exposes `mint_dialog_token(chat_id, mode="ro"|"rw", ttl_sec=...)`, `cancel_outbound_jobs`, the synchronous owner-initiated `send_human_message`, and `chat_id`-addressed read/write tools, while `/mcp/ro` exposes strictly read-only tools (`get_inbox_status` with opt-in `volume_window_days`, `read_chat`, `search_chat_history`, `get_job_status`, `get_style_profile`, `get_message_media`, plus `/mcp/ro`-only `get_sticker_emoji_context` and plaintext-free `get_pacing_history`).
  - `/mcp/dialog`:
    Single-dialog surface for isolated per-chat Envoy dialog actors—`get_inbox_status`, `get_style_profile`, `get_sticker_emoji_context`, `get_pacing_history`, `mint_dialog_token`, and `send_human_message` are omitted, no tool accepts a `chat_id` argument, and `chat_id` + capability `mode` (`ro` vs. `rw`) are bound server-side from a short-lived HMAC Bearer token.
  - `/media/{chat_id}/{msg_id}`, `/media/dialog/{msg_id}`, and `/media/sticker/{sticker_id}` (plus `get_message_media` MCP tool):
    On-demand, zero-read-receipt media byte and thumbnail retrieval backed by a bounded private disk cache and hard size ceilings (`MEDIA_MAX_BYTES` / `MEDIA_MCP_MAX_BYTES`) ([ADR 0002](docs/adr/0002-domain-boundary-and-contact-model.md), [ADR 0003](docs/adr/0003-dual-mcp-surfaces-and-hmac-tokens.md)).
- **Immutable OTP Guard & Static Transport Safety Fuses:**
  Blocks Telegram OTP/service chats (`777000`, `42777`), `Saved Messages`, and non-allowlisted bots unconditionally, and enforces operator-configured static fuses (`DENYLISTED_CHAT_IDS`, optional `ALLOWED_CHAT_IDS`, and `READ_ONLY_MODE`) across ingestion, SQLite queries, `/media/*`, MCP endpoints, webhooks, and outbound writes ([ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)).
- **Raw Inbound Webhooks & Stratified Style Sampling:**
  Emits dual-signed, tokenless raw inbound webhooks (`peer_message`, `peer_typing`, `human_takeover`) immediately on MTProto events, plus single-attempt best-effort `daemon_activity` motor-phase telemetry pushes (`X-Tg-Cadence-Signature` + replay-protected V2 `X-Webhook-Timestamp` / `X-Webhook-Signature-V2`), delegating all turn-coalescing, macro-pacing, per-chat policy/access control, and scoped dialog token minting to Envoy ([ADR 0005](docs/adr/0005-cross-repo-delay-boundary-and-style-stratification.md), [ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)).

---

## End-to-End Ecosystem Fit

`tg-cadence` contains **zero** embedded LLM calls, **zero** secondary Telegram bots, and **zero** mutable per-chat behavioral policy state ([ADR 0002](docs/adr/0002-domain-boundary-and-contact-model.md), [ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)).
Instead, it acts as the stateful MTProto transport and mechanical capability firewall underneath Envoy:

1. **Envoy Control-Plane Connector (`/mcp` with `control` token & `/mcp/ro` with `ro` token):**
   Receives raw inbound webhooks, resolves per-chat access `mode`, tags, pause state, and external memory mapping from its own database, mints least-privilege `/mcp/dialog` tokens (`ro` vs. `rw`), pulls `get_style_profile` / `get_inbox_status` / `read_chat`, and cancels outbound jobs when pausing a chat.
2. **Isolated Per-Dialog Envoy Actors (`/mcp/dialog` with single-chat `ro` or `rw` token):**
   Interact strictly with one bound `chat_id` without ever seeing other chats, global tools, or `MCP_SECRET`, while Envoy manages 4-block prompt caching, long-term memory, media processing, and probabilistic pacing.
3. **Owner Control Plane (via Envoy `/mcp`):**
   Manages contact settings, tags, pause/resume, shadow drafts, escalations, digests, and missions through Envoy's Owner Control Protocol rather than mutating `tg-cadence` directly.

---

## Package & CLI Layout

```text
tg-cadence/
├── pyproject.toml
├── .env.example
├── src/
│   └── tg_cadence/
│       ├── __init__.py
│       ├── config.py       # Pydantic v2 settings (.env / config.toml)
│       ├── models.py       # MCP input/output schemas & domain models
│       ├── auth.py         # Stateless HMAC-SHA256 capability token codec & ASGI middleware
│       ├── db.py           # Async SQLite (WAL + trigram FTS5) store & queries
│       ├── tg_client.py    # Telethon lifecycle, 777000/bot/self filter, backfill & trackers
│       ├── humanizer.py    # Per-chat FIFO outbound queues, typing cadence & abort state machine
│       ├── webhook.py      # Raw inbound webhook dispatcher (peer_message, peer_typing, human_takeover, daemon_activity)
│       ├── mcp_server.py   # Dual MCPServer surfaces (/mcp, /mcp/ro, /mcp/dialog) & /media routes
│       └── cli.py          # CLI entrypoints: auth, serve, backfill, contact, token
├── data/                   # Git-ignored runtime state: telegram.session (0600), messages.db
└── tests/
```

### CLI Commands

- `tg-cadence auth` — Interactive one-time Telethon login creating `data/telegram.session` with `chmod 600`.
- `tg-cadence serve [--host HOST] [--port PORT]` — Runs the single-process Telethon client, SQLite mirror, humanizer workers, raw inbound webhook dispatcher, and Uvicorn `MCPServer` HTTP app (`127.0.0.1:8765`).
- `tg-cadence token mint --chats '*' --mode control|ro|rw [--ttl-sec N]` — Mints stateless HMAC Bearer tokens.
- `tg-cadence contact list [--json]` — Lists mirrored contacts (display name, username, unread state, and `last_human_message_at`).
- `tg-cadence backfill <chat_id> [--limit 2000]` — Deep-indexes historical messages for a conversation into SQLite FTS5 without marking messages read.

---

## Documentation

- [`AGENTS.md`](AGENTS.md) — Engineering rules, domain invariants, and verification gates.
- [`docs/cadence-protocol.md`](docs/cadence-protocol.md) — Vendored Cadence Protocol `v1` (currently `v1.8`) wire specification (canonical source owned by Envoy; `tg-cadence` is the `v1` reference connector implementation).
- [`docs/adr/README.md`](docs/adr/README.md) — Architecture Decision Records covering the SQLite schema, dual MCP surfaces, HMAC tokens, humanizer state machine, raw webhooks, and static transport fuses.
- [`docs/backlog.md`](docs/backlog.md) — Actionability-tiered engineering backlog.

---

## License & Disclaimer

Licensed under the [Apache License 2.0](LICENSE).

`tg-cadence` connects to Telegram over MTProto using a personal account (`telethon`).
Users are solely responsible for complying with Telegram's Terms of Service and applicable laws when operating this software.
