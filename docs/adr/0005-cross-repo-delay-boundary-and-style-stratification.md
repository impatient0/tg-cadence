---
description: Moves burst debouncing and presence lifecycle out of tg-cadence into Envoy, adopts raw inbound webhooks and Envoy-parameterized viewport holds plus leave_chat, removes standalone tg-cadence dual-mode maintenance, and stratifies StyleProfile sample_turns across turn shapes and session time gaps.
---

# ADR 0005: Cross-Repo Delay Boundary, Raw Inbound Webhooks, Viewport Holds, and Stratified `StyleProfile` Sampling

## Status

Accepted (supersedes the sliding-window debounce webhook and hardcoded noticing/reading/offline-teardown sections of [ADR 0004](0004-humanizer-cadence-and-debounced-webhooks.md) and refines `StyleProfile` sampling from [ADR 0002](0002-domain-boundary-and-contact-model.md) and [ADR 0003](0003-dual-mcp-surfaces-and-hmac-tokens.md); `v1.1` webhook policy/token fields, `pause_autonomy` hold preemption, and `"admin"` token mode in §1–2 superseded by [ADR 0006](0006-mechanical-transport-and-static-visibility-fuses.md); `human_active_in_chat_recently` suppression of `peer_message` and `peer_typing` superseded by [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.6`; §3 legacy `descriptors`, `sample_turns`, `max_samples`, and `STYLE_SAMPLE_TURNS` superseded by [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.7`–`v1.8` `metrics` and gap-bounded multi-turn `candidates`).

## Context

Live end-to-end verification with Envoy revealed that splitting behavioral timing across `tg-cadence` and Envoy caused stacked two-layer jitter (`8–15s` `tg-cadence` burst debounce + Envoy pickup delay + LLM inference + `1.5–4.0s` noticing delay + `1.5–15.0s` reading pause) and broke conversational continuity because `Humanizer` closed `in_chat` immediately after every outbound job and enforced a hardcoded `15–40s` offline teardown.
In addition, standalone `tg-cadence` use without Envoy is explicitly a **non-goal** (the early burner VPS smoke-test setup has served its purpose and is retired), so maintaining dual `incoming_burst` and raw webhook modes or dual presence lifecycles adds unnecessary complexity.
Finally, index-spaced `StyleProfile` `sample_turns` selection in `src/tg_cadence/db.py` could over-sample repetitive short acknowledgements or cluster inside a single recent conversation thread.

## Decision

### 1. Raw Inbound Webhook Stream (Replacing `incoming_burst` & Debounce)

`tg-cadence` implements the canonical Cadence Protocol `v1.1` wire specification vendored at [`docs/cadence-protocol.md`](../cadence-protocol.md):
- Delete the sliding-window burst debounce coordinator (`_PendingBurst`, `compute_debounce_bounds`, `DEBOUNCE_BASE_MIN_SEC`, `DEBOUNCE_BASE_MAX_SEC`, `DEBOUNCE_TYPING_EXTEND_SEC`, `DEBOUNCE_MAX_WAIT_SEC`) from `src/tg_cadence/webhook.py` and `src/tg_cadence/config.py`.
- Emit three immediate V2-signed events (`X-Webhook-Timestamp` + `X-Webhook-Signature-V2`) to `WEBHOOK_URL`:
  1. `peer_message` — emitted immediately on every non-suppressed incoming peer message or gated on-screen peer edit (`origin == "peer"`), carrying `message` (with `edited` and `previous_text`), `unread_count`, `daemon_in_chat`, `last_daemon_in_chat_at`, `aborted_draft`, contact metadata, `dialog_mcp_url`, and `dialog_mcp_token`, while **omitting `style_profile`** so Envoy fetches it once per cold-start session via `/mcp/ro` `get_style_profile`.
  2. `peer_typing` — edge-triggered and throttled typing signal (`typing: true|false`, `expires_in_sec`) wired from `TelegramAdapter._on_raw_user_typing` (emitting on typing start, at most once every `~4s` while continuing, and immediately on `SendMessageCancelAction`) for non-suppressed chats.
  3. `human_takeover` — per-chat coalesced/throttled push (`chat_id`, `trigger_reason`, `last_human_activity_at`) emitted when manual owner activity occurs in a non-denylisted, non-ignored chat so Envoy immediately zeroes `focus` and cancels pending timers.
- Retain fail-closed `WEBHOOK_SECRET` validation and pre-flight suppression (`ignored`, `autonomy_paused`, `human_active_in_chat_recently`, `webhook_only_allow_write`).

### 2. Thin Motor-Only `Humanizer`, Survival-Sampled Viewport Holds, & `leave_chat`

`tg-cadence` retains all hard transport safety invariants (OTP/system denylist, `check_write_policy`, `check_mutation_policy`, unconditional `aborted_human_takeover`, global single-focus viewport lock `len(open_chats) <= 1`, reactive `0.1–0.3s` live-viewport read acks, sticky typing `380–520` CPM, inter-bubble pauses, `1.0s` motor-commit inertia, `FloodWaitError` backoff, and `!owner_active_recently` guard on `offline=True`), while transferring behavioral timing ownership to Envoy:
- **Zero pre-entry noticing delay:**
  Remove `NOTICING_DELAY` (`1.5–4.0s`) from `JobContext.enter_in_chat`;
  Envoy owns entry timing.
- **Unread-gated reading pause:**
  Run `compute_reading_pause(unread_chars)` on `send_message` **only** when `unread_chars > 0` at job entry;
  when messages were already read (`unread_chars == 0`, e.g., via Envoy `early_read_before_llm` or an already-open live viewport), skip the reading pause and start motor typing immediately.
- **Envoy-parameterized post-job viewport hold & offline delay:**
  Accept optional `hold_in_chat_sec: float | None` (clamped to a hard daemon safety ceiling, e.g., `MAX_HOLD_IN_CHAT_SEC = 300.0`) and `offline_delay_sec: float | None` on `send_message`, `send_reaction`, and `mark_as_read` (both `/mcp` and `/mcp/dialog`).
  When `hold_in_chat_sec > 0`, `Humanizer` keeps `in_chat` open with reactive `0.1–0.3s` live-viewport `✓✓` starting at exact job completion (including for `mark_as_read` so Envoy's `early_read_before_llm` stays open during LLM inference), pauses/extends the hold timer while `adapter.is_typing(chat_id)` is true (within the safety ceiling), and preempts it immediately on `human_takeover`, `pause_autonomy`, another chat acquiring global viewport focus, or shutdown.
  When `in_chat` closes and zero jobs remain active or queued, schedule conditional `UpdateStatusRequest(offline=True)` after `offline_delay_sec` (falling back to a bounded default when omitted), still guarded by `!owner_active_recently`.
- **Optional runner-internal `leave_chat(after_sec=0.0, offline_delay_sec=None)` and in-chat typing overlap:**
  Register `leave_chat` on `/mcp` (with `chat_id`) and `/mcp/dialog` (bound to single-chat token, requiring `mode in ("rw", "admin")`) to trim or close an active viewport hold early (cancelling any active pre-send typing indicator when Envoy's `early_read_before_llm` turn resolves to `noop`);
  it is a safe no-op when `chat_id` is not currently held open.
  Accept optional runner-injected `start_typing: bool = False` on `mark_as_read` (refreshing sticky typing after a `0.5s` beat during the hold without cancel flicker on handoff to `send_message`) and `typing_credit_sec: float | None = None` on `send_message` (crediting bubble 0 typing down to a `0.3s` floor).

### 3. Stratified `StyleProfile` `sample_turns` & Optional `max_samples`

Update `SqliteStore.get_style_profile` (`src/tg_cadence/db.py`) while keeping the `StyleProfile` wire schema backward-compatible:
- Preserve authentic owner turn inclusion from [ADR 0002](0002-domain-boundary-and-contact-model.md):
  `origin = 'human'` plus pre-daemon historical backfill `origin = 'unknown'` not present in `outbound_jobs.sent_msg_ids_json`, permanently excluding `origin = 'daemon'`.
- Track turn timestamps during `_segment_owner_turns` and stratify `_select_style_sample_turns` across:
  1. **Turn shape buckets:**
     `short_single` (1 bubble, `<= 25` chars), `medium_single` (1 bubble, `26–120` chars), `multi_bubble` (`>= 2` bubbles), and `long_substantive` (1 bubble `> 120` chars or total turn `> 150` chars), balancing prompted replies (`peer_prompt is not None`) against unprompted openers (`peer_prompt is None`).
  2. **Conversation-session time gaps:**
     cluster turns separated by `>= 1h` gaps and cap per-session draws before spilling over so a single recent thread cannot monopolize all samples, while preserving recency preference (~60% recent / ~40% older sessions) and single-bubble exact-text deduplication.
- Add `STYLE_SAMPLE_TURNS` in `Settings` (default `8`, range `3..20`) and accept optional `max_samples: int | None = None` on `SqliteStore.get_style_profile` and MCP `get_style_profile(chat_id, max_samples=None)` (`/mcp` and `/mcp/ro`).

## Rejected Alternatives

- **Maintaining a dual `WEBHOOK_MODE=debounced|raw` fallback for standalone use:**
  Rejected because standalone `tg-cadence` without Envoy is a non-goal;
  retiring `incoming_burst` removes ~250 lines of dead debounce state.
- **Distributed `enter_chat` / `leave_chat` leases with Envoy heartbeat renewal:**
  Rejected because `Humanizer` runs multi-bubble typing asynchronously and Envoy does not know exact send-completion time without polling or a 4th webhook;
  Envoy-parameterized `hold_in_chat_sec` / `offline_delay_sec` plus optional `leave_chat` avoids leases, starts cleanly at exact send completion, and auto-expires safely if Envoy crashes.
- **Restricting `StyleProfile` strictly to `origin = 'human'` (excluding historical `origin = 'unknown'` backfills):**
  Rejected because freshly backfilled pre-daemon threads store authentic owner history with `origin = 'unknown'` until live manual replies accumulate;
  excluding `origin = 'daemon'` and `outbound_jobs.sent_msg_ids_json` already prevents self-poisoning.

## Consequences

`tg-cadence` becomes a leaner, more deterministic MTProto transport and motor executor with zero behavioral debounce logic, exact post-send viewport continuity for Envoy's probabilistic `focus` engine, and higher-diversity authentic owner style samples.
