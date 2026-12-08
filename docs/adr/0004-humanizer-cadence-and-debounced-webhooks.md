---
description: Defines the per-chat humanized outbound state machine, human-takeover collision guard, conditional presence teardown, and typing-aware incoming burst webhook.
---

# ADR 0004: Humanized Outbound Cadence, Human-Takeover Guard, and Debounce Webhooks

## Status

Accepted (noticing delay, unconditional reading pause, fixed offline teardown, and sliding-window `incoming_burst` debounce in §3–4 superseded by [ADR 0005](0005-cross-repo-delay-boundary-and-style-stratification.md); per-contact `typing_patience`, `allow_write`, `ignored`, `autonomy_paused`, and `pause_autonomy` superseded by [ADR 0006](0006-mechanical-transport-and-static-visibility-fuses.md); `HUMAN_TAKEOVER_COOLDOWN_SEC` `5s` mechanical fuse default, `UpdateDraftMessage` takeover detection, structured per-bubble `bubbles`, and `daemon_activity` telemetry refined in [`docs/cadence-protocol.md`](../cadence-protocol.md) `v1.5`–`v1.6`).

## Context

For `tg-cadence` to stand in seamlessly for a human user on Telegram DMs, timing and presence behavior must avoid common bot tells:
- Instant read receipts or reading a 250-word message in 1.5 seconds before typing.
- Giant single-bubble walls of text when casual chats call for 2–3 short sequential bubbles, or conversely clamping 2-letter acknowledgments (`"ок"`, `"ща"`) to multi-second typing delays.
- Continuing to type and send a stale reply after either the peer sends a follow-up message **or** the human owner picks up their phone and replies directly (`origin = 'human'`).
- Conversely, exhibiting 100% deterministic deference (`patience == 1.0`) in every situation—real humans occasionally miss typing indicators, finish tapping Send when a peer message arrives in the final second of typing, and stop waiting altogether during urgent or heated exchanges.
- Leaving the owner's account `"online"` for Telegram's full ~5-minute server timeout after a brief automated reply (making `allow_write = 0` personal contacts feel ignored while the owner appears online), or conversely kicking the owner `"offline"` while they are actively using Telegram on their phone.
- Waking an external DM agent three separate times when a human contact sends a three-bubble thought over 12 seconds.

## Decision

### 1. Ephemeral Presence & Activity Trackers

`tg-cadence` maintains four lightweight in-memory trackers inside its single `asyncio` process:
1. **Peer typing tracker (`typing_until: dict[int, float]`):**
   `UpdateUserTyping` sets `typing_until[chat_id] = monotonic() + 6.0`.
2. **Daemon-sent message set (`daemon_sent_msg_ids`):**
   Bounded LRU set of `(chat_id, msg_id)` recorded synchronously as `client.send_message` or `client.edit_message` returns so `NewMessage(outgoing=True)` and `MessageEdited` listeners tag `origin = 'daemon'` vs. `origin = 'human'`, alongside a short-lived marker for daemon-initiated `send_read_acknowledge` calls.
3. **Global owner activity (`last_global_human_activity_at`):**
   Updated whenever a non-daemon outgoing message or non-daemon `UpdateReadHistoryInbox` event arrives in *any* chat;
   `owner_active_recently` is `True` within `OWNER_ACTIVE_WINDOW_SEC` (default `300s`).
4. **Per-chat human takeover (`last_chat_human_activity_at: dict[int, float]`):**
   Updated (and persisted to `contacts.last_human_activity_at`) whenever the owner manually sends a message or reads `chat_id` from another device;
   `human_active_in_chat_recently` is `True` within `HUMAN_TAKEOVER_COOLDOWN_SEC` (default `1200s` / 20 minutes).

### 2. Three-Layer `typing_patience` (`0.0..1.0`)

Deference to peer typing and mid-flight peer interruptions is governed by a probabilistic `patience` scalar in `[0.0, 1.0]` (`1.0` = always wait on peer typing up to timeout caps and always abort unsent bubbles on new peer messages outside motor-commit inertia; `0.0` = never wait on peer typing and never cancel queued bubbles on peer messages):
1. **Daemon default:**
   `DEFAULT_TYPING_PATIENCE` in `Settings` (default `0.85`).
2. **Per-contact override:**
   Nullable `contacts.typing_patience` configured via `update_contact` or `tg-cadence contact set`.
3. **Per-invocation override:**
   Nullable `patience` argument on `send_message` and `send_reaction`, persisted on `outbound_jobs.patience`.

Outbound jobs resolve `effective_patience = job.patience ?? contact.typing_patience ?? settings.default_typing_patience`, while inbound webhook debounce (before an agent turn begins) resolves `effective_patience = contact.typing_patience ?? settings.default_typing_patience`.
Boundary values `0.0` and `1.0` remain strict deterministic guarantees, while intermediate values (`0.0 < effective_patience < 1.0`) decay naturally as wait time or consecutive peer interruptions accumulate ("patience running out").
Manual owner activity (`aborted_human_takeover`) is **never** scaled by `patience` and always aborts immediately.

### 3. Per-Chat FIFO Humanizer State Machine

All outbound write tools (`send_message`, `mark_as_read`, `send_reaction`, `edit_message`, and `delete_message`) fail closed against policy gates (contact row must exist with `ignored == 0`, `allow_write == 1`, `autonomy_paused == 0`, and `!human_active_in_chat_recently`, plus `check_mutation_policy` for `edit_message` / `delete_message`), persist an `outbound_jobs` row (`status = 'queued'`), enqueue it onto the per-chat FIFO queue, and return `{ "status": "queued", "job_id": "...", "queue_position": N }` immediately.
Across all chats, `Humanizer` enforces a **global single-focus viewport serialization invariant** (`len(open_chats) <= 1`):
before transitioning a job to `'in_progress'` or entering `in_chat`, each per-chat worker acquires a fair FIFO global viewport focus lock per job (and releases it strictly in `finally`), so distinct chats interleave fairly between jobs without ever holding `in_chat` or emitting `SetTypingRequest` concurrently while still preserving strict FIFO order within each chat.
Waiting to acquire global viewport focus remains immediately interruptible by `human_takeover`, `pause_autonomy`, or daemon shutdown (aborting the waiting chat immediately without blocking on the active chat), and policy gates are re-checked immediately after acquiring focus so stale queued jobs fail closed without going online, entering `in_chat`, or sending read receipts.
`pause_autonomy` sets `autonomy_paused = 1` and cancels all `queued` / `in_progress` jobs in that chat (`status = 'cancelled'`), and daemon startup cancels any orphaned `queued` / `in_progress` rows left over from a prior process crash or restart (`status = 'cancelled'`).

Each chat's single FIFO worker dispatches modular job handlers by `job_type` (`send_message`, `mark_as_read`, `send_reaction`, `edit_message`, `delete_message`, and future actions backed by `payload_json`) inside a unified **In-Chat Viewport Focus (`in_chat`)** lifecycle while racing sleeps against `peer_msg_event` and `human_takeover_event`:
1. **Snapshot:**
   Record latest unread incoming `msg_id` in `chat_id` (`snapshot_msg_id`) and total unread incoming character count (`unread_chars`).
2. **Enter `in_chat` Focus, Go Online, & Initial Viewport Read Ack:**
   Starting any outbound chat action adds `chat_id` to `open_chats`;
   when `open_chats` transitions from empty to non-empty, cancel any pending offline teardown and call `UpdateStatusRequest(offline=False)`.
   Whenever `in_chat` is closed (including when switching focus from another chat), wait a jittered `1.5–4.0s` noticing/chat-switch delay ("opening or switching to the chat"), then mark the chat's viewport open (`in_chat = True`) and automatically acknowledge unread incoming messages via `client.send_read_acknowledge` (up to `up_to_msg_id` for `mark_as_read`, or latest incoming `msg_id` when `mark_read == True` for `send_message`, `send_reaction`, `edit_message`, and `delete_message`), advancing `contacts.read_inbox_max_id`.
   For `mark_as_read`, mark the job `'completed'` and exit `in_chat` (Step 6).
3. **Reactive Live-Viewport Read Receipts (Instant In-Chat `✓✓`):**
   While `in_chat` is `True` for `chat_id` (and `mark_read == True`), any new incoming peer message arriving in `chat_id`—including mid-turn messages that trigger `aborted_new_message` or continue under low `patience`—immediately schedules a near-instant viewport read ack (`0.1–0.3s` jitter, matching an open native Telegram client) and advances `contacts.read_inbox_max_id`.
   On `aborted_new_message`, flush that immediate in-chat read ack before closing the viewport so the interrupting message never sits unread right after active typing;
   never ack on `aborted_human_takeover` or `pause_autonomy`.
4. **Action Execution by `job_type`:**
   - **`send_message`:**
     - **Length-Scaled Reading / Thinking Pause:**
       Sleep `clamp(unread_chars / random(15..25) + uniform(1.0, 3.0), min=1.5, max=15.0)` seconds so long incoming messages receive realistic reading time before `typing` begins.
     - **Sequential Bubble Delivery (`text: str | list[str]`):**
       Normalize `text` to `bubbles: list[str]`.
       For each bubble:
       - **Pre-turn peer-typing yield (with time decay):**
         Before the first bubble (and re-armed only if a new incoming peer message arrives mid-turn and is not aborted), if `adapter.is_typing(chat_id)` is `True`, pause in `1.5–3.0s` increments while `is_typing` remains active (up to `12.0s` per yield), rolling `random() < p_wait(elapsed)` on each tick where `p_wait = effective_patience * max(0.0, 1.0 - elapsed / 12.0)` for `0.0 < effective_patience < 1.0` (and constant `0.0` or `1.0` at the boundaries).
         Once a turn passes or finishes its typing yield, subsequent bubbles in the same job do not re-roll typing yield unless a new incoming peer message arrives.
       - **Sticky typing presence & configurable typing speed:**
         Compute typing duration proportional to `len(bubble)` using configurable `TYPING_CPM_MIN..TYPING_CPM_MAX` (default `380–520` chars/min + Gaussian jitter, clamped `0.6–20.0s`).
         Emit sticky `SetTypingRequest(peer, SendMessageTypingAction())` at start and refresh every `~4.0s` during the typing sleep rather than entering/exiting `client.action(..., 'typing')`—allowing Telegram's `~5–6s` server typing TTL to bridge brief inter-bubble pauses naturally without `SendMessageCancelAction` flicker (emitting `SendMessageCancelAction` only when a job aborts mid-typing).
       - **Send & stamp provenance:**
         Call `client.send_message(chat_id, bubble, reply_to=reply_to_msg_id on first bubble)`, synchronously record `(chat_id, msg.id)` in `daemon_sent_msg_ids` (and upsert `origin = 'daemon'` in `messages`), and append `msg.id` to `outbound_jobs.sent_msg_ids_json`.
       - **Length-aware inter-bubble pause:**
         If more bubbles remain in the job, sleep a jittered inter-bubble pause scaled by the next bubble's length (`0.4–1.2s` when `len(next_bubble) < 20`, `1.0–2.5s` otherwise).
       - Mark job `'sent'` once all bubbles are delivered.
   - **`send_reaction`:**
     After entering `in_chat` (noticing delay + viewport read ack when `mark_read == True`), invoke `SendReactionRequest` (`ReactionEmoji(emoticon=emoji)` when non-empty, or `[]` to clear) without any typing indicator, update local `reactions_json` if present, and mark `'completed'`.
   - **`edit_message`:**
     Re-verify the daemon ownership and `DAEMON_MUTATION_WINDOW_SEC` recency firewall, enter `in_chat`, pause briefly (`1.0–3.0s`), call `client.edit_message(chat_id, msg_id, text)`, update SQLite `text` and `edited_at` while preserving `origin = 'daemon'`, and mark `'completed'`.
   - **`delete_message`:**
     Re-verify the daemon ownership and `DAEMON_MUTATION_WINDOW_SEC` recency firewall, enter `in_chat`, pause briefly (`1.0–2.5s`), call `client.delete_messages(chat_id, [msg_id], revoke=True)`, stamp `deleted_at` in SQLite, and mark `'completed'`.
5. **Abort Rules & Motor-Commit Inertia (active continuously across Steps 2–4):**
   - **Human takeover (always enforced, independent of `patience`):**
     Any non-daemon outgoing message or non-daemon read receipt in `chat_id` immediately cancels the active job, closes `in_chat`, and drains queued jobs for `chat_id` with `status = 'aborted_human_takeover'`.
     Manual outgoing messages (`origin = 'human'`) also immediately clear any `autonomy_paused` latch in SQLite so autonomy resumes once the takeover cooldown expires.
   - **Peer follow-up (probabilistic via decaying `effective_patience` + `1.0s` motor-commit inertia):**
     When a new incoming peer message arrives in `chat_id`:
     - If the worker is inside the final `1.0s` before completing the current bubble's typing sleep (`MOTOR_COMMIT_WINDOW_SEC`), finish sending that current bubble first;
       then, if unsent bubbles remain, evaluate the abort roll before starting the next bubble.
     - Outside the motor-commit window (or for remaining bubbles after commit), evaluate `random() < p_abort` once per incoming message, where `p_abort = effective_patience` at boundaries `0.0`/`1.0` and `effective_patience * (0.7 ** consecutive_peer_aborts) * max(0.5, 1.0 - elapsed_wait / 24.0)` for `0.0 < effective_patience < 1.0` (with `consecutive_peer_aborts` reset to `0` once any daemon bubble is delivered or after `120s` of quiet).
       If the roll triggers an abort, emit `SendMessageCancelAction` if actively typing, increment `consecutive_peer_aborts`, flush any pending live-viewport read ack, and update `status = 'aborted_new_message'`, preserving `sent_msg_ids_json` so callers and subsequent webhooks know exactly which bubbles were already sent vs. unsent;
       otherwise, continue delivering the queued bubbles uninterrupted (re-arming the peer-typing yield check for the next bubble).
6. **Exit `in_chat` & Conditional Presence Teardown:**
   When a chat's active job ends and either its queue is empty or another chat is waiting for global viewport focus, immediately close `chat_id`'s viewport (`in_chat = False` and remove `chat_id` from `open_chats`) before releasing focus so idle or yielded chats never auto-ack later incoming messages and `len(open_chats) <= 1` holds across chat switches.
   Whenever `chat_id`'s `in_chat` flag transitions from `True` to `False`, `Humanizer` stamps an in-memory `last_in_chat_at` Unix epoch timestamp for `chat_id` (leaving it untouched if a job aborts before `in_chat` becomes `True`, and returning `None` after a process restart);
   this raw transport state is exposed as `(daemon_in_chat, last_daemon_in_chat_at)` on `read_chat` ([ADR 0003](0003-dual-mcp-surfaces-and-hmac-tokens.md)) and `incoming_burst` webhook payloads without embedding window thresholds or escalation policy in `tg-cadence`.
   Back-to-back jobs in the same chat keep `in_chat` open without re-running the noticing delay only when no other chat is waiting for focus.
   While another chat is queued or waiting for focus, `Humanizer` stays online without emitting `UpdateStatusRequest(offline=True)` between chat switches.
   When `open_chats` becomes empty and zero outbound jobs remain `queued` or `in_progress` across all chats, schedule a background teardown task after `uniform(15.0, 40.0)` seconds;
   send `UpdateStatusRequest(offline=True)` **only if** `!owner_active_recently`, `open_chats` is still empty, and zero outbound jobs are `queued` or `in_progress`.

### 4. Optional Patience-Aware Incoming Burst Webhook

When `WEBHOOK_URL` is configured, incoming peer messages in non-denylisted chats feed a per-chat debounce coordinator:
- **Patience-scaled sliding window + typing extension:**
  Resolve `effective_patience = contact.typing_patience ?? settings.default_typing_patience`.
  Each incoming message starts or resets a jittered timer linearly interpolated between a `1.5–3.0s` coalescing floor at `effective_patience == 0.0` (preventing parallel webhook storms on rapid multi-bubble bursts) and `DEBOUNCE_BASE` (`8–15s`) at `effective_patience == 1.0`.
  If the timer fires while `is_typing` is `True` for `chat_id` and `random() < effective_patience`, the timer extends in `4s` increments (`DEBOUNCE_TYPING_EXTEND_SEC`) until typing stops or `DEBOUNCE_MAX_WAIT_SEC` (default `45s` from the first message in the burst) is reached.
- **Pre-flight suppression:**
  When the burst settles, the webhook is suppressed if `contact.ignored == 1`, `contact.autonomy_paused == 1`, `human_active_in_chat_recently` is `True`, or `WEBHOOK_ONLY_ALLOW_WRITE` is enabled and `contact.allow_write == 0`.
- **Signed delivery, reply context, & abort recovery:**
  When `WEBHOOK_URL` is configured, `WEBHOOK_SECRET` is required (failing closed on startup so unsigned webhooks are never silently emitted);
  `dialog_mcp_url` derives `http://{host}:{port}/mcp/dialog` from the active bind address by default and accepts an optional `DIALOG_MCP_URL` override.
  `tg-cadence` sends an HTTP `POST` to `WEBHOOK_URL` signed with `WEBHOOK_SECRET` using dual headers—both legacy `X-Tg-Cadence-Signature: sha256=<hex>` over raw body bytes and replay-protected V2 headers `X-Webhook-Timestamp: <unix_sec>` + `X-Webhook-Signature-V2: <hex>` (bare lowercase hex HMAC-SHA256 of `<timestamp>.<raw_body>`, recomputed per delivery attempt so retries stay within the replay window)—retrying up to 3 times with exponential backoff on `5xx`/network errors:
  ```json
  {
    "event": "incoming_burst",
    "chat_id": 123456789,
    "display_name": "Alice Smith",
    "username": "alice_s",
    "tags": ["colleague"],
    "external_peer_id": "alice_smith",
    "allow_write": true,
    "typing_patience": 0.85,
    "unread_count": 3,
    "daemon_in_chat": false,
    "last_daemon_in_chat_at": null,
    "burst_messages": [
      {"msg_id": 101, "text": "Hey", "reply_to_msg_id": 98, "media_type": null, "media_meta": null, "timestamp": "2026-11-23T00:10:00Z", "edited": false, "previous_text": null}
    ],
    "aborted_draft": {
      "job_id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
      "status": "aborted_new_message",
      "sent_bubbles": [],
      "unsent_bubbles": ["Thursday morning works!"]
    },
    "style_profile": null,
    "dialog_mcp_url": "http://127.0.0.1:8765/mcp/dialog",
    "dialog_mcp_token": "<15m-stateless-hmac-token>"
  }
  ```
- **Inbound `MessageEdited` diffing & human "on-screen" wake gate:**
  Telegram does not emit push notifications for message edits, and MTProto also emits `MessageEdited` for non-content updates such as URL link-preview hydration.
  Before upserting a live `MessageEdited` event, `TelegramAdapter` reads the existing `(chat_id, msg_id)` row in SQLite and always mirrors updated text/media and `edited_at` (`msg.edit_date`) into SQLite:
  - **No-op edit filtering & `origin='daemon'` preservation:**
    If `text`, `media_type`, and `media_meta` are unchanged from the stored row, persist metadata silently without firing `on_peer_message_edited` or `on_human_takeover`;
    for outgoing edits on a message already stored as `origin == 'daemon'`, preserve `origin = 'daemon'` so server-side link-preview hydration after restart never triggers a false human takeover.
  - **Human "on-screen" wake gate (time AND message depth):**
    A peer content edit triggers `on_peer_message_edited` (waking the burst webhook and informing the humanizer) only when **both** conditions hold:
    the original message age is within `EDIT_WAKE_MAX_AGE_SEC` (`now - message.timestamp <= EDIT_WAKE_MAX_AGE_SEC`, default `900` seconds / 15 minutes) **and** the number of newer messages in `chat_id` (`msg_id > edited_msg_id`) is at most `EDIT_WAKE_MAX_DEPTH` (default `8`).
    Older or deeper edits are still mirrored to SQLite (`text`, `edited_at`, and FTS5) without waking the agent.
  - **Burst edit representation (`edited` & `previous_text`):**
    If an edited `msg_id` was originally added during the *currently unsettled* burst (so the agent never saw the prior text), `WebhookDispatcher` updates it in-place with `edited: false` and `previous_text: null`.
    If the edited `msg_id` was not created inside the current unsettled burst (meaning the agent may have already seen or replied to it), the burst entry carries `edited: true` and `previous_text` set to the text stored before the first edit in that burst (preserving that original `previous_text` across multiple edits before settlement).

## Rejected Alternatives

- **Natural ~5-minute server presence expiry (never calling `offline=True`):**
  Rejected as the default because staying `"online"` for 5 minutes after a 1-line automated reply makes unread personal chats appear deliberately ignored;
  conditional linger mimics replying from a mobile notification banner.
- **Daemon auto-splitting on `\n\n`:**
  Rejected because structured business messages legitimately use paragraph breaks;
  explicit `str | list[str]` gives the agent persona full control over single vs. multi-bubble pacing.
- **Flat `1–4s` pre-typing delay or `2.0s` minimum per-bubble typing clamp:**
  Rejected because starting `typing` 1.5 seconds after opening a long message is an unmistakable bot tell, while forcing a 2-second minimum on 2-letter burst bubbles (`"ок"`, `"ща"`) makes rapid casual texting sluggish.
- **Binary-only `abort_on_new_message` and hardcoded `1.0` typing deference:**
  Replaced by 3-layer `patience` (`0.0..1.0`) plus `1.0s` motor-commit inertia so calm chats feel naturally organic (`0.85` default) while urgent or heated turns (`0.0`) can overlap without robotic 100% yields.

## Consequences

Outbound cadence closely mirrors mobile human behavior, manual phone replies never collide with queued daemon messages, and external per-dialog agents wake once per completed thought with complete abort-recovery context and zero polling overhead.
