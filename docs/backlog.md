---
description: Actionability-tiered engineering backlog for tg-cadence.
---

# Backlog

<!-- last-doc-audit: 2026-12-02 commit=c1d71a2 -->
<!-- Authoring rule: Check docs/adr/ for prior rejections and verify against live code (using a read-only utility research subagent if outside current session context) before inserting any item directly into its actionability tier below. -->

## Do next
<!-- High-leverage, unblocked, spec-complete items ready for immediate execution or dispatch (Open Decisions = 0, identified Core files, and verification command). -->

- _None currently._

## Ready, unblocked
<!-- Clear scope, identified Core files, and unambiguous acceptance criteria (Open Decisions = 0); can be picked up by a Worker subagent at any time without human input. -->

- _None currently._

## Gated on an in-flight milestone
<!-- Clear scope, but blocked until a named feature or refactor lands; must state the exact unblocking condition. -->

- **Lightweight `/mcp/ro` pacing-history helper (`get_pacing_history`)** ([ADR 0002](adr/0002-domain-boundary-and-contact-model.md), [ADR 0005](adr/0005-cross-repo-delay-boundary-and-style-stratification.md), [`docs/cadence-protocol.md`](cadence-protocol.md)):
  - **Unblocking condition:**
    unblocked once Envoy begins the 3-Tier GUI Pacing Curve Fitting Workbench and adds `get_pacing_history` to the canonical Cadence Protocol specification.
  - **Scope:**
    expose a read-only `/mcp/ro` (and `/mcp`) helper returning strictly privacy-safe timing metadata (`msg_id`, `is_outgoing`, `origin`, `timestamp`, `char_len`, omitting plaintext message bodies) filtered by `chat_ids` and a recency window so Envoy can run global (recent-chat sample), per-profile, and per-chat pacing fits without mounting `messages.db` directly.

## Needs a decision
<!-- Blocked on an explicit product, UX, or architectural question; must state the concrete question to ask the user. -->

- _None currently._

## Waiting on an external trigger
<!-- Blocked on an upstream release, real-world usage data, or a measured bottleneck; must state the trigger metric or event. -->

- **Verify live conditional `offline=True` idle teardown in production** ([ADR 0004](adr/0004-humanizer-cadence-and-debounced-webhooks.md), [ADR 0005](adr/0005-cross-repo-delay-boundary-and-style-stratification.md)):
  Triggered during the next live E2E verification run with Envoy;
  watch from a peer account after a live `send_message` completes to confirm `UpdateStatusRequest(offline=True)` transitions the owner account back offline after Envoy's sampled `hold_in_chat_sec` + `offline_delay_sec` window.
- **Owner Sticker Palette and humanized `send_sticker` (`GetFavedStickersRequest`) — High Complexity:**
  Triggered once live Envoy persona dialogs demonstrate concrete cases where sticker replies improve naturalness;
  indexes only the owner's Saved/Favorite stickers (`GetFavedStickersRequest`) and sends stickers through `tg_cadence.humanizer` using `SendMessageChooseStickerAction` (`choose-sticker`). **Complexity warning:**
  Sticker-pack authors map Telegram `alt` emojis arbitrarily, so naive emoji lookup produces unnatural or embarrassing sticker replies;
  building a trustworthy semantic manifest (`slug`, visual description, usage hint) will require an external multimodal vision (VLM) pass over each sticker asset combined with historical dialogue-context analysis of when the owner actually sends that sticker (keeping all VLM/LLM calls strictly outside `tg-cadence` per [ADR 0002](adr/0002-domain-boundary-and-contact-model.md)).
- **Jailed outbound attachments (`send_media` via staging directory):**
  Triggered when live Envoy workflows need to distribute owner-supplied files across permitted contacts;
  confines file reads strictly to a canonical staging directory jail (`OUTBOUND_STAGE_DIR`, rejecting symlinks and path traversal so `.session` and `.env` can never be exfiltrated) and paces uploads via `upload-document` / `upload-photo` humanizer actions.
- **Staged Opus voice notes (`send_voice`) and experimental round video notes (`video_note`):**
  Triggered once an external TTS pipeline (e.g., cloned-voice Opus `.ogg` generation) is validated;
  `tg-cadence` keeps zero TTS/video API calls per [ADR 0002](adr/0002-domain-boundary-and-contact-model.md) and holds `record-audio` (or `record-round`) presence for the media file's actual duration before sending (with `video_note` / "кружочки" kept experimental due to high generation cost and front-camera uncanny-valley risk).

## Not sanctioned
<!-- Recorded so the idea is not forgotten, but explicitly out of scope unless priorities change. -->

- **Standalone `tg-cadence` operation without Envoy (dual debounced/raw webhook modes or direct burst webhooks):**
  Rejected in [ADR 0005](adr/0005-cross-repo-delay-boundary-and-style-stratification.md);
  Envoy is the sole target runtime for Cadence Protocol webhooks and presence control.
- **Bulk messaging, cold outreach, and group scraping:**
  Out of scope;
  `tg-cadence` strictly mirrors and participates in 1-to-1 private conversations.
- **Arbitrary filesystem path uploads or unscoped message mutation/deletion:**
  Out of scope for security;
  outbound media must be confined to a staging directory jail, and neither `/mcp` nor `/mcp/dialog` may edit or delete `origin != 'daemon'` messages or messages outside `DAEMON_MUTATION_WINDOW_SEC` ([ADR 0003](adr/0003-dual-mcp-surfaces-and-hmac-tokens.md)).
- **Multi-process sharing of Telethon's `.session` file:**
  Out of scope to prevent SQLite locks and `AuthKeyDuplicatedError`.
- **In-daemon LLM calls, rolling `dossier_text` summarizers, local Whisper, `agent_actions` / `digest_watermarks` tables, or a secondary Telegram Control Bot:**
  Rejected in [ADR 0002](adr/0002-domain-boundary-and-contact-model.md);
  cognitive workflows, long-term memory, and owner UI belong in the external agent layer.
- **Unscoped per-dialog MCP connections or stateful SQLite token tables:**
  Rejected in [ADR 0003](adr/0003-dual-mcp-surfaces-and-hmac-tokens.md) in favor of `chat_id`-free `/mcp/dialog` and stateless HMAC capability tokens.
- **Mutable per-chat policy columns (`allow_write`, `tags`, `ignored`, `autonomy_paused`), `update_contact` / `pause_autonomy` MCP tools, or webhook-embedded dialog tokens in `tg-cadence`:**
  Rejected and retired in [ADR 0006](adr/0006-mechanical-transport-and-static-visibility-fuses.md);
  Envoy owns all mutable per-chat policy and pause state while `tg-cadence` enforces static visibility/write fuses only.
