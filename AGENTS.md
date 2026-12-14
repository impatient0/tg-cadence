<!-- AGENT-RIG:START -->
<!-- Managed by `rig init` / `rig update`. Do not edit between AGENT-RIG:START and AGENT-RIG:END. -->
# Universal Agentic Engineering Rules (`agent-rig`)

## Epistemic Hygiene & Investigation First

Never speculate about code, configuration, or behavior you have not opened and read.
During direct interactive pairing, state the root cause and cite the exact file and line that proves it before proposing or executing a fix.
When preparing tasks for autonomous delegation, ground requirements against live core files and existing ADRs until zero open product, UX, or architectural decisions remain before writing a task brief.
If a requirement has genuine ambiguity that changes data structures, governed contracts ([`rules/contract-change-gate.md`](rules/contract-change-gate.md)), runtime schemas, or user-visible behavior, stop and ask a brief, direct question before writing code.
When implementing a non-obvious domain invariant or ADR decision in code, add a concise comment next to the code citing the governing doc or ADR during implementation.
Do not gold-plate, add speculative abstractions, or refactor code your change does not require.
Code your change *does* require is in scope:
callers of signatures you changed, and tests or fixtures that construct changed types.
Update them directly;
never add compatibility shims (overloads, telescoping or defaulted constructors, optional parameters, or adapters) for in-repo callers.
A default, overload, or optional dependency is legitimate only if production uses that default or absent branch as its real behavior (with an inline comment citing the conditional registration when a collaborator can be omitted in production), or if it is required by a governed external boundary or runtime framework;
tests may override production defaults, but production must never be the only caller supplying what tests leave defaulted.
Test convenience lives in test fixtures and builders, never in test-only production constructors, branches, or fallback re-implementations.

---

## Session-Per-Worktree Isolation

By default, parallel agent sessions never share a working tree:

1. **Root checkout stays attached to `main` as a merge-only trunk for code** and code files are never edited directly.
   Documentation, backlog, and project context files (`docs/`, `README.md`, `AGENTS.md`) may be edited and committed directly on `main`, guarded by automated doc linters in `.rig/hooks/pre-commit`.
   `hooks/guard-main-checkout-edits.mjs` blocks direct code edits and edits to the demarcated agent-rig block in `AGENTS.md`, and `.rig/hooks/pre-commit` (along with `.rig/hooks/pre-merge-commit`) ensures only Cold-Verifier-stamped merge commits, verified doc-only commits, or `.rig/` / vendored harness asset updates land on `main`.
   Standard operations (`git pull`, `git status`) work natively in the root checkout.
2. **Work happens in a linked git worktree** on a `<type>/<slug>` branch (`feature/<slug>`, `fix/<slug>`, `docs/<slug>`, `chore/<slug>`):
   - When dispatching subagents, spawn each Worker in an isolated worktree using the harness's native worktree-isolation option (or create a worktree under `.worktrees/<slug>`).
   - When working directly in a session, enter a linked worktree via the harness's native worktree tool or `git worktree add .worktrees/<slug> -b <type>/<slug>` before editing any file.
   - If the repository has a `node_modules` directory at the root, symlink it into the worktree (`ln -s ../../node_modules node_modules`) unless the branch modifies dependencies.
     `hooks/guard-symlinked-node-modules.mjs` blocks `npm`/`pnpm`/`yarn`/`bun` installs against a symlinked `node_modules`.
3. **Merging to `main` happens only when requested by the user**:
   - **Local single-developer workflow:**
     Merges verified worktree branches in the attached root checkout via [`skills/merge-to-main/SKILL.md`](skills/merge-to-main/SKILL.md).
   - **Multi-developer / team Pull Request workflow:**
     Still develops and verifies every slice inside an isolated linked worktree (`<type>/<slug>`) and runs the Cold Verifier ([`agents/verifier.md`](agents/verifier.md)).
     When authorized by the user, push the worktree branch to the remote to open a Pull Request verified by CI (`rig-verify.yml`, seeded from templates/ci/rig-verify.yml) before merging into `main`.
     After merge, the root checkout runs `git pull` and removes the linked worktree.

---

## Two-Gear Execution Model & `Executor != Verifier`

Work is structured into two explicit, user-selected operational gears while preserving `Executor != Verifier` and session-per-worktree isolation across both gears:

1. **Gear 1 — Interactive Pairing (Default Mode):**
   The main session operates as a hands-on **Player-Coach** in the `architect` tier.
   It reads code deeply alongside the user, co-designs domain contracts, algorithms, and interfaces, edits files directly inside a linked git worktree, and commits with `Unmandated-call:` trailers.
   Before declaring a slice complete or merging to `main`, it must spawn a fresh **Verifier** subagent governed by [`agents/verifier.md`](agents/verifier.md) with command execution enabled to run the verification gate live in the worktree without editing files.
2. **Gear 2 — Autonomous Dispatch ([`skills/dispatch/SKILL.md`](skills/dispatch/SKILL.md)):**
   Invoked explicitly when the user requests `/dispatch`, "sweep the backlog", or runs a multi-slice implementation plan.
   The main session operates as a **Tech Lead Orchestrator**:
   it grounds candidate items only until the `Open Decisions = 0` boundary, partitions tasks into **Bucket 1 (Dispatch Now)** and **Bucket 2 (Ask User First)**, dispatches isolated **Worker** subagents governed by [`agents/worker.md`](agents/worker.md) in linked worktrees, and audits each completed Worker branch with a fresh **Verifier** subagent.
   The Tech Lead must stop investigating as soon as high-level ambiguity is cleared rather than pre-solving local implementation details or writing code in Task Briefs, must verify a clean `main` working tree before spawning subagents, must dispatch independent slices concurrently while sequencing slices that have functional dependencies or anticipated structural/code-motion conflicts, and updates the backlog (`docs/`) directly on `main` after a wave is merged rather than delegating backlog edits to Workers.

### Verification Hygiene & Delta Scoping

1. **Skip redundant re-verification on byte-for-byte identical stamped trees:**
   Never re-run test suites on a tree that is byte-for-byte identical to a commit already stamped by a Cold Verifier (for example, a zero-delta [`skills/merge-to-main/SKILL.md`](skills/merge-to-main/SKILL.md) merge where `main` is already an ancestor of the stamped branch tip).
   This never exempts the Cold Verifier from running live verification on unstamped Executor changes (`Executor != Verifier`).
2. **Verify only the delta since the last verified commit & proactively maintain scoped gates:**
   Scope Cold Verifier audits and test runs to `<verify-base>..HEAD`, where `<verify-base>` is the most recent Cold-Verifier-stamped ancestor (at worst `main` / the last verified merge, at best the previous stamped commit on the branch).
   When initializing a multi-stack repository or introducing a new independent subsystem (such as adding a `frontend/` alongside a backend or a separate workspace package), proactively define and maintain path-scoped verification gates alongside the full gate in `AGENTS.md` (mapping each subsystem path to its targeted test/build command and stating which shared contracts, build roots, or cross-cutting config files require the full gate) so Workers and Verifiers run only the gates covering touched subsystems.
3. **Never ingest raw test output into the main `architect` session:**
   When the main `architect` session needs to run a test suite (such as Gear 1 local checks or a true 3-way `merge-to-main`), either delegate the run to a subagent (`verifier` / `utility`) or redirect stdout/stderr to a scratch log file and read only the exit status plus a bounded failure tail on non-zero exit.
   This restriction applies strictly to the main `architect` session and does **not** apply to isolated `worker` or `verifier` subagents, which must run verification commands directly in their worktree and inspect failure output directly on non-zero exit.

### Human-Gated Boundaries (UI & Domain Contracts)

Autonomous subagents may not mutate visual layouts or system contracts without prior human authorization:
- **UI & Interaction Boundary:**
  Governed by [`rules/ui-change-gate.md`](rules/ui-change-gate.md).
- **Domain & Schema Contract Boundary:**
  Governed by [`rules/contract-change-gate.md`](rules/contract-change-gate.md).

### Execution Tiers & Subagent Model Selection

Work is structured across four canonical execution tiers whose active model and effort bindings are configured per harness via `rig profile` (and hydrated into your harness's active skills and subagent definitions):
- **`architect`**: Main session / Tech Lead, interactive milestone and backlog grounding ([`skills/ground/SKILL.md`](skills/ground/SKILL.md)), fresh-session handoff ([`skills/handoff/SKILL.md`](skills/handoff/SKILL.md)), triage, backlog management, doc auditing ([`skills/doc-audit/SKILL.md`](skills/doc-audit/SKILL.md)), repo onboarding ([`skills/rig-onboard/SKILL.md`](skills/rig-onboard/SKILL.md)), session wrap-up ([`skills/wrap-up/SKILL.md`](skills/wrap-up/SKILL.md)), ADR authoring, and handling Worker stop triggers.
- **`worker`**: Isolated implementation subagents running in linked worktrees governed by [`agents/worker.md`](agents/worker.md).
- **`verifier`**: Cold audit subagent governed by [`agents/verifier.md`](agents/verifier.md).
- **`utility`**: Fast mechanical procedures ([`skills/merge-to-main/SKILL.md`](skills/merge-to-main/SKILL.md), [`skills/rig-update/SKILL.md`](skills/rig-update/SKILL.md), [`skills/secure-credential-handoff/SKILL.md`](skills/secure-credential-handoff/SKILL.md)) and targeted read-only research subagents.
  Whenever launching a subagent, explicitly pass the tier's resolved subagent model selector from the hydrated subagent definition or skill instructions (or query `rig model resolve <role>`) rather than defaulting to `inherit`.

---

## CLI Entry Points (`rig`)

Agents can discover and run core `rig` CLI commands directly across sessions and worktrees:
- `rig status [<target-dir>]` — inspect repository rig configuration, active hooks, and installed skills.
- `rig check-docs [<target-dir>] [--fix]` — verify internal Markdown link resolution, heading anchors, and doc reachability (pass `--fix` to refresh managed documentation index blocks).
- `rig reflow-docs [<target-dir>] [--check]` — enforce or verify one-sentence-per-line Markdown formatting.
- `rig attach [<target-dir>]` — configure `core.hooksPath .rig/hooks`, attach `main` in the root checkout, and register a cloned repository without creating scaffolding worktrees.
- `rig verify-stamp [<target-dir>]` — record a Cold Verifier pass stamp (`<git-common-dir>/rig/verified/<head-sha>.json`, with automatic fallback to `${XDG_CACHE_HOME:-~/.cache}/agent-rig/verified/` when `.git` is mounted read-only) on a clean non-`main` branch before merging.
- `rig allow remote <host> [--ttl <duration> | --permanent]` — temporarily allowlist a remote host in `<git-common-dir>/rig/allowed-remotes.json` (default `24h`, shared across worktrees; use `--list`, `--revoke <host>`, or `--clear` to inspect or revoke, or annotate exact `Host` stanzas in `~/.ssh/config` with `# agent-rig: allow` as a permanent manual fallback).
- `rig update [--all] [--repo <target-dir>]` — refresh global harness plugins, check initialized repositories for pending updates, or selectively update clean repositories ([`skills/rig-update/SKILL.md`](skills/rig-update/SKILL.md)).
- `rig eject [<target-dir>]` — cleanly remove `.rig/` and unset `core.hooksPath` while preserving `AGENTS.md` and `docs/`.

---

## Commit Discipline & Attribution Trailers

- Use Conventional Commits (`feat(scope): ...`, `fix(scope): ...`, `docs: ...`, `test: ...`, `chore: ...`).
- Keep commits atomic: one logical slice per commit, with tests passing before commit.
- On delegated or autonomous slices, record `Unmandated-call: <choice> — <rationale> (<file>:<line>)` (or `Unmandated-call: none`) on every commit per the canonical trailer rules, positive/negative examples, and Stop Trigger #2 boundary in [`agents/worker.md`](agents/worker.md).

---

## Documentation Graph Rules

Every Markdown file in a rigged repository follows two mechanical invariants enforced by `scripts/check-doc-links.mjs` and `scripts/reflow-docs.mjs` plus one authority hierarchy:

1. **One sentence per line:**
   Do not hard-wrap mid-sentence or put multiple sentences on one line.
2. **Resolved, reachable link graph:**
   - Every relative link and `#fragment` heading anchor must resolve.
   - Cross-references to repo docs must use standard Markdown links, never wiki-style brackets, wildcard globs, or bare backticked doc paths.
   - Every file under `docs/` must be reachable from `AGENTS.md`, `CLAUDE.md`, a `SKILL.md` file under `skills/`, or a rule file under `rules/`.
   - Every backticked repo path (`src/...`, `scripts/...`, `bin/...`, `hooks/...`, `skills/...`, `agents/...`) must exist on disk or be struck through (`~~\`scripts/removed.mjs\`~~`) when documenting a deletion.
3. **Truth & authority hierarchy (`docs/` >> code >> `README.md`):**
   - Normative intent flows from `docs/` (with ADRs under `docs/adr/` as the primary authority for architectural decisions, contracts, schemas, invariants, and rejected alternatives) >> live code (truth for current runtime behavior) >> `README.md` (human overview).
   - `AGENTS.md` `# Project Context` owns operational facts (build/test commands, environment caveats, concise guardrails) and links *inward* to `docs/`;
     `README.md`, slice-level backlog docs, and any optional directional `roadmap.md` under `docs/` likewise link *inward* to `docs/adr/`, and an ADR must never depend on `README.md`, the backlog, or a roadmap for normative details.
   - Keep `docs/` work-tracking lifecycles separate:
     an optional `roadmap.md` under `docs/` holds directional multi-milestone epics (edited directly on `main` by humans or interactive planning sessions, never dispatched directly), while the repository backlog holds concrete slice-level work items ready for execution or blocked on one concrete condition or decision (use [`skills/ground/SKILL.md`](skills/ground/SKILL.md) to turn a milestone into grounded slices).
   - When live code and `docs/` disagree, treat it as explicit drift to resolve (fix the code or update/supersede the doc) rather than treating `README.md` as normative or letting `AGENTS.md` outgrow `docs/adr/`.
<!-- AGENT-RIG:END -->

<!-- AGENT-RIG:DOCS:START -->
<!-- Managed by `rig update` / `rig check-docs`. Do not edit between AGENT-RIG:DOCS:START and AGENT-RIG:DOCS:END. -->
## Documentation Index

- [`docs/backlog.md`](docs/backlog.md) — Backlog — Actionability-tiered engineering backlog for tg-cadence.
- [`docs/cadence-protocol.md`](docs/cadence-protocol.md) — Cadence Protocol Specification (`v1`) — Canonical Cadence Protocol v1 wire specification between Envoy and messenger transport connectors.
- [`docs/adr/README.md`](docs/adr/README.md) — Architecture Decision Records (`docs/adr/`) — Architecture Decision Records governing tg-cadence domain boundaries, data model, MCP surfaces, authentication, and humanized MTProto execution.
<!-- AGENT-RIG:DOCS:END -->

# Project Context

`tg-cadence` (`tg_cadence` Python package, `tg-cadence` CLI) is a single-process, self-hosted Python 3.12+ (`asyncio`) personal Telegram DM daemon and MCP server.
It wraps a personal Telegram account via official upstream `telethon` (MTProto), mirrors private conversation history locally in SQLite 3 (`WAL` + `trigram` `FTS5` via `aiosqlite`), validates configuration with Pydantic v2 and `pydantic-settings`, emits raw tokenless inbound webhooks (`peer_message`, `peer_typing`, `human_takeover`) plus best-effort `daemon_activity` telemetry via `httpx`, and serves dual `MCPServer` Streamable HTTP surfaces plus authenticated `/media/...` routes on `http://127.0.0.1:8765` (`uvicorn` / `starlette`) protected by stateless stdlib HMAC-SHA256 capability tokens.

Canonical specifications live in [`docs/adr/README.md`](docs/adr/README.md) and [`docs/cadence-protocol.md`](docs/cadence-protocol.md) (with [`README.md`](README.md) as the human overview and [`docs/backlog.md`](docs/backlog.md) as the slice-level work queue):
- Vendored Cadence Protocol `v1` wire specification (canonical source owned by Envoy; `tg-cadence` is the `v1` reference connector implementation):
  [`docs/cadence-protocol.md`](docs/cadence-protocol.md).
- Data model, mirror schema, backfill, and system denylist (mutable per-contact policy fields superseded by ADR 0006):
  [`docs/adr/0002-domain-boundary-and-contact-model.md`](docs/adr/0002-domain-boundary-and-contact-model.md).
- Dual `/mcp` vs. `chat_id`-free `/mcp/dialog` surfaces and stateless HMAC tokens:
  [`docs/adr/0003-dual-mcp-surfaces-and-hmac-tokens.md`](docs/adr/0003-dual-mcp-surfaces-and-hmac-tokens.md).
- Humanizer outbound state machine, human-takeover collision guard, and motor cadence:
  [`docs/adr/0004-humanizer-cadence-and-debounced-webhooks.md`](docs/adr/0004-humanizer-cadence-and-debounced-webhooks.md).
- Cross-repo delay boundary, raw inbound webhooks, viewport holds, and stratified `StyleProfile` sampling:
  [`docs/adr/0005-cross-repo-delay-boundary-and-style-stratification.md`](docs/adr/0005-cross-repo-delay-boundary-and-style-stratification.md).
- Mechanical transport boundary, static visibility/write fuses (`DENYLISTED_CHAT_IDS`, `ALLOWED_CHAT_IDS`, `READ_ONLY_MODE`), `"control"` token mode, `cancel_outbound_jobs`, `last_human_message_at`, and Cadence Protocol `v1.2` cutover:
  [`docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md`](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md).

## Domain Invariants & Footguns

- **Strict domain boundary & Cadence Protocol compliance:**
  `tg-cadence` contains zero LLM calls and zero secondary Telegram Bot API clients;
  persona, memory synthesis, digests, per-chat policy/access settings, and owner control channels live in Envoy ([ADR 0002](docs/adr/0002-domain-boundary-and-contact-model.md), [ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)).
  `tg-cadence` implements the Cadence Protocol `v1` wire specification vendored at [`docs/cadence-protocol.md`](docs/cadence-protocol.md) (canonical source: Envoy);
  wire-level MCP, webhook, or `/media/...` changes must remain compliant with it or be promoted back to Envoy's canonical spec and re-synced.
- **Single-process ownership:**
  One long-running `asyncio` process owns the Telethon client, the persistent `.session` file (`chmod 600`, initialized via interactive `tg-cadence auth`), the SQLite WAL connection, in-memory presence/queue/viewport state, and the `MCPServer` HTTP app;
  never share `.session` across processes or re-authenticate in a loop.
- **Immutable OTP & static visibility fuses:**
  Never ingest, index, preview, emit webhooks for, or expose Telegram service/OTP accounts (`777000`, `42777`), `Saved Messages` (`me.id`), bot accounts (unless explicitly listed in `ALLOWED_BOT_IDS`), chats in `DENYLISTED_CHAT_IDS`, or chats absent from `ALLOWED_CHAT_IDS` when that optional allowlist is non-empty ([ADR 0002](docs/adr/0002-domain-boundary-and-contact-model.md), [ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)).
- **Zero implicit read receipts & server-truth unread counts:**
  Ingesting messages, startup dialog sync, lazy `read_chat` backfill, and `tg-cadence backfill` must never call `send_read_acknowledge`;
  unread state tracks `contacts.read_inbox_max_id` from `get_dialogs` and live `UpdateReadHistoryInbox` events.
- **Dual-layer write & isolation enforcement:**
  Per-dialog agents connect exclusively to `/mcp/dialog` (no `chat_id` parameters, bound to a single-chat HMAC token minted via `mint_dialog_token(chat_id, mode="ro"|"rw", ttl_sec=...)`, omitting `get_inbox_status`, `get_style_profile`, `get_sticker_emoji_context`, `get_pacing_history`, `mint_dialog_token`, and `send_human_message`), write tools (`send_message`, `send_reaction`, `send_sticker`, `edit_message`, `delete_message`, `mark_as_read`) require **both** token `mode in ("rw", "control")` **and** mechanical transport eligibility (`!READ_ONLY_MODE`, passing static visibility fuses, and `!human_active_in_chat_recently`), the `/mcp`-only `send_human_message` (Cadence `v1.5`) requires `mode == "control"`, `!READ_ONLY_MODE`, visibility fuses, and a contact row but deliberately skips the human-takeover check because it represents direct owner intent ([`docs/cadence-protocol.md`](docs/cadence-protocol.md)), and `edit_message`/`delete_message` enforce a hard daemon-ownership + `DAEMON_MUTATION_WINDOW_SEC` recency firewall on **both** `/mcp` and `/mcp/dialog` ([ADR 0003](docs/adr/0003-dual-mcp-surfaces-and-hmac-tokens.md), [ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)).
- **Human-takeover & MTProto hygiene:**
  Immediately and unconditionally abort active/queued outbound jobs in `chat_id` (`aborted_human_takeover`), close open viewport holds, and refresh the `~5s` default mechanical write-collision fuse (`human_takeover_cooldown_sec`) whenever the human owner sends a message (`origin = 'human'`, also updating `contacts.last_human_message_at`), reads `chat_id` from another device, or syncs a non-empty MTProto `UpdateDraftMessage` (`trigger_reason: "draft"`) without suppressing `peer_message`/`peer_typing` webhooks ([`docs/cadence-protocol.md`](docs/cadence-protocol.md), [ADR 0004](docs/adr/0004-humanizer-cadence-and-debounced-webhooks.md), [ADR 0006](docs/adr/0006-mechanical-transport-and-static-visibility-fuses.md)), respect every `FloodWaitError` (`e.seconds` + `0.5–2.0s` jitter, capped at `2` consecutive retries before raising), and never send `UpdateStatusRequest(offline=True)` while `owner_active_recently` is true or `open_chats` is non-empty.
- **MCP SDK v2, adapter state, webhook, & humanizer SPI conventions:**
  `pyproject.toml` pins `mcp>=2.0,<3`, where upstream renamed `FastMCP` to `mcp.server.mcpserver.MCPServer` (`src/tg_cadence/mcp_server.py`);
  `TelegramAdapter` (`src/tg_cadence/tg_client.py`) exposes its `EphemeralState` tracker on `adapter.ephemeral` and separates new peer messages (`on_peer_message`) from gated content-changing edits (`on_peer_message_edited`);
  `WebhookDispatcher` (`src/tg_cadence/webhook.py`) fails closed when `WEBHOOK_URL` lacks `WEBHOOK_SECRET` and delivers `daemon_activity` single-attempt (`max_retries=0`) so unreachable receivers never stall motor cadence;
  `Humanizer` (`src/tg_cadence/humanizer.py`) exposes `register_handler(job_type, handler)` + `JobContext.in_chat(...)`, cancels orphaned `queued`/`in_progress` jobs on `start()`, and fails closed via `WritePolicyError` when a contact row is absent or ineligible ([ADR 0004](docs/adr/0004-humanizer-cadence-and-debounced-webhooks.md)).

## Security & Deployment Hygiene

- Keep this repository deployment-target neutral (zero hostnames, VPS paths, or provisioning-repo specifics);
  standalone `tg-cadence` operation without Envoy is a non-goal ([ADR 0005](docs/adr/0005-cross-repo-delay-boundary-and-style-stratification.md)).
- Never read or print secrets (`.env`, `auth.json`, `creds.json`, session files, `MCP_SECRET`, `WEBHOOK_SECRET`, private SSH keys, or real phone numbers) in chat, logs, or docs;
  CLI subcommands in `src/tg_cadence/cli.py` must format Pydantic `ValidationError` exceptions via `_format_validation_error` (`include_input=False`) so rejected secret inputs are never echoed to `stderr`.

## Test & Verification Gate

- `.venv/bin/pytest && rig check-docs && rig reflow-docs --check` (or `uv run pytest && rig check-docs && rig reflow-docs --check` when `uv` is installed).
- In Antigravity offline sandboxes, create linked feature worktrees under `.worktrees/<slug>` (`Workspace: "inherit"`) so the root `.venv` stays inside the mounted workspace boundary and `pyproject.toml` (`pythonpath = ["src"]`) resolves each worktree's own code without network access.
