---
collection: true
description: Architecture Decision Records governing tg-cadence domain boundaries, data model, MCP surfaces, authentication, and humanized MTProto execution.
---

# Architecture Decision Records (`docs/adr/`)

Significant architectural decisions and rejected alternatives for `tg-cadence` are recorded in this collection.

<!-- AGENT-RIG:DOCS:START -->
<!-- Managed by `rig update` / `rig check-docs`. Do not edit between AGENT-RIG:DOCS:START and AGENT-RIG:DOCS:END. -->
## Documentation Index

- [`0001-record-architecture-decisions.md`](0001-record-architecture-decisions.md) — ADR 0001: Record Architecture Decisions — Establishes Architecture Decision Records under docs/adr/ as the canonical record for architectural choices and rejected alternatives.
- [`0002-domain-boundary-and-contact-model.md`](0002-domain-boundary-and-contact-model.md) — ADR 0002: Domain Boundary, Contact Capability Model, and Local SQLite Mirror — Defines the strict boundary between tg-cadence and external LLM agents, establishes the SQLite WAL + FTS5 schema, replaces workflow policy enums with contact tags plus a write-capability firewall, and hardcodes MTProto safety filters.
- [`0003-dual-mcp-surfaces-and-hmac-tokens.md`](0003-dual-mcp-surfaces-and-hmac-tokens.md) — ADR 0003: Dual MCP Surfaces and Stateless HMAC Capability Tokens — Specifies the dual multi-chat (/mcp, /mcp/ro) and chat_id-free single-dialog (/mcp/dialog) MCPServer HTTP surfaces and stateless HMAC capability tokens.
- [`0004-humanizer-cadence-and-debounced-webhooks.md`](0004-humanizer-cadence-and-debounced-webhooks.md) — ADR 0004: Humanized Outbound Cadence, Human-Takeover Guard, and Debounce Webhooks — Defines the per-chat humanized outbound state machine, human-takeover collision guard, conditional presence teardown, and typing-aware incoming burst webhook.
- [`0005-cross-repo-delay-boundary-and-style-stratification.md`](0005-cross-repo-delay-boundary-and-style-stratification.md) — ADR 0005: Cross-Repo Delay Boundary, Raw Inbound Webhooks, Viewport Holds, and Stratified `StyleProfile` Sampling — Moves burst debouncing and presence lifecycle out of tg-cadence into Envoy, adopts raw inbound webhooks and Envoy-parameterized viewport holds plus leave_chat, removes standalone tg-cadence dual-mode maintenance, and stratifies StyleProfile sample_turns across turn shapes and session time gaps.
- [`0006-mechanical-transport-and-static-visibility-fuses.md`](0006-mechanical-transport-and-static-visibility-fuses.md) — ADR 0006: Mechanical Transport Boundary, Static Visibility Fuses, and Cadence Protocol `v1.2` — Removes mutable per-contact policy columns and contact-admin surfaces from tg-cadence, adopts static transport visibility and write fuses, rebrands admin tokens to control with caller-scoped mint_dialog_token, adds cancel_outbound_jobs and last_human_message_at, and cuts over to Cadence Protocol v1.2.
<!-- AGENT-RIG:DOCS:END -->
