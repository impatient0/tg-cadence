# Human-in-the-Loop Domain & Schema Contract Gate (`contract-change-gate`)

## Core Principle

Public contracts, persistence schemas, wire protocols, and state-machine invariants form the structural spine of a repository and require explicit human approval before modification.
A contract is an **observable shape** consumed outside the atomic change boundary:
wire payloads, persisted data, published library or SPI surfaces consumed outside the repository or independently deployed unit, documented state-machine semantics, or internal boundaries explicitly locked in `AGENTS.md`.
Language-level visibility (`public`, `export`) does not by itself make a symbol a contract.
An isolated Worker subagent in [`skills/dispatch/SKILL.md`](../skills/dispatch/SKILL.md) must never invent, alter, or weaken a system contract to make a local slice or test pass.

---

## Governed Artifacts & Boundaries

Unless a project's root `AGENTS.md` narrows or expands this list, the following five categories are strictly human-gated:

1. **Persistence & Database Schemas:**
   - SQL migration files (Liquibase, Flyway, Prisma, Alembic, raw `.sql` migrations), table/index definitions, ORM entity column mappings, and transaction isolation levels.
2. **Wire Protocols & API Schemas:**
   - OpenAPI/Swagger specs, Avro schemas (`.avsc`), Protobuf definitions (`.proto`), GraphQL schemas, REST route signatures, and event/message payload contracts (such as Kafka topic schemas).
3. **External, Published, or Locked Cross-Boundary Interfaces & SPIs:**
   - Exported service interfaces, library entry-point signatures, domain repository contracts, and DTO/value-object shapes consumed outside the repository, across independently deployed units, across internal boundaries explicitly locked in `AGENTS.md`, or serialized directly onto a governed wire or persistence format.
   - Signatures consumed only by callers within the same atomically deployed repository (and not explicitly locked in `AGENTS.md`) are not governed;
     change them directly and update all callers.
4. **State Machines & Concurrency Invariants:**
   - Enumerated lifecycle states, legal state transitions, idempotency keys, lock/lease acquisition order, and retry/backoff policies.
5. **Security, Auth & Runtime Topology:**
   - Authentication/authorization middleware, permission scopes, cryptographic parameters, dependency manifests (`package.json`, `pom.xml`, `build.gradle`, `Cargo.toml`, `go.mod`), and deployment/container descriptors.

---

## Gate Rules by Execution Gear

### 1. Gear 1 — Interactive Pairing (Default Mode)

When collaborating directly with the user in the main session:
- Propose the exact signature, schema diff, or state transition in chat (or in an ADR under `docs/adr/`) and confirm with the user before writing the implementation.
- Once confirmed by the user in conversation, edit the contract files directly in the linked worktree and cite the decision in the commit message or ADR.

### 2. Gear 2 — Autonomous Dispatch ([`skills/dispatch/SKILL.md`](../skills/dispatch/SKILL.md))

During `/dispatch` triage and Worker execution:
- **Triage (Gate A):**
  If a candidate item requires designing a new governed contract or altering an existing one without an already-approved specification, the Tech Lead must place it in **Bucket 2 (Ask User First)**.
- **Authorized Contract Execution:**
  A Worker subagent may create or modify a governed contract file **only** when the grounded Task Brief explicitly includes the approved signature, schema definition, or ADR section reference.
- **Worker Stop Trigger #1:**
  If a Worker discovers mid-slice that completing its task requires touching any governed contract not explicitly authorized in the Task Brief, it must halt immediately and report the exact file, symbol, and required change back to the Tech Lead.

---

## Propagating Authorized or Ungated Changes

When a governed contract shape change is authorized, or an internal signature is not governed, update **every in-repo caller** (production and test) in the same slice.
Keeping an old in-repo call shape via overloads, defaulted or telescoping constructors, optional parameters, or adapters is **not** preserving a contract;
it is an in-repo compatibility shim and a review defect.
Compatibility shims (including time-boxed deprecation windows) are legitimate only at governed external boundaries or runtime framework reflection boundaries (such as ORM/serialization no-arg constructors) and must cite the governing spec or framework requirement.

---

## Cold Verifier Audit Check ([`agents/verifier.md`](../agents/verifier.md))

When auditing a diff under Check 3 (**Human-Gated Boundary Compliance**), the Cold Verifier must fail the branch (`VERDICT: FAIL`) if any diff hunk changes the observable shape of a governed contract, or modifies a governed contract file or dependency manifest without an explicit authorization in the grounded Task Brief.

---

## Allowed Without Gate Activation

Internal implementation details that do not cross governed boundaries or alter observable contracts do not trigger this gate:
- Private helper functions, repository-internal classes, and local data structures.
- Signature changes to symbols consumed only within the same atomically deployed repository (and not explicitly locked in `AGENTS.md`), together with updates to all their callers.
- Test files, test fixtures, and mock implementations that conform to existing or authorized interfaces.
- Internal refactoring, performance tuning, or logging additions that preserve governed observable shapes, error contracts, and concurrency semantics.
