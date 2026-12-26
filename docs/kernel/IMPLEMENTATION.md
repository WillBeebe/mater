# Work orders for the Mater kernel

Start with **M00**. Use one work order per change. This file specifies implementation work. The [contract](CONTRACT.md) fixes semantics and the [cases](ACCEPTANCE.md) fix the oracle. For cross-repository order, host tickets and handback, see [Catena](https://github.com/WillBeebe/catena/tree/main/plans/mater).

## Working agreement

- Start from an up-to-date clean branch containing the prerequisite changes. Read [AGENTS.md](../../AGENTS.md) and the relevant production code. Confirm the interface names against the target revision. Do not edit a downstream repository here.
- Work inside the paths of one ticket. New Go packages include package documentation and external-package tests. Include source, compiler invocation, pinned source hash, checked-in generated output and replay tests for Fari policies. Use the existing Fari 5 application path where it can express bounded rules. Keep Go responsible for structural traversal, I/O and orchestration. No handwritten edits to generated files.
- When adding a pure package, update both `Makefile` and `deps_test.go` in that ticket. Serialize changes to these two files. Include each pure package in the allowlist checks. Never relax a boundary to make an import work.
- Preserve `go.mod`, `go.sum`, public runner APIs, root snapshot shapes and existing golden files. Never include a local workspace, speculative dependency, machine-specific path or private data. New fixture outputs require an independently specified expectation.
- Every ticket must finish with `GOWORK=off GOPROXY=off make verify`, `git diff --check` and a handback identifying tested and untested claims. Cache the pinned dependencies first. If a pre-existing failure occurs, reproduce on the untouched base and report separately. Include the actual shuffle seed when diagnosing failures.

### M00 — Freeze the baseline

**Needs** the v0.4.0 behavior at `2edb531dc7daf6c3b3f7869ebfe6b3a102167915`. **Owns** new external compatibility tests and synthetic fixtures under `testdata/kernel/v1`. No production edits.

1. Capture the public surface in [mater.go](../../mater.go), [boundary.go](../../boundary.go), [policy.go](../../policy.go), [decision/cache.go](../../decision/cache.go) and [effect/recovery.go](../../effect/recovery.go). Write a consumer compile test for the old types, constructors, method sets, status values and error identity. Preserve nil/empty input distinctions where the existing API distinguishes them.
2. Pin concrete expected JSON for an empty ledger and one with a hold, settlement and bounded eviction. Include a previous snapshot with omitted optional fields. Check exact round-trip, totals and `errors.Is`. Fix the old request, decision, operation and version vectors before moving anything.
3. Save baseline Go version, `go list -m all`, `go list -deps` per pure package and core/additive suite results in review evidence. Record time and allocations for fixed synthetic no-change and one-change scenarios where existing paths allow it. Mark graph metrics unmeasured before the graph exists.

**Exit**. The tests pass before refactoring. Alter one expected byte in a disposable test run and prove a failure, then discard the mutation. No change to published APIs.

### M01 — Compile and inspect graphs

**Needs** M00. **Owns** `graph/`, dependency checks and graph fixtures. Read contract section 1 and G01–G07.

1. Define the wire structs, limits, typed diagnostic and private compiled plan. Implement bounded decode and structural validation, then canonicalization, digest, scheduling and reverse edges. Keep schema logic in one compiler used by both entry points.
2. Preserve stable order for mixed ready sets, repeated producers, multiple disconnected components and empty changes. Implement `Affected` without leaking mutable slices. Reject huge declared collections before allocating neighbor lists. Document complexity in nodes, edges and payload bytes.
3. Add the pinned single-line vector, diamond, fan-out, disconnected cycle and duplicate-key tests. Fuzz decode and permutation invariance with a bounded corpus. Compare against an independent reachability scan.

**Exit**. `go test -race -count=1 ./graph` and `go test ./graph -run '^$' -fuzz '^FuzzDecode$' -fuzztime=20s` pass. Compile neither invokes reducers nor imports the root or any provider.

### M02 — Bind profiles and prepare snapshots

**Needs** M01. **Owns** `kernel/profile.go`, `kernel/input.go`, `kernel/bind.go`, tests and dependency checks. Read contract section 2, P11–P13 and P15.

1. Define the Profile, typed bindings, data envelopes, source versions and private immutable Prepared state. Bind exactly one implementation per declared signature. Compare name, policy pin, schema and ordered slot descriptors. Validate `ProfileManifest` including permitted outputs and rights. Count all slot ceilings without overflow. No effects in projection scopes.
2. Build the support set for each computed node. Verify supplied changes against the previous committed vector. Reject wrong lineage reuse, generation rollback, altered digests and missing sources. Distinguish an unavailable observation from malformed input. Check clean boundary parents without recomputing their branch.
3. Derive `Prepared.Version` and test it under shuffled declarations, transient owner changes, evidence correction, profile upgrade and identical replay. Prevent passing a Prepared from another program or a zero value into execution. Cover copied buffers and mutable caller maps.

**Exit**. `go test -race ./graph ./kernel` passes with synthetic fixtures. Submit an example host `Next` returning a valid versioned snapshot in a test. No new runner or durable write.

### M03 — Evaluate a bounded pass

**Needs** M02. **Owns** remaining `kernel/` files and tests. Read contract section 3 and P14–P17.

1. Implement `Program.Decide` directly as a root reducer. Evaluate reachable nodes once, resolve named dependencies and collect outcomes in plan order. Reserve capacity for the full pass. Check limits during execution and before admitting results. Do not re-evaluate unrelated branches or skip a required veto.
2. Reject malformed, aliased, oversized or out-of-order output. Isolate reducer failure, return a stable error without raw payload and discard the entire candidate. Make the no-change path demonstrably idle. Expose ordered test traces without global instrumentation.
3. Bind to `mater.NewWithReducer` in a synthetic test host. Show that a stale guard, cancellation, a late result or an ambiguous commit does not publish partial state. Use the existing lifecycle and bounded retry behavior.

**Exit**. `go test -race -shuffle=on ./kernel ./graph .` passes. Submit an independent table of expected node calls and effects for the two branches. A single reducer wrapping all application behavior cannot satisfy branch isolation.

### M04 — Extract accounting without changing callers

**Needs** M03 and M00 fixtures. **Owns** `budget/`, ledger portion of `boundary.go`, tests and dependency checks.

1. Move the ledger, snapshot, limits, reservation errors and their helpers together. Keep one implementation of the generated arithmetic and state. Use root type aliases, constant forwards, identical sentinel error values and constructor wrappers. Keep request identities, operation IDs and fences in the root.
2. Exercise old-to-new and new-to-old snapshot exchange, failed restore atomicity, bounded FIFO eviction, reserve/settle/release, overrun and concurrent calls. Verify error identity in both directions. Check public serialization explicitly if Go type paths change.
3. Do not add another source of truth for terminal IDs. Demonstrate why host-level replay detection must outlive ledger cache eviction.

**Exit**. `go test -race . ./budget ./contracttest` passes. No changes to old fixture bytes or to root consumer source. Document any reflection-visible change before integration.

### M05 — Model retained obligations

**Needs** M04. **Owns** `obligation/`, tests and dependency checks. Read the state table, [effect](../../effect/recovery.go) and H03–H08.

1. Encode legal transitions and stable refusal reasons using bounded Fari policy and a thin Go adapter. Define slot status independently of business acceptance. Make invalid zero values fail closed. Preserve the root scope kind constants.
2. Reuse `effect.Recover` to classify open sending operations. Require verified receiver facts and current gate inputs from the host. Refuse fresh dispatch from a held slot unless the same ID and binding are safe to retry. Death between reserving and persisting belongs to host tests.
3. Test all state/event pairs, including invalid numeric and string values, terminal duplication, late receipts after revocation, and conflicting identities. Compare against a handwritten expected table independent of the generated implementation.

**Exit**. `go test -race ./obligation ./effect ./contracttest` passes. No storage, receiver, grant issuance or clock dependency. Preserve all original recovery outcomes.

### M06 — Prove the first full lifecycle

**Needs** M05. **Owns** additive `contracttest` harness, synthetic reference host and tests. No new generic production store.

1. Add distinct `Graph` and `Lifecycle` test entry points. Specify the host harness with operations to inject a fact, stop or reopen, drive a pass, inspect a view, vary a gate, inject a receipt and count receiver changes. Explicitly identify reference versus consumer mode. Missing consumer hooks must fail or report unsupported coverage and block qualification.
2. Implement T01–T08 and H01–H12 with an isolated receiver, deterministic barriers and a synthetic persisted host. Reuse existing durable replacement in **tests** where helpful. Crash tests reopen from bytes with a fresh instance. Verify state both before and after restart.
3. Test negative controls for duplicate send, unguarded publish and disappearing hold. Run with two scopes and reversed scheduling. Export aggregate evidence and deterministic synthetic traces. Include no real data. Benchmark 0, 1 and all branches dirty using the same limits and repeated runs.

**Exit**. `make conformance` and `make verify` pass. Supply a trace diff against [the oracle](ACCEPTANCE.md) plus benchmark command and counts. Existing suites still report their original cases. Hand off to Fari parity, Nectere shadow integration and Catena qualification. This does not enable a live writer.

## Review handback

Return the ticket ID, exact base and result revisions, files changed, API decisions, test commands with exit codes, fixture digests, negative control results, before/after measurements, unmeasured items and next eligible tickets. If a contract cannot be implemented as written, provide a minimal synthetic counterexample and identify the blocked clause. Do not redefine the expected result inside a failing test.
