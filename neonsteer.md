# Neon assignment · Implement Mater M00–M06

You own implementation and verification of the first complete Mater kernel in `WillBeebe/mater`. Work through M00, M01, M02, M03, M04, M05 and M06 in order. Continue through each green checkpoint without waiting for another prompt. Return a reviewable commit sequence and evidence at M06. Stop there for independent architecture review.

The goal is bounded, reactive, recoverable computation. Demonstrate it by correcting one observation. Its derived values become unreadable immediately, only its branch recomputes, a decision creates a retained duty, and the duty survives a lost commit reply and a lost receiver reply. The other branch stays readable and unchanged. A later verified receipt closes the original duty exactly once. Keep the kernel small enough to audit in full.

## 1. Pin the assignment and establish the base

Use these revisions in the WillBeebe organization. They were checked against remote main on 2026-12-27.

| Repository | Revision | Use |
| --- | --- | --- |
| catena | `45ac1ca2c1a08092daf33ad4a0c59a9f70a5f2e5` | [Work queue and handback](https://github.com/WillBeebe/catena/blob/45ac1ca2c1a08092daf33ad4a0c59a9f70a5f2e5/plans/mater/README.md), NECTERE.md and HOSTS.md alongside it |
| mater | `5a7a5d313de7c4a3bc154f1f6cf83aaccc1a0a2f` | Design revision. Read AGENTS.md and all three documents in [docs/kernel](https://github.com/WillBeebe/mater/tree/5a7a5d313de7c4a3bc154f1f6cf83aaccc1a0a2f/docs/kernel) before editing |
| mater | `2edb531dc7daf6c3b3f7869ebfe6b3a102167915` | v0.4.0 behavior for M00 |
| ada | `8d15c580454f8e755fd385350f46569ca369b9dc` | Read-only host reference |
| nectere | `c74c0ce1858828eccf2336e16aef2556f982bc1a` | Read-only host reference on main |
| fari | `a0a1b41f9160470a7ac2599872d2d06f614ec008` | Compiler source for new Fari 5 policy |

In Mater, CONTRACT.md controls public signatures, bytes, order and semantics. IMPLEMENTATION.md controls ownership and exit checks. ACCEPTANCE.md is the independent oracle. Execute every numbered requirement and variant even where this prompt summarizes them. Read pinned sources with `git show <sha>:<path>` or use isolated checkouts. Follow current repository instructions. Report any material conflicts with a minimal reproducer.

1. Fetch origin. Record the exact current main SHA, compare against the design revision and inspect any work already present. Use a clean isolated worktree and a dedicated implementation branch from up-to-date Mater main. Preserve dirty worktrees, including any Nectere release branch. If a ticket has landed, verify its evidence and implement only gaps. Existing memory cases M01–M14 and similarly named Ada milestones do not establish kernel progress.
2. Keep one serial integration owner, one reviewable change per ticket. Each ticket starts from the verified result of its predecessor. Commit passing changes locally. Preserve the branch for review. Follow any separately authorized publication instructions. No direct main changes, release, deployment or live writer in this assignment.
3. Track case ID, expected behavior, test name, observed result and evidence path outside the source tree as you go. Keep durable tests, synthetic fixtures and source in Mater. Store logs, measurements and machine details in run artifacts. If context resets, read the last verified SHA and case list, check the actual tree, then resume at the first unproved requirement.

## 2. Use what already landed in the hosts

Both Ada and Nectere pin Mater v0.4.0 and Eventum v0.5.0. Treat their code as compatibility evidence and a source of failure scenarios. Keep them read-only. Mater must work with neither repository present.

**Ada.** Read `obligation.go`, `store.go`, `view.go`, `tatrix/reconcile/{bridge,obligations,bridge_test}.go`. Trace intake, `CommitDecisionAndSlots`, `DispatchPlanned`, `ReconcileSending`, `ReconcileWake`, `ReconcileUnknownOperation` and `StartupCatchUp`. The Tatrix bridge already connects durable Eventum facts, bounded catch-up, affected work and receipt lookup. Use synthetic tests to exercise lost signals, retained backlog, a stale revision, reserved spend, a lost reply and an unresolved duty. The generic state machine must also accept valid late evidence from observing and held states. Ada owns its campaign graph, storage, rollout ledger, cursor, experiments, self-model and business decisions. Leave all of them there.

**Nectere.** Read `internal/turnloop/runtime/{interfaces,mater_recovery,dispatch,outbox,mater_recovery_test}.go`. Trace `DecideTurnLoopRecovery`, `MapLookupToMaterEffect` and `reconcileLookupWithMaterLocked`. Preserve the existing pure reducer API, bounded recovery, host-owned guards, native action IDs and outbox semantics. Nectere already has the standalone `sdk` v0.1.0, `exthelper` compatibility and a separate `integration/extcompat` module using extensions v1.4.0. Leave helper and SDK work alone. The kernel must be usable without a protocol, plugin or TurnLoop.

**Write paired recovery tests.** Nectere's adapter treats a clean negative from its actuator as authoritative non-execution. Ada's standard receipt path can exhaust its evidence and return uncertain. The generic host must supply a verified classification. A plain miss or timeout cannot prove absence. Require evidence excluding delayed execution for `ProvenAbsent`. Preserve `effect.Recover` and all R01–R20. Test the same uncertain operation with and without durable receiver deduplication covering the whole uncertainty interval. Even `RetrySame` requires fresh gates and identical ID, reservation, destination and payload. Count receiver mutations independently of sender attempts and recorded settlements.

At handback map each host behavior above to a generic test or an explicitly deferred host check. No claims of consumer parity from the synthetic reference host.

## 3. Preserve these boundaries throughout

- One scope, one accepted trigger and one atomic proposal per pass. The graph tracks dependencies. The program computes proposals. The existing root runner owns lifecycle. The host owns identity, consistent reads, durable commits, authority, scheduling, grants, I/O, receipts and recovery. Nexum remains a sibling authority system. Advice, evidence and wakes cannot grant permission.
- Keep `graph` independent of root. `kernel` may import root and graph. Root must never import kernel. Root may forward to leaf `budget`. Keep `obligation` independent of root and reuse `effect`. No clock, goroutines, storage, ambient cache, network, model, domain types or second runner in pure execution. No generic production store. No downstream imports.
- Preserve `go.mod`, `go.sum`, existing fixture bytes, taskpoll policy and all public compatibility contracts. Only Mater and pgwire v0.1.1 in the module list. Keep CAS in its existing permitted boundaries. No replacements or added dependencies. Add each new pure package to BOTH `Makefile` and `deps_test.go` when introduced. Check transitive dependencies. Include package docs and external-package tests.
- Use stdlib Go for structure and orchestration, bounded Fari 5 for policy, synthetic data only. No Python. Record compiler revision, invocation, source digest, checked-in output and replay tests for new policies. Build faric from the pinned wire module into a scratch directory. Verify generation twice against the new checked-in output. Leave older generated files untouched. The pinned compiler can produce different Go scaffolding for existing effect policy.
- No F01/F02 compiler integration, SDK migration, host edits, consumer pin bumps, release qualification or new services. Do not require a compiler at runtime.

For a new Fari application policy, use the following command pattern. Set the variables to the pinned Fari checkout, scratch directory, generated package name, output path and policy source. Generate in scratch first and record the actual command with portable paths.

```sh
GOWORK=off go -C "$FARI_ROOT/wire" build -mod=readonly -o "$SCRATCH/faric" ./cmd/faric
"$SCRATCH/faric" app -experimental-app -profile go -target go_app \
  -package "$PACKAGE" -o "$OUTPUT" "$SOURCE"
```

## 4. Execute these seven changes

### M00 · Prove existing behavior first

Own external compatibility tests and synthetic fixtures under `testdata/kernel/v1`. No production changes. Compile a v0.4.0 consumer against root, decision and effect APIs. Pin constructors, method sets, enum values, nil/empty semantics, sentinel identity and request, binding, decision, operation and version vectors. Freeze exact ledger JSON for empty, held, settled, bounded eviction and legacy omitted fields. Check round trips and conservation.

Run on the untouched implementation. Flip one expected byte in a disposable copy, observe a specific failure and discard the mutation. Record module and dependency lists, Go version, existing 53 core checks and additive suites, baseline timings and allocations where measurable. Mark nonexistent graph measurements unmeasured. Freeze these fixtures for M04.

### M01 · Compile and inspect an immutable graph

Own `graph/`, dependency checks and fixtures. Implement the exact v1 `Compile`, `Decode`, plan getters and `Affected` API. Use a single validator. Bound raw and canonical bytes, nesting and counts before expensive allocations. Reject duplicate or case-aliased fields, malformed UTF-8, nulls, unknown fields, wrong numbers, missing fields and trailing data. Use the specified diagnostic priority and deterministic location. Never echo payloads.

Canonicalize nodes and ports, preserve slot order, deep-copy all inputs and outputs. Match the single-line contract vector exactly, excluding newline. Expected SHA-256 is `0b5005710b25be004c8e70e1776fff55ee2111ddfe1b0fbef98b546820883316`. Choose the smallest ready ID at every extraction. Count repeated producer edges correctly. Return only reachable compute nodes in plan order. Cover G01–G07, exact and excessive limits, disconnected cycles, mutations, diamonds, repeated ports, bounded fuzzing and an independent reachability scan. Report complexity.

### M02 · Bind policy and prepare immutable inputs

Own `kernel/profile.go`, `input.go`, `bind.go`, tests and dependency checks. Implement `Bind`, `Prepare` and `Prepared.Version`. Require exact policy pins, ordered signatures, declared slots, authorized capability and purpose pairs, schemas, reviewed profile digest and `mater.ValidateManifest`. Reject overflow and any plan exceeding fresh-pass ceilings. No slots for projection scopes.

Verify complete previous and current source vectors and the exact change set. Distinguish explicit unavailability from a missing entry. Handle revision rollback, lineage change, status-only change, revocation and return to the same bytes. Require the new obligation's request binding on changed input. Seed all inputs initially. Cache each node against its exact transitive support. A stale clean parent requests a bounded read-only rebuild with zero effects. A graph or profile change requires that rebuild before new work.

Implement the precise `mater.graph.guard/v1` tuple in contract section 2. Keep the full guard version separate from per-node support. Preserve logical IDs across owner changes. Reject zero or foreign prepared values at execution. Cover P11–P13 and P15, mutable caller data and a synthetic host `Next` with conservative byte and item counts.

### M03 · Evaluate one bounded pass

Complete `kernel/`. Make `Program.Decide` directly satisfy `mater.Reducer[Prepared, Proposal]`. Exercise it through `mater.NewWithReducer`. Evaluate each affected node at most once in order. Give it only named dependencies. Propagate denial ahead of abstention, skip blocked children and keep healthy branches independent. Check all limits with safe arithmetic, including last-node overflow. A malformed result, panic, trap or illegal slot discards the entire candidate. Keep diagnostics and semantic traces free of raw data.

Test P14–P17, canceled and stale work, ambiguous commit, queued triggers, identical replay, isolated concurrent inputs, mutable buffers and zero idle calls. Use the existing runner's cancellation and retry boundaries. No partial cursor or view publication. Demonstrate an independent expected-call table for the two branches.

### M04 · Extract the budget ledger without changing consumers

Own `budget/`, only ledger-related root code in `boundary.go`, tests and dependency checks. Move one implementation and reuse the generated arithmetic. Forward root aliases, constants, constructors and identical sentinel values. Preserve all M00 bytes and source usage. Keep IDs and fences in root.

Prove both directions of snapshot exchange, failed restore atomicity, concurrency, reserve, settle, release, overrun, bounded FIFO eviction and errors.Is identity. Report reflection-visible type path changes. Demonstrate why durable terminal records must outlive cache eviction. Maintain held + spent + available = total with all terms nonnegative.

### M05 · Retain duties through uncertainty

Own `obligation/`, tests and dependency checks. Implement `Transition(State, Event) (State, error)` with bounded Fari policy and a thin Go adapter. Follow the complete contract state table. Use a handwritten independent matrix covering every state/event pair, invalid zero, numeric and string values, refusals, duplicate and contradictory receipts, wrong identity, revocation and late settlement. Keep delivery state separate from business approval.

Reuse `effect.Recover` only after durable sending. Preserve the hold during pending or unsafe uncertainty. Handle verified absence plus withdrawn permission as a separate proven-unused release case. Require verified binding, issuer and cost before settlement. An overrun blocks conflicting work. A late valid receipt closes accounting without restoring rights. Cover pure portions of H03–H08 and leave persistence proof for M06.

### M06 · Demonstrate the complete lifecycle

Own additive `contracttest.Graph` and `contracttest.Lifecycle` entry points, a synthetic reference host, tests and fixtures. Explicitly distinguish reference, consumer and shadow mode. Missing consumer callbacks must fail qualification. Use actual new public APIs. Keep the reference store and dispatch logic test-only. Reuse existing durable replacement and checkpoint classification where appropriate.

Use the exact eight-node, six-port, two-slot fixture and pins from ACCEPTANCE.md. Both branches share one obligation scope with capacity two and budget two. Use a fake clock, deterministic barriers and an independent durable receiver. Prove each row before advancing.

| Step | Required observation |
| --- | --- |
| T01 | Initial zeros. Six calls in alpha view, ready, check then beta view, ready, check order. Two keeps, zero slots, two available. |
| T02 | Correct alpha to revision 2 and value 1. Fence its old reads and late publication immediately. Beta remains readable. |
| T03 | Resolve identical retry, reject conflicting reuse, drop every signal, reconcile from storage. Exactly three alpha calls. Beta bytes, version and count unchanged. |
| T04 | Lose the corrected commit reply. Reopen under a new epoch. Recover the same committed result, cursor through both requests and one planned slot. No further evaluation or hold. |
| T05 | Durably reserve and mark sending before I/O. Apply at receiver, interrupt sender before recording. One receiver mutation, zero settlements, one held, one available. |
| T06 | Two uncertain lookups without durable deduplication. Same ID and hold, still one send. |
| T07 | Verify applied receipt, repeat it, then contradict it. Settle once, quarantine the conflict. One mutation, zero held, one spent, one available. |
| T08 | Upgrade and replay both keys. Preserve old bindings. Replay pinned log in an empty sender-free shadow. Match semantic trace including the slot proposal. Zero replay sends. |

T03 and T04 describe one corrected computation and its commit. Count attempted work separately. Only the initial and corrected passes yield new committed computation. Separate transport, epoch and timings from semantic comparison.

Run every H01–H12 variant, including intake and claim races, capacity, interrupted sending, both deduplication cases, bad receipts, corrupt budget, stale owner/revision/task generation, lost checkpoint acknowledgment, drain timeout, detach/reattach and new evidence during uncertainty. Use fresh child processes and real temporary stores for crash claims. Reopen persisted bytes and check both sides of each fault. Kill only children the test owns. A returned error, sleep or in-memory reconstruction cannot demonstrate crash durability.

Repeat with independent scopes and reversed scheduling. Include broken doubles for duplicate send, stale publication and vanished hold. Show the comparator detects the first divergence. Preserve all existing suites. Report G01–G07, P11–P17, T01–T08 and H01–H12 separately, 34 named cases plus their variants. Benchmark zero, one and both dirty branches at the same limits with repeated runs, calls, timings and allocations.

## 5. Verification and handback

Pre-cache the exact existing dependencies. Run from Mater root. Save commands, exit codes and actual failure seeds. Run the final three commands for every ticket before committing, plus that ticket's targeted checks when its packages exist.

```sh
export GOWORK=off GOPROXY=off
go version
go list -m all

# M00
go test -race -count=1 -v ./contracttest
# M01
go test -race -count=1 ./graph
go test ./graph -run '^$' -fuzz '^FuzzDecode$' -fuzztime=20s
# M02
go test -race ./graph ./kernel
# M03
go test -race -shuffle=on ./kernel ./graph .
# M04
go test -race . ./budget ./contracttest
# M05
go test -race ./obligation ./effect ./contracttest
# M06
make conformance
go test -run '^$' -bench . -benchmem -count=5 ./kernel ./contracttest

# Every ticket
GOWORK=off GOPROXY=off make verify
git diff --check
git diff --cached --check
```

Confirm test and benchmark names actually ran. Inspect final diff against the starting SHA, including new files and dependency boundaries. Re-run conformance and verification on the final clean revision. Diagnose pre-existing failures on the untouched base. Fix implementation failures and retry. Never weaken an oracle, regenerate old fixtures to match new output, hide skipped cases or mark missing evidence green. For a genuine contract blocker, preserve completed work and return the smallest failing synthetic example, exact clause, impact and blocked tickets.

Return one compact row per ticket with base and result SHA, prerequisites, changed paths, API and format changes, tests and exits, negative control, observed evidence and outstanding gaps. Attach module and pure dependency reports, fixture digests, Fari reproduction, case-to-test index, expected versus observed trace, crash matrix with persisted counts and ID equality, benchmark results, and rollback notes. Identify the branch and final SHA. State clearly which host checks remain unrun.

End with a recommendation for independent M06 review. Identify readiness for C01, N01 after N00, F02 after F01, L01 after V01, and eventually A01 after F02. Implement none of those tickets here.
