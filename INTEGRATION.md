# Embedding Mater without moving authority

**Contract v0.1 · adapter guide.** Start with the wake loop, a read-only shadow projection, or the pure effect recovery comparison. Import `github.com/WillBeebe/mater` (its stdlib-only subpackages `activity`, `decision`, `taskpoll`, `effect`, `durable`, `memory`, and `projection`, plus `checkpoint` and `contracttest` which use `pgwire/cas`). During local multi-repo development use a `go.work` workspace (`GOWORK`) across sibling checkouts so every `go.mod` stays `replace`-free; pin immutable tagged releases (`v0.3.0+`) before release. No repository has to import a peer's `internal` packages.

## First integration

1. Keep the existing store, receiver, IDs, verifiers, budgets, model broker and deployment policy. Select one stable `Scope` and pin it with `ProfileManifest` / `ValidateManifest` (input schema, limits, permitted evidence, specialist versions and outputs). Use `NarrowGrant` on profile updates so changing a profile can revoke rights but never widen an already-admitted operation.
2. Build a **shadow projection** from approved read-only facts. No writer lease, action adapter, provider key or paid route. Use `effect.Compare` / `effect.CompareRecovery` to compare host classifications against `effect.Recover` in memory before switching a recovery branch. Authority, continuity or duplicate-effect disagreement blocks promotion.
3. For a real obligation, use a separate `Host[I,O]` on the authoritative store, optionally supplying `Options{Clock, OnTransition}` via `NewWithOptions` (or `NewWithReducer` with `Reducer[I,O]`). `Options.Clock` is plumbed into both retry backoff delays and `activity.NewWithClock`, making missed-wake reconciliation and stale retries deterministically testable (for example under `testing/synctest`) without real sleeps; wake-loop-only adopters can call `activity.NewWithClock(clock)` directly while `activity.New()` preserves v2.0.0 behavior. `I` contains typed facts and protected references, the current duty and the unresolved slots. `O` contains a disposition, reason, local delta, cursor and ordered named slots. Keep denials as outcomes. The reducer never gets an actuator. `Commit` must validate the proposal and fence even if the reducer is local.
4. Exercise interrupted commits and a receiver that survives the sender. Change models between invocations. Verify recovery against the original binding. Test revoked permission, a stale owner, a late receipt and an inaccessible store. Run the applicable suites in `mater/contracttest`. Only then consider one opt-in class of **new** requests.

### Identity, fences, budgets, and policy boundaries

Mater exports pure, stdlib-only helpers in [boundary.go](boundary.go) and [policy.go](policy.go) for host transaction boundaries:

| Primitive | Meaning | Contract |
| --- | --- | --- |
| `TupleDigest(tag, fields...)` | Canonical versioned tuple SHA-256 | Avoids delimiter collisions across arbitrary strings. |
| `RequestKey`, `RequestBinding`, `CheckRequestReplay` | `(scope, authenticated source, request ID)` + `(destination, conversation, purpose, body digest)` | Classifies `ReplayNew`, `ReplayIdentical`, or `ReplayConflict`; blank bindings fail closed as `ReplayConflict`. |
| `DecisionKey`, `DecisionKeyFromGuard` | `(scope, trigger, step, evidence version)` | Stable across transient owner epoch and revision changes. |
| `OperationID(decisionID, slot)` | Stable retry key per `(decision, named slot)` | No timestamp, model, attempt number or process ID; empty inputs fail closed as `""`. |
| `Fence`, `ValidateFence` | Independent `(OwnerEpoch, Revision, TaskGeneration)` check | Rejects zero `OwnerEpoch` (`ErrInvalidFence`) and any single stale dimension (`ErrStaleFence`). |
| `BudgetLedger` | Conservative pre-I/O `Reserve`, `Settle`, `Release`, `Held`, `Available`, `Total`, `Spent` | Preserves holds while uncertain; settles actual cost (`<= reserved`) or releases provably unused holds. |
| `CheckWitnessSeparation` | Cross-family worker/witness check | Fails closed on empty or case-insensitive equal family names. |
| `WindowGate` | Mandatory track finality & raw retention (`RecordPreview`, `RecordFinal`, `TryApply`, `RawTracksRetained`) | Previews, absent tracks, and zero-value gates fail closed (`ErrWindowIncomplete`). |
| `PurposeProof`, `VerifyPurpose` | Scope/purpose/input/proof binding | Rejects empty or incompatible proof purposes (`ErrPurposeMismatch`). |
| `CheckpointExtension`, `VerifyCheckpointRepair` | Cross-store bridge recovery | Confirms exact extension (`ActualHead == NextHead != ExpectedHead`) before repairing a missing checkpoint. |
| `SpecialistSpec`, `ProfileManifest`, `ValidateManifest`, `NarrowGrant` | Pinned scope profile & monotone grant narrowing | Validates complete pins and intersects admitted vs updated rights. |

```text
intake transaction: authenticate, check capacity, CheckRequestReplay → ACK → Signal
pass transaction:   ValidateFence (owner + revision + task gen) + pins; record decision,
                    cursor, local changes and all slots, or none
sender:             claim slot; check current grant, WindowGate, PurposeProof, fence,
                    dependencies and BudgetLedger.Reserve; persist hold and sending
                    state → call receiver using original OperationID
receipt transaction: verify binding and issuer; record result, BudgetLedger.Settle and
                     follow-up event together → Signal
```

A full queue refuses **before** acknowledgement. State from different databases does not share an atomic transaction. Bridge with a durable intent and an expected head; after interruption verify the exact extension with `VerifyCheckpointRepair` and repair a missing checkpoint rather than issuing it again. No automatic handover between copied stores.

### What a lost response means

[effect.Recover](effect/recovery.go) classifies only **open operations previously marked sending**, and [effect.Compare](effect/compare.go) compares a host's native disposition against Mater's classification for shadow parity verification. Never feed unverified claims. A fresh planned action goes through the normal live gate. A closed one returns its stored outcome and quarantines conflicting receipts.

| Verified information | Recommendation | Host responsibility |
| --- | --- | --- |
| Applied or definitively rejected | `RecordApplied` / `RecordRejected`, even if revoked | Close the transport slot once and settle budget. Require independent business acceptance. |
| Pending | `Observe` | Keep original slot, cost hold and conflicts. Do not resubmit. |
| Proven absent, including no delayed completion | `RetrySame` only if `GateCurrent` | Recheck the fence and reservation immediately before sending. Otherwise refuse and release provably unused resources. |
| Uncertain | `Hold` unless both `GateCurrent` and `DurableDeduplication` cover the full gap | Preserve the budget and conflicting work. Reconcile by ID. No second provider or fresh commission. |
| Unrecognized input | `Hold` | Investigate. No action on a parsing error. |

An ordinary negative lookup is not proof of absence. A lost start on a receiver without lookup or durable deduplication remains uncertain. `RetrySame` is eligibility, never authorization.

### Rebuildable local memory (`mater/memory`)

Package [memory](memory/types.go) implements an identity-bound, rebuildable local memory engine (`Store` in memory and atomic `FileStore` on disk via `mater/durable` replacement + `SHA256SUMS` verification) satisfying invariants M01–M14 plus additive ingestion, invalidation, and durability contracts:

- Separates attributed historical evidence (`Evidence`, `Episode`, `Correction`, `Relationship` with `GrantsAuthority() == false`), live authoritative operational duties (`Ledger`, `Duty`, `Receipt`), and isolated `AdvisoryForecast` entries (`Observed == false`, `Promotable == false`).
- Performs deterministic bounded imports (`SnapshotSource` or `PagedSource`) with exact per-candidate accounting (`Indexed + Excluded + Duplicates + Quarantined == Total`), late-closure catch-up below high-water cursors, primary-over-lossy-export precedence, cross-placement conflict blocking regardless of wall clock, and fail-closed missing/inaccessible required sources.
- Enforces strict `(Tenant, Subject, Principal, Conversation, Purpose, Task)` isolation, first-wake budget ceilings that never clip mandatory vetoes/corrections/duties, instant revocation across both excerpts and cached `DerivedSummary` entries before refresh, and rollback (`RollbackGeneration`) that switches `CURRENT` while preserving the live operational `Ledger` and `Revocations`.

#### `SnapshotSource` vs `PagedSource` selection

`Engine.BuildGeneration` automatically upgrades sources via type assertion (`reader.(memory.SnapshotSource)`) and falls back to legacy [PagedSource](memory/types.go) when an adapter only implements paged reads:

| Interface | Use when | Session & cursor guarantees |
| --- | --- | --- |
| [SnapshotSource](memory/snapshot.go) | Adapter serves mutable databases, replacement bundles, or multi-page exports where key shifts or schema changes can tear pagination (`I01`–`I07`). | Opens one repeatable `SnapshotSession` per source (`OpenSnapshot`), checks non-empty / non-count-only `ReadBoundary` (`IsCountOnlyBoundary`), enforces schema matching (`entry.SchemaFingerprint`) and zero page-to-page boundary/schema drift (`ErrSnapshotDrift`), bounds pages/items/bytes (`SnapshotLimits`, default `100000` max pages, `ErrSnapshotLimitExceeded`), and always invokes `Close()`. |
| [PagedSource](memory/types.go) | Adapter exposes an already-consistent immutable append stream and existing callers should stay untouched. | Treated as `SourceModeDurableJournal`; preserves drop-in compatibility via legacy paging without requiring `OpenSnapshot`. |

`SnapshotMeta.Mode` governs incremental cursor retention during `BuildOptions{Incremental: true}`:
- `SourceModeDurableJournal`: stable append log. Retains `HighWaterSeq` and `OpenKeys` cursors only while `SnapshotMeta.Epoch` matches the prior build's baseline; an epoch change forces `PageCursor{}` (full rescan).
- `SourceModeReplacement`: full-state snapshot export (`!AllowsIncrementalCursor()`). Always forces `PageCursor{}` on incremental rebuilds and zeroes `SourceCoverage.Cursor` so deleted records never linger.

```go
src := memory.NewStaticSnapshotSource(memory.SourceModeReplacement)
src.SetSchema("schema/example-v1")
src.AddOrUpdate(memory.SourceRecord{
	SourceID: "journal-main", Placement: "local", Lineage: "lin-main", Role: memory.RolePrimary,
	RecordKey: "rk-1", LogicalID: "log-1", Version: 1, Seq: 1, Status: memory.RecordClosed,
	Tenant: "tenant-example", Subject: "subject-example", Principal: "reader-example",
	Conversation: "conv-1", Purpose: "recall", Author: "writer-example",
	Attribution: memory.AttributionSelf, Body: "synthetic observation",
})

gen, err := store.BuildGeneration(ctx, manifest, map[string]memory.PagedSource{
	memory.SourceKey("journal-main", "local"): src,
}, memory.BuildOptions{AutoActivate: true})
```

#### Live revocation propagation (`RevocationObservable`)

To preserve backward compatibility with existing hosts and test doubles, the 20-method `memory.Engine` interface is unchanged. Hosts that cache read projections attach via optional [RevocationObservable](memory/invalidation.go), implemented by both `*memory.Store` and `*memory.FileStore`:

- `RevocationEpoch() uint64` and `SubscribeRevocation(scope Audience, onInvalidate func()) (epoch func() uint64, detach func())` expose monotonic epochs and scoped callbacks, paired with `RevocationSubscriberCount() int` for leak checks.
- **H5 empty-purpose soundness**: `matchRevocationScope` matches `Tenant`, `Subject`, `Principal`, and `Conversation` symmetrically with empty wildcards, and **never** excludes solely on `Purpose` (`rev.Purpose != scope.Purpose`), ensuring derived projections cannot read suppressed evidence under a secondary purpose.
- **Atomic mutation boundary & lock-free dispatch**: `RevocationEpoch()` and each matching subscription's lock-free `epoch()` reader advance atomically inside the in-memory revocation mutation boundary before the store lock unlocks (leaving nonmatching subscribers' epochs unchanged); matching `onInvalidate` callbacks then run synchronously before `Revoke` returns with zero store or hub locks held (so observers may query the engine or call `detach()` directly inside `onInvalidate`).

#### Compatibility and `FileStore` rollback guarantees

- Staging writes validate manifest, sources, and `SHA256SUMS` under `staging/*.tmp` before swapping `CURRENT`; aborted builds or validation failures leave the active generation, `CURRENT`, and `Ledger` unchanged, and abandoned temp directories are swept on reopen.
- [FileStore](memory/filestore.go) preserves existing `0600` file / `0700` directory modes, 2-space JSON + trailing newline serialization, `identity.json` checks, and legacy on-disk fixtures (defaulting omitted optional fields cleanly).

### Projection invalidation and detachment lifecycle (`mater/projection`)

Package [projection](projection/projection.go) provides `View` (`New`, `NewWithOptions`) and the fenced subscription stack (`FencedView`, `FencedOptions`, `InvalidationHub[K]`, `Subscription` in [invalidation.go](projection/invalidation.go)) so long-lived hosts can bind projections directly to `RevocationObservable` without retain leaks or stale commits:

- **Detachment lifecycle**: `projection.AttachToHub(hub, key, view)` or `view.AttachInvalidation(epoch, detach)` binds a view to a hub or memory engine. Calling either replaces any prior subscription, increments the internal `attachGen` fence, and synchronously clears any prior pin/approval and cached value—so callers must invoke `Approve` or `ApproveSilent` **after** attaching. Both `Close()` and `Run` exit (`StateStopped`) detach the active subscription idempotently, leaving `0` retained subscribers.
- **ABA & load fencing**: `Approve` / `ApproveSilent` / `Revoke` synchronously invalidate cached results under the state mutex, while `Recover` snapshots `(epoch, attachGen, revision, pin)`, `Next` runs loader I/O lock-free, and `Commit` rejects publication with `Stale` if an intervening approve, revoke, or reattachment altered any fence token.

```go
view, err := projection.NewFencedWithHooks(scope, limits, projection.FencedOptions[Output]{
	OnPublish: func(_ mater.Guard, out Output) { metricsHook(out) },
}, loadFn, decideFn)
if err != nil {
	return err
}
defer view.Close() // idempotently detaches the active subscription on close or StateStopped

epochFn, detach := obs.SubscribeRevocation(audience, view.Revoke)
view.AttachInvalidation(epochFn, detach)
view.Approve("pin-example") // approve after AttachInvalidation, which clears prior pins
```

### Phase-aware single-file durability (`mater/durable`)

Package [durable](durable/replace.go) extracts atomic create-temp / chmod (`0o600` default) / write / fsync / close / rename / directory-sync replacement into a reusable primitive (`Replacer`, `ReplaceFile`, `SyncDir`, mockable `FS` / `OSFS`) with an explicit phase-aware outcome split:

| Phase range | Returned classification | Target disk state & caller rule |
| --- | --- | --- |
| `PhaseValidate` .. `PhaseRename` | `OutcomeNotReplaced` (`IsNotReplaced(err)`) | Temp file cleaned up; prior target intact. Safe to roll back in-memory state and retry. |
| `PhaseOpenDir`, `PhaseSyncDir`, `PhaseCloseDir` | `OutcomeDurabilityUnknown` (`IsDurabilityUnknown(err)`) | Rename already exposed the new file on disk, but parent dir sync failed or is uncertain. **Never** blindly roll back in-memory commits or resurrect suppressed entries; fail closed or reconcile against disk on reopen. |
| `PhaseComplete` | `OutcomeDurable` (`Result.Replaced() && Result.Durable()`) | Both file contents and parent directory entry are synced. Safe to clear pending intent WALs. |

`memory.FileStore` routes generation promotion, `CURRENT`, `ledger.json`, `summaries.json`, `forecasts.json`, and revocation persistence through `durable.Replacer`. `FileStore.Revoke` writes a `0600` pending intent WAL (`revocations.pending.json`) before updating `revocations.json` and purging cached `summaries.json`: clean pre-rename rollbacks (with the pending WAL cleanly unwound) preserve both prior state and `RevocationEpoch()`, whereas post-rename `OutcomeDurabilityUnknown` or un-unwound WAL faults fail closed and keep suppressed data blocked across reopen via pending WAL replay/rejection.

### Reusable conformance suite (`mater/contracttest`)

Hosts can plug directly into Mater's **53-check** core conformance harness (`make conformance`, keeping full backward parity) and **19 additive checks** (3 suites wired in package tests and executed by `make verify`):

| Suite | Checks | What it verifies |
| --- | --- | --- |
| `contracttest.Compatibility(t)` | 3 (`C01`–`C03`) | Exact Nectere v2.0.0 `decision.Version` SHA-256 golden vectors. |
| `contracttest.Recovery(t, classify)` | 20 (`R01`–`R20`) | Full `(Lookup × Replay)` truth table for pure recovery classifiers. |
| `contracttest.Projections(t, h)` | 4 (`P01`–`P04`) | Superseded pin invalidation, damaged/revoked pin abstention, missed-wake reconciliation with zero idle computes, and signal coalescing without dropping queued work. |
| `contracttest.Operations(t, h)` | 12 (`O01`–`O12`) | Request replay, decision/operation IDs, tuple digest injectivity, fence validation, budget conservation, lost commit ack recovery, stale backoff, drain timeout custody, bad snapshot rejection, witness/purpose checks, window finality, and checkpoint repair + monotone grant narrowing. |
| `contracttest.Memory(t, h)` | 14 (`M01`–`M14`) | Identity binding, missing/inaccessible fail-closed, cross-placement conflict blocking, >500-row paged import & rebuild digest parity, late-closure catch-up, local precedence, attribution/fixture filtering, audience isolation, first-wake receipts & budget protection, instant revocation, forecast isolation, rollback preserving live ledger, and concurrent race safety. |
| [contracttest.SnapshotIngestion(t, h)](contracttest/ingestion.go) | 7 (`I01`–`I07`) | **Additive:** boundary/schema drift & count-only rejection (`I01`), mid-scan key shift & replacement cursor reset (`I02`), non-advancing/oversized/missing pages & 100k ceiling (`I03`), single/multi-source byte & item budgets (`I04`–`I05`), journal vs replacement cap retry (`I06`), cancellation & idempotent `Close()` (`I07`). |
| [contracttest.ProjectionInvalidation(t, h)](contracttest/invalidation.go) | 6 (`P05`–`P10`) | **Additive:** lock-free ABA `attachGen`/revision fencing (`P05`), error/oversize fail-closed invalidation (`P06`), ordered drain/`Release`/`Close` (`P07`), `Engine`-coupled lock-free scoped observer re-entrancy (`P08`), deterministic in-flight load revoke (`P09`), multi-view H5 soundness & `AttachedCount` detach (`P10`). |
| [contracttest.MemoryDurability(t, h)](contracttest/durability.go) | 6 (`D01`–`D06`) | **Additive:** atomic staged generation promotion & `CURRENT` faults (`D01`), `UpdateLedger`/`PutDerivedSummary`/`RecordForecast` rollback & retry (`D02`), activate/rollback persistence (`D03`), `Revoke` fault atomicity without resurrection & single epoch advance (`D04`), orphan sweep & corruption fail-closed (`D05`), identity & symlink/traversal rejection (`D06`). |

## Catena placement

Active module integrations (`github.com/WillBeebe/mater`) currently live in Nectere, `memoria/mater`, and Catena Ada; each host keeps authority over its own store and side effects:

| Component | Keep with its owner |
| --- | --- |
| Nectere | TurnLoop SQLite WAL transaction, ordered actions, actuator lookup semantics and retries. Delegates `runtime/{activity,decision,taskpoll}` to Mater and routes ambiguous action recovery through `effect.Recover` + `effect.Compare`. |
| Eventum | Cross-workflow schedules, missed ticks, joins and downstream delivery. If it owns a job, track submission and receipt only. Never add a competing timer. |
| Fari | Finality and purpose-bound observations. Previews or absent required tracks cannot authorize a slot. Require every mandatory stream and reject incompatible proof purposes. |
| Memoria and Cogitamus | Advisory facts about a pinned study or a proposed plan, never grants. Keep Memoria's root `go.mod` zero-dep and host Mater watchers in a nested module (`memoria/mater`). |
| Catena Ada | Runnable host combining read-only release readings, pinned Memoria room projections (`projection.FencedView` bound to `memory.RevocationObservable`), rebuildable `mater/memory` engine, `durable`-backed local outbox store, and bounded `Obligation` recovery. |
| Nexum, Fides, Speculum and Comlink | Task leases, review and settlement, standing, build verification, and transport consent stay under their existing controls. |

## Cutover and feedback

Persist exactly one executor with intake. All pollers and fast paths must honor it. Keep existing operations with their original owner. Rollback stops new admissions, fences the new writer, continues receipt collection and reconciles holds. Route fresh work back only after verifying exclusivity. Never roll back by deleting uncertain rows.

For a report back, send only reviewed aggregate counts or a new synthetic reproducer; `null` means **not measured**, not zero:

```json
{
  "contract": "mater/v0.1",
  "mode": "shadow",
  "case": "lost-reply",
  "attempts": null,
  "receiverChanges": null,
  "openReservations": null,
  "unresolved": null,
  "idleModelCalls": null,
  "staleCommits": null,
  "unauthorizedSends": null,
  "crossScopeReads": null,
  "disagreements": null
}
```

Do not attach source records, contacts, stable subject identifiers, locations, request bodies, private digests or receipts. Report duplicate effects separately from transport attempts. A missing source, unobserved participant or unavailable counter cannot pass a gate.
