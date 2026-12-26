# Mater reference

The short version is in the [README](README.md).

**Standalone Go library, v0.3.0.** Mater is an embeddable Go 1.26+ library with stdlib-only core packages and an injected `checkpoint` adapter over `github.com/WillBeebe/pgwire/cas`. An **Ada** is one running invocation, from recovery to release. A **scope** survives it. A model is an optional worker, never the owner of the scope. Replacing the worker or restarting the process must not recreate an outstanding request.

Consider switching from build 17 to 18 while a reader is busy. Recompute the reader's answer. If someone has already commissioned a review, however, keep that commission and check its outcome. The same loop supports both; the host chooses which rule applies before it starts.

| Host-selected scope | What can collapse | Commit boundary | Recovery |
| --- | --- | --- | --- |
| `Projection` | Notifications and superseded views | Install a result only under the current revision and input pin | Load the latest approved pin; abstain if unavailable |
| `Obligation` | Notifications only | Save decision, cursor, state delta and ordered actions together | Recover the original trigger and outstanding operations before conflicting work |

There is no shared service, identity registry, external storage driver, model client, or network sender. The module pins only `github.com/WillBeebe/pgwire` (`go list -m all` outputs only `github.com/WillBeebe/mater` and `github.com/WillBeebe/pgwire`, with stdlib-only core packages and `pgwire/driver` forbidden). Run `make verify` or `GOWORK=off GOPROXY=off go test -race -shuffle=on ./...` with Go 1.26 or newer.

## Lifecycle

```text
host persists input or changes desired version → Signal (one buffered hint)
                                                     ↓
StateIdle → Run → StateRecovering (Recover) → StateReady (Next) ── empty ──→ wait for hint or reconcile tick
                                                           ↓ ready                       │
                                                         decide(input)                   │
                                                           ↓                             │
                                                         Commit(original guard, out) ────┘
                                                           ↓ stale or more: clock.After(pause), then Signal
Drain → StateDraining (stop admission → finish admitted pass → Release) → StateStopped
```

See the [Go contract](mater.go). `mater.New(scope, host, decide, limits)` and `mater.NewWithOptions(scope, host, decide, limits, opts)` (or `mater.NewWithReducer` with `Reducer[I,O]`) return an `Ada` exposing `Run`, `Signal`, `Drain`, and lock-free `State() LifecycleState`. `Options` injects a custom `Clock` (`Now`, `After`)—plumbed to both retry backoff timers and `activity.NewWithClock` so reconciliation ticks are deterministically testable without real sleeps—and an ordered `OnTransition func(LifecycleState)` observer.

- **Recover** returns a nonzero host epoch only after verifying the checkpoint and resolving or isolating outstanding work. Failure must leave no ownership behind. If `Drain` has already transitioned the invocation into `StateDraining`, recovery is skipped cleanly.
- **Next** reads without advancing the cursor. Bound the read at source. Report item count and encoded bytes (or a safe upper bound). `ready=false` means nothing is due. A read error stops this invocation; it cannot mean success. A timer catches lost hints, not missing records.
- **Decide** maps `I` to `O` deterministically (`func(I) (O, error)` or `Reducer[I,O]`). Put clock observations, prior answers and any sampled choices into `I`. No hidden reads, model calls, network or writes. Further inference is an action whose answer arrives as a new input.
- **Commit** rechecks the epoch, revision, evidence, purpose and policy pins in the host transaction. `Applied` and `AlreadyApplied` can request another bounded pass with `More`. `Stale` discards the proposal; after `StaleRetries` fast retries, wait at least the reconciliation period. An ambiguous response is an error: stop, recover by the original trigger and step, and never blindly repeat the action.
- **Release** gets a separate cleanup deadline even when the parent is canceled. Save outstanding work and the checkpoint, then surrender the fence last. A `Drain` wait timeout neither kills a goroutine nor proves that delivery stopped. Keep unresolved operations in custody. A failed release reaches both `Run` and `Drain`.

## Packages

| Package | Scope |
| --- | --- |
| [mater](mater.go) | Core `Ada` lifecycle (`LifecycleState`, `Clock`, `Options`, `NewWithOptions`, `Reducer`), durable boundary primitives ([boundary.go](boundary.go): `TupleDigest`, `RequestKey`/`RequestBinding`/`CheckRequestReplay`, `DecisionKey`, `OperationID`, `Fence`/`ValidateFence`, `BudgetLedger`), and policy gates ([policy.go](policy.go): `CheckWitnessSeparation`, `WindowGate`, `PurposeProof`/`VerifyPurpose`, `CheckpointExtension`/`VerifyCheckpointRepair`, `SpecialistSpec`, `ProfileManifest`, `ValidateManifest`, `NarrowGrant`). |
| [activity](activity/loop.go) | Startup, coalesced signal, periodic scan (`NewWithClock(Clock)` for deterministic ticks) and cancellation. Preserves Nectere v2.0.0 `New()` / `Loop.Run` API. |
| [decision](decision/cache.go) | Compatibility helper for reasoning versions (3 golden SHA-256 vectors) and attempt tracking. Preserves Nectere v2.0.0 API. |
| [taskpoll](taskpoll/poll.go) | Stream silence and hard deadline with pinned [Fari source](taskpoll/progress_live.fari), generated Go, source-pin check, and parity oracle. Preserves Nectere v2.0.0 API. |
| [effect](effect/recovery.go) | Pure classification of interrupted operations (`Recover`) and shadow parity comparison ([compare.go](effect/compare.go): `Comparison`, `Compare`, `CompareRecovery`). No authority to execute. |
| [durable](durable/replace.go) | Phase-aware single-file atomic replacement (`Replacer`, `ReplaceFile`, `SyncDir`) with `OutcomeNotReplaced`, `OutcomeDurabilityUnknown`, and `OutcomeDurable` crash boundaries and mockable `FS`/`OSFS` fault hooks. |
| [memory](memory/types.go) | Pure stdlib, identity-bound, rebuildable local memory engine (`Store`, atomic on-disk `FileStore`, 20-method `Engine`) separating historical attribution from live ledger duties and advisory forecasts across invariants M01–M14, plus repeatable [SnapshotSource](memory/snapshot.go) ingestion, [RevocationObservable](memory/invalidation.go) scoped invalidation, `durable` WAL crash recovery (`revocations.pending.json`), and ledger-preserving `RollbackGeneration`. |
| [projection](projection/projection.go) | Read-only Mater Projection host (`View`, [FencedView](projection/invalidation.go), `InvalidationHub`, `AttachToHub`, `AttachInvalidation`) executing loader I/O lock-free with synchronous revocation invalidation, epoch/`attachGen` fencing, and idempotent close/stop auto-detachment. |
| [contracttest](contracttest/recovery.go) | Reusable **53-check** core conformance harness (`Compatibility` C01–C03, `Recovery` R01–R20, `Projections` P01–P04, `Operations` O01–O12, `Memory` M01–M14 verified in [conformance_test.go](contracttest/conformance_test.go)) plus **19 additive checks** (`SnapshotIngestion` I01–I07, `ProjectionInvalidation` P05–P10, `MemoryDurability` D01–D06). |

## Verification

```sh
GOWORK=off GOPROXY=off make verify
```

`make verify` enforces the strict dependency allowlist and stdlib-only core package boundaries (`check-deps` + `deps_test.go`), runs `go vet ./...`, and runs all package tests (including the additive `I`, `P`, `D`, and `FC` contract suites) plus all 53 core conformance checks (`make conformance`) with `-race -shuffle=on`.

**Next:** [Host integration and conformance guide](INTEGRATION.md) and [contributor guidelines](AGENTS.md).
