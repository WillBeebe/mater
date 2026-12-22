# Working on Mater

Mater (`github.com/WillBeebe/mater`) is a standalone, stdlib-only Go 1.25+ library providing a serialized, restartable decision loop, durable boundary and policy primitives, pure effect recovery, a rebuildable local memory engine, and a 53-check conformance harness.

## Core Invariants

1. **Zero external dependencies:** `GOWORK=off GOPROXY=off go list -m all` must output only `github.com/WillBeebe/mater`. Never add third-party packages, database drivers, network clients, or LLM SDKs to `go.mod`.
2. **Host owns authority and I/O:** Mater never dials the network, signs payloads, stores credentials, or executes side effects directly. Reducers are pure functions of immutable snapshots.
3. **Compatibility surface:** `activity`, `decision`, and `taskpoll` preserve exact Nectere v2.0.0 runtime compatibility, including the three golden `decision.Version` SHA-256 vectors and the pinned Fari policy (`taskpoll/progress_live.fari`, `progress_live_gen.go`, `testdata/progress_live_oracle.json`, and `source_test.go`).
4. **Fail-closed boundaries:** Missing required sources, unrecognized effect lookups, empty purposes, zero-value window gates, conflicting placements, and stale fences fail closed.
5. **Synthetic test fixtures only:** Keep all tests, fixtures, and documentation strictly synthetic (`demo`, `alpha`, `beta`, `reviewer`, `editor`, `observer`, `seat-a`, `seat-b`, `peer-a`, `peer-b`). Never commit hostnames, credentials, personal paths, or private identifiers.

## Package Layout

- `.` (`mater.go`, `boundary.go`, `policy.go`): Core `Ada` lifecycle (`LifecycleState`, `Clock`, `Options`, `New`, `NewWithOptions`, `Reducer`), durable boundary primitives (`TupleDigest`, `RequestKey`, `RequestBinding`, `CheckRequestReplay`, `DecisionKey`, `OperationID`, `Fence`, `ValidateFence`, `BudgetLedger`), and policy gates (`CheckWitnessSeparation`, `WindowGate`, `PurposeProof`, `VerifyPurpose`, `CheckpointExtension`, `VerifyCheckpointRepair`, `SpecialistSpec`, `ProfileManifest`, `ValidateManifest`, `NarrowGrant`).
- `activity`: Startup, coalesced signal, periodic reconciliation, and cancellation loop.
- `decision`: Versioned decision cache and attempt tracking independent of side-effect delivery.
- `taskpoll`: Silence and hard-deadline tracking with pinned Fari live-progress policy.
- `effect`: Pure interrupted-operation recovery classification (`Recover`) and shadow parity comparison (`Compare`, `CompareRecovery`).
- `memory`: Identity-bound, rebuildable local memory engine (`Store`, atomic on-disk `FileStore`, `Engine`) covering invariants M01–M14.
- `contracttest`: Reusable 53-check conformance harness (`Compatibility` 3, `Recovery` R01–R20, `Projections` P01–P04, `Operations` O01–O12, `Memory` M01–M14) verified by `conformance_test.go`.
- `site`: The website, as its own module so its pages and fonts never travel with `go get`. `make site` checks it, checks that its recovery answers match `effect.Recover`, and runs the README example.
- `assets`: Pictures for `README.md`.

## Verification

Run `make verify` from the repository root before committing or tagging:

```sh
GOWORK=off GOPROXY=off make verify
```

This checks stdlib-only dependencies (`check-deps`), runs `go vet ./...`, and executes all unit and conformance tests with `go test -race -shuffle=on -count=1 ./...`.
