# Mater declarative execution contract v1

**Design for implementation against v0.4.0.** The names below specify new work. Existing callers can continue to use the [runner](../../mater.go) without a graph. Read the [work orders](IMPLEMENTATION.md) for change ownership and [acceptance cases](ACCEPTANCE.md) for expected results. The [Catena handoff](https://github.com/WillBeebe/catena/tree/main/plans/mater) owns application integration.

## What must stay small

A graph expresses which values depend on which inputs. A pass evaluates the affected part of that graph and returns a proposal. The host decides whether the proposal can commit. A recipient can report a result later, starting a new pass. The same graph runs without a network, database, model, compiler, background process or domain-specific package.

| Boundary | Owns | Must never own |
| --- | --- | --- |
| `graph` | Immutable declaration, byte contract, dependency order, dirty set | Live inputs, mutable run state, authority |
| `kernel` | Pure evaluation of one checked graph against one bounded snapshot | A clock, goroutines, retry loop, I/O, actuator, persistent queue |
| Root `mater` | Existing lifecycle, serialization per invocation, drain, retries and host guard | Provider credentials or cross-host ownership |
| `obligation`, `budget`, `effect` | Pure transition checks, accounting, existing recovery advice | Storage, a separate ledger, permission to send |
| Host | Authenticated source, consistent snapshot, reducer allowlist, durable transactions, current grants, receiver and conflict checks | Faking an unknown result or treating advice as approval |

Keep `graph` independent of the root. `kernel` may depend on `graph` and the root, never the other way around. Keep `obligation` independent of the root and allow it to consume `effect`. Extract `budget` as a leaf using the same generated policy package. The root may forward to it. Use internal helpers if necessary to avoid an import cycle. Do not import `checkpoint` into the pure path. No new module, service, scheduler, registry singleton or plugin loader.

**One scope, one accepted trigger, one atomic proposal per pass.** The host binds an entire graph to a single `mater.Scope`. A projection scope publishes replaceable values and cannot emit slots. An obligation scope retains each accepted trigger until resolution, even when its graph includes replaceable intermediate views. A declaration never changes scope kind. Compose different scopes via committed facts in later passes. V1 deliberately excludes same-pass cycles, arbitrary code loading, dynamic edges, cross-store transactions, distributed clocks and implicit re-execution of past effects.

## 1. Graph and public surface

The following signatures define responsibilities and naming for independent work. Add the types in the package that owns them. An implementation can add private helpers. Coordinate changes to exported signatures or encoding through the contract tests first.

| Package | Planned surface | Meaning |
| --- | --- | --- |
| `graph` | `Compile(Spec, Limits) (*Plan, error)`, `Decode([]byte, Limits) (*Plan, error)` | Same validation and canonical result from Go or bounded JSON. |
| `graph` | `(*Plan).Canonical() []byte`, `Digest() string`, `Order() []string`, `Spec() Spec`, `Affected([]string) ([]string,error)` | All returned data is caller-owned. Affected takes changed input IDs and returns only reachable compute IDs in plan order. |
| `kernel` | `Bind(*graph.Plan, Profile, []Binding) (*Program,error)` | Check the root manifest, binding ABI, policy pins, slots and ceilings once. |
| `kernel` | `(*Program).Prepare(Input) (Prepared,error)`, `(Prepared).Version() string`, `(*Program).Decide(Prepared) (Proposal,error)` | Prepare owns immutable copies and derives the version for the host to include in the guard. Decide satisfies `mater.Reducer[Prepared,Proposal]`. |
| `obligation` | `Transition(State, Event) (State,error)` | Decide legality of one slot transition, with no dispatch or storage. |

Use explicit structs with the following JSON fields, in the order shown. Export corresponding Go fields using conventional initialisms (`ID`, `SHA256`). All fields in the declaration are required, including empty strings and arrays. The declaration contains no paths, executable names, code, tenant data or credentials.

| Type | Ordered fields | Rules |
| --- | --- | --- |
| `Spec` | `schema string, nodes []Node` | Schema exactly `mater.graph/v1`. At least one input and one computation. |
| `Node` | `id string, kind string, output string, reducer string, policy string, inputs []Port, slots []Slot` | Kind is `input`, `view` or `decision`. Output names an exact schema. |
| `Port` | `name string, from string, schema string` | A named, required input. Producer output must match exactly. No implicit coercion. |
| `Slot` | `name string, capability string, purpose string, schema string, ceiling int64` | Ordered potential effect. Positive maximum cost in host-defined integer units. Bind units in the profile. No rights granted. |

- Names and schema IDs use ASCII `[a-z][a-z0-9_-]{0,63}`. Use versioned names such as `count_v1`. Policy pins are exactly 64 lowercase hex characters. Input nodes set reducer and policy to the empty string and have no ports or slots. Other nodes require a named reducer, a policy pin and at least one port. Only decisions can declare slots. Decisions are terminal. Views can feed other views or decisions.
- Node IDs are graph-unique. Port names are unique per consumer. Slot names are graph-unique so `OperationID` has one meaning. Multiple ports can reference a producer. Count each port against the edge and fan-out ceilings. For scheduling, decrement exactly the number of incoming edges recorded per consumer.
- A binding names a reducer, policy pin, ordered-by-name port schemas, output schema and exact slot declarations. Match the whole signature. Different nodes may reuse a binding only with an identical signature. A trusted host registers compiled pure reducers by this tuple. Never look up an implementation by untrusted URL or path. An implementation change affecting behavior requires a new policy pin.
- Use `Limits{MaxSpecBytes, MaxNodes, MaxEdges, MaxFanOut, MaxSlots}` with positive integer fields. Compare with host ceilings before allocating. Suggested synthetic defaults are 65,536 bytes, 64 nodes, 128 edges, 16 outgoing ports per producer and 16 slots total. Test exact limits and one beyond. The limits are configuration, never raised by the input. Enforce byte caps on raw **and** canonical data. At the I/O boundary read at most the configured limit plus a checked one-byte oversize probe. Reject overflow.

### Canonical form and diagnostics

1. Require one UTF-8 JSON object with exact field names. Reject invalid UTF-8, unknown, missing, case-aliased or repeated fields at every depth, nulls, trailing values, wrong primitive types, fractional/exponent numbers and out-of-range integers. Limit nesting to the schema before building generic structures. Go `encoding/json` alone accepts duplicate and case-insensitive keys. Include a token-level check. Equivalent Go structs may normalize nil slices to empty arrays before validation.
2. Deep-copy. Order nodes by ID and each port list by name using ascending ASCII bytes. Preserve slot list order. Use the fixed field order above, JSON compact encoding with no newline or insignificant whitespace, decimal integers and `[]` for empty arrays. No arbitrary text occurs in the schema. Hash exactly these bytes with SHA-256 and return lowercase hex. This digest identifies a declaration, never its authority.
3. For evaluation, use Kahn’s algorithm with the lexicographically smallest ready node chosen **at every extraction**. Include inputs in `Order`. Never derive order from a Go map. Reject self-edges and cycles. `Affected` unions forward closures, deduplicates diamonds, ignores repeated valid input IDs, rejects unknown or computed seeds and returns an empty list for no changes. Do not add unaffected ancestors to the evaluation set.
4. Use a typed error with stable `Code, Node, Port` fields. First failing class wins in this order — size/limit, decode/schema, name/duplicate, node shape, unresolved edge, type, cycle, binding, snapshot, reducer, proposal. Within a class, choose sorted node then port, and slot index for slot issues. Decode errors can identify a byte offset. No data values, private keys or payloads in diagnostics. Report invalid configuration separately from an ordinary policy denial.

### First golden declaration

This single-line input is also the expected canonical output. The illustrative pin represents a synthetic constant reducer in tests. Production bindings require the reviewed policy artifact digest.

```json
{"schema":"mater.graph/v1","nodes":[{"id":"alpha","kind":"input","output":"count_v1","reducer":"","policy":"","inputs":[],"slots":[]},{"id":"review","kind":"decision","output":"result_v1","reducer":"check","policy":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","inputs":[{"name":"value","from":"alpha","schema":"count_v1"}],"slots":[{"name":"reviewer","capability":"review","purpose":"check","schema":"request_v1","ceiling":1}]}]}
```

Expected digest excluding the line terminator is `0b5005710b25be004c8e70e1776fff55ee2111ddfe1b0fbef98b546820883316`. Reorder incoming keys and nodes and expect identical bytes. A slot order test needs a second distinct slot.

## 2. Binding, prepared input and proposal

**Profile.** Carry an immutable `mater.ProfileManifest`, a host-approved profile digest, graph ceilings and finite maxima for evaluations, payload bytes per value, aggregate transient bytes, trace entries, proposed slots and summed slot cost. Validate with `mater.ValidateManifest` and explicit checks for the new fields. Bind the digest to the reviewed profile, allowed schema codecs, policy implementations, units and ceilings. Recompute or verify it from host-approved data. A self-reported digest from an incoming fact cannot select a profile. Refuse a plan whose entire computation count, trace or maximum slot set cannot fit a fresh pass. Do not silently trim effects.

**Values.** At this boundary use a schema ID plus owned canonical bytes. Supply typed Go codecs and Fari-generated wrappers in adapters. A pure reducer sees only a read-only list of named predecessor values and emits one of `value`, `abstain` or `deny` with a bounded stable reason code. A successful decision may include an ordered subset of its declared slots with a payload and requested maximum at or below each ceiling. No duplicate, invented, reordered or wrong-schema slot. No slots for a view, denial, abstention or projection scope. Denials and abstentions are ordinary reproducible outcomes. Malformed output, panic or trap fails the whole pass with no publishable output.

**Prepared input.** Host construction happens in `Next`, before returning a snapshot. The host supplies a pinned plan/profile, stable trigger reference, immutable source vector, changed source IDs and the minimum cached parent values needed by this pass. A source entry carries ID, nonzero version counter, mapped schema, status and content digest. Valid entries carry verified bytes when needed. A missing, expired, revoked or contested required source has an explicit unavailable status with no usable bytes. Missing vector entries are malformed. Record time as an explicit source if policy uses it. Reducers cannot read wall time, random state, ambient caches or unlisted fields.

- Each source has a monotone revision within its stable lineage. Switching lineage invalidates all dependent values. A lower revision or a different value at the same revision within one lineage is a conflict. The host owns version assignment and authenticates source changes. The host compares against its committed vector and includes every change, including status-only changes. Increment the revision on status changes. For an unavailable value use no bytes and the empty digest. Check this comparison in `Prepare` using prior and current vectors. On first use with a new trigger, seed all inputs and evaluate normally. When replacing an existing plan/profile, first perform a read-only rebuild. An independent, clean source must never be recomputed just because its sibling changed.
- Cache entries bind node ID, schema, content digest, producer policy, plan/profile and the transitive source subset including revisions and status. For unchanged parents of a dirty node validate the exact binding. An absent or stale clean parent blocks the pass and requests a bounded rebuild. Rebuild runs with effects suppressed. Rebuilding a view must never reopen old actions. An unreconstructable required source causes abstention. No last-known-good fallback after revocation.
- Read the new and prior vectors at a consistent host boundary. A correction must first fence all affected values, including in-flight refreshes. On external stores revalidate at read, commit and send. If the freshness of a required dependency cannot be established, withhold it. A cached value becoming invalid never deletes an accepted duty.
- For a host cache read outside evaluation, call `current.ValidateCachedView(expectedID, cached)` on a freshly prepared snapshot. Choose the expected view ID from the request. Only serve a value when validation succeeds and `cached.Outcome == kernel.OutcomeValue`. A stale entry returns `ErrRebuildRequired` even if the current pass is idle. The host still authenticates the cache and fences reads against concurrent corrections.
- A committed fact with no newer source versions still requires a disposition. A replayed request returns its stored record. A genuinely new obligation carries its request as a changed, versioned input. Reject a newly admitted obligation without this binding. Pure projection reconciliation with no changes performs zero reducer calls.

**Stable version.** For a new v1 trigger form `mater.TupleDigest("mater.graph.guard/v1", planDigest, profileDigest, triggerBindingDigest, ...sourceFields)`. Append for every source in ascending ID order the ID, lineage digest, canonical unsigned decimal revision, status and content digest, with the empty string for unavailable content. Use the status vocabulary `valid, missing, expired, revoked, contested`. The trigger binding digest is the original validated request binding digest, or an equivalent host-pinned digest for a projection. The source vector is fixed for that evaluation. A graph-wide guard does not make every cached node depend on every input. Only cache reuse uses the smaller transitive support set.

Return that value in `Guard.Version`. Guard also contains the host owner, revision, logical trigger and step. `Decide` receives the prepared input only. Never let the reducer replace the guard. Use `DecisionKeyFromGuard(g).Digest()` after validation and `OperationID(decisionID, slotName)` for new Mater operations. Never derive IDs from attempt, owner epoch or current time. A precommit stale retry may rebuild against newer evidence. After commit, find the stored binding **before** evaluating current state. Preserve existing host-native IDs and mappings across rollout. Do not re-key existing work.

**Proposal.** Return an immutable version, ordered view deltas, decision records, ordered requested slots, affected node list and bounded semantic trace. Each delta includes its source support. Each decision carries the outcome, reason, output ref and slot names. Preserve a stable transition order in the trace. Use node ID, policy pin, ordered input digests, output status and digest, reason and slot metadata. Keep timings and observation counts separate. Include no raw data, credentials or private text in exported traces. The host attaches its own cursor, guard and receipt IDs. All caller-visible slices must be owned or copied.

## 3. Pass and recovery rules

1. The host durably authenticates and deduplicates intake with `RequestKey` and `CheckRequestReplay`, enforces capacity and stores scope, assignment, original binding and sequence before acknowledging. Replaying a matching request returns its existing status. Conflicting bindings fail closed. Signal is an expendable hint.
2. `Recover` resolves ambiguous commits and acquires exclusive ownership. `Next` reads without consuming the trigger. Cap source and cached bytes before allocation. Report actual or conservative `Snapshot.Items` and `Bytes`. In `Decide` traverse the dirty set in plan order. Resolve required parents from this pass or checked cache. If any is unavailable or abstains, produce `abstain` with `missing_evidence` without invoking the child. Propagate denial as `deny` with `upstream_denied` ahead of abstention. Unrelated branches may still produce valid proposals.
3. Track actual evaluations, payload sizes, trace size, slot count and cost with checked arithmetic. Reject excess before publication. One trigger’s affected closure fits a validated pass or fails as a unit. Never checkpoint half a closure. Across triggers, return `More` when committed backlog remains. Use existing yield and stale limits. A reducer is trusted bounded code. `PassTimeout` cannot preempt arbitrary Go. Check cancellation at the runner boundary before commit and bound Fari work in the compiled profile.
4. `Commit` validates original guard, owner epoch, revision, task generation where applicable, current input versions and permissions. For a projection, atomically replace only current eligible views. For obligations atomically persist decisions, original bindings, ordered slots, cursor and local state. A known duplicate returns `AlreadyApplied`. A proven stale snapshot returns `Stale`. An ambiguous commit returns an error and stops that invocation. Recover by durable lookup. Separate databases require an intent and verified receipt or exact checkpoint repair.
5. A host sender claims a slot, checks conflicts and **current** authority, purpose, finality, fence, budget and input validity. Intersect admitted and current rights. Persist reservation and sending mark together before receiver I/O. Serialize conflicting attempts and fence stale writers at the receiver or require durable deduplication for any uncertain replay. One sender-side check cannot guarantee uniqueness after a network partition.
6. On a verified receipt, atomically close the slot, settle actual cost once, and persist any follow-up fact or delivery intent. Record transport success independently from business approval. Duplicate identical receipts do nothing. Quarantine conflicting receipts. An outstanding duty is resolved only on an explicit terminal host record. Record late verified receipts even after revocation. Never let a late receipt restore authority or republish revoked advice.

### Slot state machine

Use `effect.Recover` only for a send that crossed the durable sending boundary. The following names describe semantic states. Keep existing storage enums behind explicit mappings.

| From | Event and precondition | To | Persistence rule |
| --- | --- | --- | --- |
| planned | claim with fresh checks and reservation | sending | Persist operation ID, immutable destination and payload binding, hold and attempt before I/O. |
| planned | refused or explicitly cancelled before send | refused | Record a terminal reason and zero send. No held funds. |
| sending / observing / held | verified applied or definitively rejected | applied / rejected | Record proof. Settle verified cost within ceiling exactly once. |
| sending / observing / held | pending | observing | Preserve ID and hold. Wait for a fact or scheduled lookup. |
| sending / observing / held | uncertain or invalid lookup with no safe replay | held | Retain conflict fence and hold. Escalate for reconciliation. |
| sending / observing / held | `RetrySame` and all live gates revalidated | sending | Reuse original reservation, ID and binding. Increment attempt once. |
| sending / observing / held | proven absent including delayed execution, and permission withdrawn | refused | Persist proof, release only a provably unused hold. |
| any terminal | same receipt / conflicting receipt | unchanged | Return recorded result / quarantine. Never charge twice. |

All unlisted transitions fail closed. A timeout, unavailable receiver or ordinary negative lookup never proves absence. A changed grant or model cannot substitute a new destination, payload or slot. Preserve `Held + Spent + Available = Total` with nonnegative values across reopen. A cost above the reservation, unknown cost or corrupt ledger blocks settlement and further conflicting sends. Keep the verified evidence for reconciliation. The bounded settled-ID cache in `BudgetLedger` is not a durable deduplication index. Check terminal operation records even after cache eviction.

## 4. Upgrades and failure containment

Keep old graph and codec bindings readable for their retained work. A changed plan/profile creates a distinct generation for **new** intake. Persist generation and execution owner before acknowledgment. Invalidate affected cached views, rebuild read-only, verify parity, and switch one scope at a time. A correction cannot silently reissue a resolved action. A new conflicting proposal must wait for the old duty to settle. Compensation requires a new authorized decision.

On shutdown close admission, drain admitted work and checkpoint before release. A wait timeout does not transfer ownership. Preserve pending receipts and reservations. Recovery with an unknown schema, unavailable required store, broken fence or missing original binding must refuse new effects and surface a specific diagnostic. Never reconstruct authority from a snapshot, reducer result, lesson, or wakeup.
