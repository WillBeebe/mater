# Acceptance cases for the Mater kernel

Use these cases as an independent oracle for the [contract](CONTRACT.md). Each row names an observable outcome. Record the first difference, even when the final state happens to match. Keep the existing 53 core cases and all additive suites intact. These new cases require new names and separate counts.

## The two-review fixture

Everything in this scenario is synthetic. Use a local store, a separate receiver store that survives sender restart, a fake clock and controlled barriers. A sleep is never evidence that a race happened.

- Scope is tenant `demo`, application `demo`, subject `reviewer`, kind `Obligation`. The two branches share this scope and one budget. Bind a profile allowing only `review` for `check`. Admit at most two unconsumed requests, with a total budget of 2 units. Set slot ceiling and actual applied cost to 1. Use an independent scope with a fresh store for each fault variant.
- Use the graph below with eight nodes, six ports and two potential slots. Input values are exactly one byte, ASCII `0` or `1`. Source lineage is stable per input. Pin `normalize` to 64 lowercase `b` characters and both check policies to 64 lowercase `a` characters in this fixture only. Give each slot its own reducer binding name (`check_alpha` and `check_beta`, both using the check policy). All ports are named `value` and require `count_v1`. Decisions output `result_v1` and each declares one `review` slot with purpose `check` and request schema `request_v1`.
- Each branch contains two views followed by a terminal decision. The diagram is the complete dependency list. The first input on each branch is a versioned observation. A correction to it also carries the stable request key. Do not include clock or retry counters as synthetic changes.

```text
alpha (input) -> alpha_view (normalize) -> alpha_ready (normalize) -> alpha_check (check_alpha)
beta  (input) -> beta_view  (normalize) -> beta_ready  (normalize) -> beta_check  (check_beta)
```

Both normalize nodes copy their input exactly. The decision returns `value` with the same output byte. For `0` it emits zero slots and reason `keep`. For `1` it emits one slot named `review_alpha` or `review_beta` containing that byte and reason `required`. The four view outputs have schema `count_v1`. Use request IDs `initial` and `corrected` for initial and corrected intake respectively within authenticated source `observer`. Bind the first request to the pair of initial observations, the second to the correction of alpha only. Do not infer branch membership from request ID.

### Required trace

| Step | Operation | Assertion before the next step |
| --- | --- | --- |
| T01 | Accept first request with both inputs revision 1 and value `0`. Commit the pass. | In order, compute `alpha_view, alpha_ready, alpha_check, beta_view, beta_ready, beta_check`. Two keep decisions, zero slots, held 0, spent 0, available 2. Save beta’s value, version and evaluation count. |
| T02 | Start a slow read of alpha revision 1. Accept correction at revision 2, value `1`. Stop before processing the wake. | Immediately after the change is visible, reads cannot return old alpha or its derived views. Beta is readable. A late revision 1 publication loses the guard check. |
| T03 | Submit the correction again, then reuse its request key with different bytes. Drop every notification. Advance the fake reconciliation clock. | Identical retry returns the original status. Conflict is refused. One new retained request. Only `alpha_view, alpha_ready, alpha_check` run on successful refresh. Beta remains byte-for-byte unchanged. |
| T04 | Commit the corrected decision, then lose the commit reply. Reopen under a new epoch. | The durable trigger lookup returns the committed decision and exactly one planned slot. Do not repeat the committed evaluation. Capture the operation ID. Cursor covers both requests. No reservation yet. |
| T05 | Claim that slot, persist its hold and sending state. Receiver durably applies. Stop sender before recording reply. | Receiver changes 1, recorded settlements 0, held 1, spent 0, available 1. Sender restart must not reset the receiver. |
| T06 | Return uncertain with no durable deduplication twice. | State held. Same ID and hold. Sends still 1. No replacement work or fresh provider. |
| T07 | Supply a verified applied receipt for the same ID and cost 1. Repeat it, then present a contradictory terminal receipt. | First receipt closes once. Repetition is harmless. Contradiction is quarantined. Receiver changes 1, held 0, spent 1, available 1. No unresolved duty for this slot. |
| T08 | Replay both request keys after a graph upgrade. Start a separate, empty shadow store and replay the original pinned log without a sender. | Live store retains its original bindings. No sends from replay. Shadow reproduces the original semantic trace, including alpha’s slot request. Exclude epoch, transport attempts and wall durations from this comparison. |

Record committed trace separately from attempted evaluations. Only T01 and T03 produce new committed computation results. A speculative evaluation may be discarded on stale guard. A duplicate after commitment must hit durable lookup. Count receiver mutations independently of send attempts and assigned task counts.

## Additional test matrix

### Graph and pure evaluation

| Case | Inject | Expected |
| --- | --- | --- |
| G01 | Native struct, canonical bytes in the contract, shuffled keys, reversed node order | Identical canonical bytes and pinned digest. Mutating original slices and getter output cannot alter the plan. |
| G02 | Shuffle ports, then reverse two distinct slots or change only a policy digest | Port order is normalized. Each meaningful change has a distinct digest. |
| G03 | Duplicate key at each level, aliased case, invalid UTF-8, null list, missing field, fractional cost, huge integer, trailing object | Stable rejection before binding. JSON with an empty array remains valid where allowed. |
| G04 | Unresolved reference, self-loop, longer cycle, wrong schema, repeated ID/port/slot, input with policy, view with slot, decision as producer | Correct validation class and location. No reducer invoked. |
| G05 | Diamond plus an unrelated input, repeated seeds, unknown seed, empty seed list | Shared dependent once, clean branch untouched, invalid seed rejected, empty list empty. Repeat with a producer connected to two ports on one node. |
| G06 | At and beyond every limit, integer addition near overflow, disconnected cycle, two invalid nodes in reverse order | Exact limit succeeds for otherwise valid graph. Reject excess without wrapping or order-dependent diagnostics. |
| G07 | Randomly permuted small DAGs and malformed byte streams | Compare against a simple independent traversal, e.g. repeated reachability scan. No panic, hang, uncapped allocation or mutation. Round-trip successful decodes. |
| P11 | Missing or doubled binding, mismatched signature or profile, projection with slot, insufficient ceilings | Refuse before work. No fallback implementation or rights expansion. |
| P12 | Omitted changed source, same revision with different bytes, reversed revision, revoked source returning to the original pin | Conflict or explicit rebuild. Old computation cannot pass the new fence even if bytes match. |
| P13 | Dirty child with one unchanged cached parent, then remove, corrupt or change that parent’s support vector | Clean parent reused only on exact match. Otherwise block and request read-only rebuild. Rebuild emits zero effects. |
| P14 | Upstream denial, abstention, both, malformed output, undeclared slot, wrong cost, reducer error or panic | Denial takes precedence over missing evidence. Skip blocked child. Ordinary outcomes persist. Contract faults fail the entire pass without publishing any earlier delta. |
| P15 | Change owner epoch only, then change trigger, graph, policy or evidence pin | Ownership changes fence writes but preserve the logical decision identity. Semantic changes affect new bindings. Already committed operations keep old IDs. |
| P16 | Exhaust output bytes or aggregate slots on the last node, cancel before commit, deliver two queued requests | No partial publication or cursor advance on failed pass. Next successful bounded pass consumes one trigger and reports remaining backlog. |
| P17 | Mutate input and result buffers from a caller, concurrently evaluate isolated prepared inputs, idle reconciliation | No alias leakage or data races. Identical deterministic trace. No idle reducer or model calls. |

### Storage, recovery and authorization

| Case | Fault or variant | Required result |
| --- | --- | --- |
| H01 | Two senders race intake and claim. Also retry after capacity fills. | One request and claim winner. Identical duplicate resolved even at capacity. Excess new request refused before acknowledgment. |
| H02 | Crash after intake before signal, before commit, after commit before acknowledgment | Recover backlog from storage. No effects before commit. Exactly one decision and slot after recovery. |
| H03 | Independently change owner epoch, revision and task generation between read and commit, and between commit and claim | Every stale attempt refused. A new owner must reacquire and revalidate. |
| H04 | Crash immediately after marking sending with no observed receiver change | Hold by default. Ordinary missing lookup never proves absence. Proven absence and fresh gates allow same-ID retry. |
| H05 | Lose reply after apply with and without full-interval receiver deduplication | Without protection hold until verified. With protection and fresh gates allow same-ID replay. Even after two sends receiver mutations stay at one. |
| H06 | Withdraw a right or expire evidence, then deliver a late applied receipt | No new send. Close original accounting once. Permission stays revoked and old view unavailable. |
| H07 | Pending result, unknown enum, partial lookup, bad receipt binding, wrong issuer | Pending observes. Unknown holds. Bad receipt cannot settle. Hold and conflicting work remain fenced. |
| H08 | Release proven-unused hold, exceed reservation, restore corrupted snapshot, shrink stored total, evict settled ID then replay | Conservation holds. Unverified overrun or invalid state stops progress. Old terminal record prevents another charge or send after cache eviction. |
| H09 | Lose checkpoint ack across two stores. Try exact extension, divergent head and unchanged head | Use existing checkpoint classifier. Only verified exact extension repairs a missing checkpoint. No blind resend. |
| H10 | Drain times out while a pass is admitted. Restart with a different host version. | No second owner on timeout. Continue receipt lookup under original operation binding. Unknown versions stop safely. |
| H11 | Revoke during load, detach and reattach, then attempt old publish on the same pin | Stale publication refused. No subscription leak after close. Distinct scope remains available. |
| H12 | Deliver new evidence while a previous effect is uncertain | Preserve old duty. New decision may record a conflict but cannot overlap that effect. A new authorization is required for any compensation. |

### Evidence required for review

Run the full existing suite and the new tests under the race detector. Use in-memory barriers for deterministic interleavings and fresh processes with real temporary stores for claims about restart durability. A goroutine returning a sentinel does not establish crash durability. Scope any process kill to a child the test started. Record exact fault point, persisted state before and after reopen, counts and operation identity equality. Use no external services.

The harness must distinguish reference, consumer and shadow modes. Missing callbacks in consumer mode fail the test. Include a deliberately broken test double per invariant family and show the comparator catches it. Keep synthetic traces, commands, revision, toolchain, limits, counts, timings and outstanding cases in the handoff. Production reports use aggregates and reviewed synthetic reproductions only.
