<h1><img src="assets/mater.svg" alt="Mater. A sleeping woman forms the horizon, with a house and a tree rooted in the layers of rock around her." width="1012"></h1>

Mater is a small Go library that sits underneath your program. It makes one decision, saves it, and only then starts the next. If the program stops halfway, the next run starts from what was saved.

It’s Latin for mother. If you say it like “matter”, that’s fine too.

Its core packages use only Go’s standard library; `checkpoint` adds only `github.com/WillBeebe/pgwire` (`pgwire/cas`). It doesn’t open connections, call AI models, keep passwords or send anything. Your program does those.

## Install

```sh
go get github.com/WillBeebe/mater@v0.3.0
```

You need Go 1.26 or newer.

## A complete example

Three builds are waiting. Mater reviews them one at a time, and your code saves each answer.

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/WillBeebe/mater"
)

// desk is your side. It keeps the list and does the saving.
type desk struct{ waiting, done []string }

func (d *desk) Recover(context.Context, mater.Scope) (uint64, error) { return 1, nil }
func (d *desk) Release(context.Context, mater.Owner) error           { return nil }

func (d *desk) Next(_ context.Context, o mater.Owner, _ mater.Limits) (mater.Snapshot[string], bool, error) {
	var s mater.Snapshot[string]
	if len(d.done) == len(d.waiting) {
		return s, false, nil
	}
	job := d.waiting[len(d.done)]
	s.Guard = mater.Guard{Owner: o, Revision: uint64(len(d.done)), Trigger: job, Version: "v1"}
	s.Items, s.Bytes, s.Input = 1, len(job), job
	return s, true, nil
}

func (d *desk) Commit(_ context.Context, g mater.Guard, note string) (mater.Result, error) {
	if g.Revision != uint64(len(d.done)) {
		return mater.Result{Status: mater.Stale}, nil
	}
	d.done = append(d.done, note)
	fmt.Println(note)
	return mater.Result{Status: mater.Applied, More: len(d.done) < len(d.waiting)}, nil
}

func main() {
	job := mater.Scope{Tenant: "demo", Application: "reader", Subject: "builds", Kind: mater.Obligation}
	limits := mater.Limits{
		MaxItems: 1, MaxBytes: 64,
		PassTimeout: time.Second, Reconcile: time.Minute, Yield: time.Millisecond,
	}
	review := func(build string) (string, error) { return "reviewed " + build, nil }

	builds := []string{"build 17", "build 18", "build 19"}
	run, err := mater.New(job, &desk{waiting: builds}, review, limits)
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	run.Run(ctx)
	fmt.Println(run.State())
}
```

It prints:

```text
reviewed build 17
reviewed build 18
reviewed build 19
stopped
```

## Does it still matter?

Someone is reading build 17 when build 18 arrives. What should happen to 17? You choose before you start.

| Kind | Use it when | What happens to 17 |
| --- | --- | --- |
| `Projection` | Only the latest answer matters | A late answer about 17 is thrown away. |
| `Obligation` | Every request was a promise | 17 gets finished. 18 waits its turn. |

## What’s the matter?

Your program asked another one for something and never heard back. `effect.Recover` tells you what’s safe to do next.

<table>
<tr><th></th><th align="left">What you found out</th><th align="left">What to do</th></tr>
<tr><td><img src="assets/recover-applied.svg" alt="A flower in full bloom" width="150"></td><td>It happened</td><td>Record it: <code>record_applied</code></td></tr>
<tr><td><img src="assets/recover-rejected.svg" alt="A sprout whose roots have hit rock" width="150"></td><td>They refused</td><td>Record that: <code>record_rejected</code></td></tr>
<tr><td><img src="assets/recover-observe.svg" alt="A shoot just breaking the surface" width="150"></td><td>They’re still working on it</td><td>Leave it alone: <code>observe</code></td></tr>
<tr><td><img src="assets/recover-hold.svg" alt="A seed asleep underground" width="150"></td><td>You can’t tell</td><td>Keep it open and don’t send another: <code>hold</code></td></tr>
<tr><td><img src="assets/recover-retry.svg" alt="The same seed, planted a second time" width="150"></td><td>It’s safe to repeat</td><td>Send the same request with the same ID: <code>retry_same</code></td></tr>
</table>

Repeating is only safe if you’re still allowed to send it, and either it definitely never arrived or the receiver recognises duplicates. `retry_same` is advice, not permission.

## What’s inside

| Package | What it does |
| --- | --- |
| [mater](mater.go) | The run itself, plus request IDs, fences, budgets and permission checks |
| [effect](effect/recovery.go) | What to do about a request that lost its reply |
| [memory](memory/types.go) | A local memory that keeps what was said, what’s owed and what’s a guess apart |
| [activity](activity/loop.go) | Turns many wake-ups into one more look, with a real or injected `Clock` in case one is missed |
| [decision](decision/cache.go) | Reuses a saved decision when nothing it depended on has changed |
| [taskpoll](taskpoll/poll.go) | Tells a quiet task from a stopped one |
| [projection](projection/projection.go) | Keeps one read-only view fresh, and drops it when its source changes |
| [contracttest](contracttest/recovery.go) | 53 checks you can run against your own code |

## Alma mater

Three of these packages grew up in [Nectere](https://nectere.fyi/). Nectere 2 has a thinking loop that decides what a team of agents does after each turn. It follows fixed rules, saves the decision, then acts. Mater offers the same order of work to any Go program. Nectere 2.5.2 now delegates its own `activity`, `decision` and `taskpoll` to these packages. `activity` keeps the original `New()` and `Loop.Run`, and adds `NewWithClock(Clock)` for deterministic tick testing.

Within the [Catena family](https://catena.fyi/), `github.com/WillBeebe/mater` is imported by [Nectere](https://nectere.fyi/), [Nexum](https://nexum.fyi/), [Eventum](https://eventum.fyi/), Memoria’s `memoria/mater` watcher adapter, and Catena Ada (`github.com/WillBeebe/ada`). See [the integration guide](INTEGRATION.md) for host ownership boundaries, effect recovery, and conformance testing.

## Check it

```sh
make verify
```

This enforces the strict single-module dependency allowlist (`pgwire` only, stdlib-only core), runs `go vet`, then runs every test and all checks with the race detector on.

## Read next

- [Add Mater to your program](INTEGRATION.md)
- [Every rule and package in detail](REFERENCE.md)
- [Contribute](AGENTS.md)

Apache-2.0. This is version 0.3.0, an early release.
