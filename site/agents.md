# Mater: notes for coding agents

> Mater is a small Go library that sits underneath a program. It makes one decision, saves it, and only then starts the next. Module: `github.com/WillBeebe/mater`. Version 0.3.0, Go 1.26 or newer, stdlib-only core (`checkpoint` adds only `pgwire/cas`), Apache-2.0.

```sh
go get github.com/WillBeebe/mater@v0.3.0
```

## The parts you write

`mater.New(scope, host, decide, limits)` returns one run. Your `Host` has four methods:

- `Recover` checks what was saved and returns an owner epoch that isn't zero.
- `Next` reads one bounded batch. It doesn't move the cursor. `ready=false` means nothing is due.
- `Commit` checks the guard again, then saves the decision, the cursor and the queued actions in one transaction.
- `Release` saves what is left and gives up the scope last.

`decide` turns the input into a proposal. The same input must give the same answer. Don't read files, call a model, use the network or write anything in it. If a model should help, make its answer part of a later input.

## Pick the kind before you start

- `mater.Projection`: only the latest answer matters. A late answer about an older version is thrown away.
- `mater.Obligation`: every request was a promise. Finish the old one, then take the next.

## Rules to keep

1. A lost reply to `Commit` is an error, never `Stale`. Return the error. The run stops, and the next run looks the decision up before doing anything.
2. `Signal` carries no data and may be lost. The `Reconcile` timer catches what it misses.
3. For a request that lost its reply, call `effect.Recover`. `retry_same` is advice: check the fence, the budget and permission again before you send, and keep the same operation ID.
4. If the receiver can't say whether it got a request and doesn't spot duplicates, hold it.
5. Mater never goes online, calls a model, keeps a password or sends anything. Your program does.

## Relation to Nectere's thinking loop

`activity`, `decision` and `taskpoll` started as Nectere packages. Nectere 2.5.2 now delegates its own to them. Nectere's thinking loop (TurnLoop) decides what a team of agents does after each turn without calling a model, saves the decision, then acts. Mater keeps the same order for any Go program. Nectere, Nexum, Eventum and Memoria’s `mater` module import Mater.

## Check your own host

`contracttest` has 53 checks: `Compatibility` (3), `Recovery` (20), `Projections` (4), `Operations` (12) and `Memory` (14). In the Mater repository, `make verify` runs them all with the race detector on.

## Read next

- [Integration guide](https://github.com/WillBeebe/mater/blob/v0.3.0/INTEGRATION.md)
- [Working on Mater](https://github.com/WillBeebe/mater/blob/v0.3.0/AGENTS.md)
- [Source](https://github.com/WillBeebe/mater)
