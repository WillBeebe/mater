// Package kernel implements the pure bounded execution boundary for Mater
// graphs (CONTRACT.md §§2–3): validated immutable execution profiles, strict
// signature-pinned reducer bindings, immutable snapshot preparation, source
// lineage/revision verification, clean boundary parent cache verification,
// deterministic guard version derivation, and pure bounded Kahn-order pass
// evaluation via (*Program).Decide satisfying mater.Reducer[Prepared, Proposal].
//
// Package kernel is 100% pure and imports only the Go standard library, the root
// mater package, and mater/graph. It owns no clocks, goroutines, I/O, network
// clients, SQL drivers, checkpoint stores, or retry loops.
package kernel
