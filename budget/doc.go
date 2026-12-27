// Package budget provides concurrency-safe, bounded pre-I/O budget accounting
// for Mater hosts.
//
// A BudgetLedger tracks conservative pre-I/O holds, final cost settlements, and
// provably unused releases against a fixed total capacity while enforcing the
// conservation invariant Held + Spent + Available == Total. Settled operation
// IDs are retained in bounded FIFO order (capped at DefaultMaxSettledOps) for
// in-cache duplicate-reservation protection, while cumulative Spent remains
// conserved across cache evictions and JSON Snapshot/Restore boundaries.
//
// BudgetLedger's bounded settled-ID cache is not a durable deduplication
// index: hosts must verify terminal operation records in durable storage before
// reserving so replay protection outlives settled-cache eviction.
package budget
