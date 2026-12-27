// Package graph implements the Mater declarative execution graph v1 contract
// (schema "mater.graph/v1"): bounded strict JSON decoding, structural
// validation, canonical byte encoding, SHA-256 plan digests, deterministic
// Kahn topological ordering, and forward dirty-set reachability.
//
// Package graph is strictly Go standard-library-only and independent of the
// root mater package, reducers, storage, clocks, and network providers.
//
// # Complexity
//
// Let V be the number of nodes, E the total number of incoming ports (edges),
// S the total number of declared slots, and B the encoded byte length:
//
//   - Compile(spec, limits): O(V log V + E log E + S + B) time, O(V + E + S + B) space.
//     Kahn topological ordering uses a binary min-heap over sorted node indices in
//     O((V + E) log V) time; cycle localization uses iterative Tarjan SCC in O(V + E).
//   - Decode(raw, limits) / DecodeReader(r, limits): O(B) single-pass strict RFC 8259
//     token scan plus Compile complexity, rejecting oversized payloads and collections
//     exceeding Limits before allocating adjacency lists.
//   - (*Plan).Canonical(): O(B) time and space (returns a fresh caller-owned copy).
//   - (*Plan).Digest(): O(1) time and space.
//   - (*Plan).Order(): O(V) time and space (returns a fresh caller-owned copy).
//   - (*Plan).Spec(): O(V + E + S) time and space (returns a deep caller-owned copy).
//   - (*Plan).Affected(changed): O(K + V + E_a) time and O(V) space, where K is
//     len(changed) and E_a is the number of outgoing edges traversed from reachable nodes.
package graph
