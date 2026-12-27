// Package f02fixtures holds test-only F01 Fari-generated declarations and
// pure reducer fixtures, along with their pinned source files and SHA-256 pins,
// for proving F02 parity at the public Mater graph and kernel boundaries.
//
// No production Mater package may import f02fixtures or its subpackages.
//
// Pinned Fari source commit:
//
//	591dfb92eef6ea50448c1765f8ef0759150330fa (wire/v0.2.0 + F01 fixtures)
//
// Deterministic offline regeneration commands (from repository root):
//
//	GOMAXPROCS=4 GOWORK=off GOPROXY=off go -C <fari_repo>/wire build -mod=readonly -o <out>/faric ./cmd/faric
//	<out>/faric check -experimental-app internal/f02fixtures/matergraph/mater_graph_declarations.fari
//	<out>/faric check -experimental-app internal/f02fixtures/materreducers/mater_reducers.fari
//	<out>/faric app -experimental-app -force -profile go -target go_lib -package matergraph \
//	  -o internal/f02fixtures/matergraph/mater_graph_declarations.go \
//	  internal/f02fixtures/matergraph/mater_graph_declarations.fari
//	<out>/faric app -experimental-app -force -profile go -target go_lib -package materreducers \
//	  -o internal/f02fixtures/materreducers/mater_reducers.go \
//	  internal/f02fixtures/materreducers/mater_reducers.fari
package f02fixtures
