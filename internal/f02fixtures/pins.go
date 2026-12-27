package f02fixtures

import (
	"github.com/WillBeebe/mater/graph"
	"github.com/WillBeebe/mater/internal/f02fixtures/matergraph"
)

// Pinned source, interface, plan, and generated Go artifact digests from F01.
const (
	PinnedFariCommit = "591dfb92eef6ea50448c1765f8ef0759150330fa"

	GraphSourcePath   = "matergraph/mater_graph_declarations.fari"
	GraphGoPath       = "matergraph/mater_graph_declarations.go"
	GraphSourceSHA256 = "de820c586ee3e075efeffb04a7443db21729626105f0364262e89e3abfa0f4f7"
	GraphIfaceDigest  = "d93f687c8e82bebd2eb93d8f563971528d4d856f21888baf93a8cf5e7eb4937a"
	GraphPlanDigest   = "ea5fffe57538aa456d0b1ea8398631f03ad26f3021fb08e0ff5cd8b339854f70"
	GraphGoSHA256     = "f7c30e8b9f8f78f758b606ca1e36f4ceab672deeec018af8c5b7f3e2a60f867c"

	ReducersSourcePath   = "materreducers/mater_reducers.fari"
	ReducersGoPath       = "materreducers/mater_reducers.go"
	ReducersSourceSHA256 = "819576319d3d9651708ce7b9e87099420dcc96251e92c08a6f6a294bbaf126a8"
	ReducersIfaceDigest  = "34efd304a99f22a029815698e7e46b1320f2829199557624fe4ce228e7e91a0b"
	ReducersPlanDigest   = "564e20ca0df7262f7c2ae856eb91daf9e004bc7c798a003e6a4d48604caf0e3d"
	ReducersGoSHA256     = "bc5200bc151f29c005aa226c914fe24f52ae8c450935baee25817fa65fb7eb84"

	InvalidLoopBoundPath         = "testdata/mater_invalid_loop_bound.fari"
	InvalidLoopBoundSourceSHA256 = "828cfa63a3ab3bc1a2807aa23fc71c7a642313c9148f2e754a5ac5629c08b972"

	ContractGoldenDigest = "0b5005710b25be004c8e70e1776fff55ee2111ddfe1b0fbef98b546820883316"
	PolicyA              = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	PolicyB              = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

	RegenCommandGraph    = "faric app -experimental-app -force -profile go -target go_lib -package matergraph -o internal/f02fixtures/matergraph/mater_graph_declarations.go internal/f02fixtures/matergraph/mater_graph_declarations.fari"
	RegenCommandReducers = "faric app -experimental-app -force -profile go -target go_lib -package materreducers -o internal/f02fixtures/materreducers/mater_reducers.go internal/f02fixtures/materreducers/mater_reducers.fari"
)

// ToGraphSpec maps an F01-generated neutral GraphDecl into the public Mater
// graph.Spec without touching graph production code.
func ToGraphSpec(decl matergraph.GraphDecl) graph.Spec {
	nodes := make([]graph.Node, len(decl.Nodes))
	for i, n := range decl.Nodes {
		ports := make([]graph.Port, len(n.Inputs))
		for j, p := range n.Inputs {
			ports[j] = graph.Port{
				Name:   p.Name,
				From:   p.FromNode,
				Schema: p.Schema,
			}
		}
		slots := make([]graph.Slot, len(n.Slots))
		for j, s := range n.Slots {
			slots[j] = graph.Slot{
				Name:       s.Name,
				Capability: s.Capability,
				Purpose:    s.Purpose,
				Schema:     s.Schema,
				Ceiling:    s.Ceiling,
			}
		}
		nodes[i] = graph.Node{
			ID:      n.Id,
			Kind:    n.Kind,
			Output:  n.Output,
			Reducer: n.Reducer,
			Policy:  n.Policy,
			Inputs:  ports,
			Slots:   slots,
		}
	}
	return graph.Spec{
		Schema: decl.Schema,
		Nodes:  nodes,
	}
}
