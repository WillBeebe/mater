package graph

import (
	"crypto/sha256"
	"encoding/hex"
	"math"
	"slices"
	"strconv"
	"strings"
)

// Plan is an immutable, validated, canonically encoded execution graph.
// All exported methods are safe for concurrent use and return caller-owned copies.
type Plan struct {
	spec       Spec
	canonical  []byte
	digest     string
	order      []string
	orderNodes []int
	nodeByID   map[string]int
	isInput    []bool
	dependents [][]int
}

// Compile validates spec against limits, normalizes Go nil slices to empty
// arrays, canonicalizes node and port order (preserving slot order), computes
// the canonical SHA-256 digest, and builds the deterministic Kahn evaluation
// schedule and forward reachability index.
//
// Input slices are deep-copied; mutating spec after Compile returns cannot
// affect the returned Plan.
func Compile(spec Spec, limits Limits) (*Plan, error) {
	return compile(spec, limits)
}

func compile(spec Spec, limits Limits) (*Plan, error) {
	// Class 1: size/limit and configuration checks (before allocating graph structures).
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	if err := checkStructuralLimits(spec, limits); err != nil {
		return nil, err
	}

	// Class 2: decode/schema checks.
	if spec.Schema != SchemaV1 {
		return nil, newError(ClassDecode, CodeInvalidSchema, "unsupported graph schema")
	}

	// Deep-copy nodes with Go nil slices normalized to empty slices.
	nodes := cloneNodes(spec.Nodes)

	// Class 3: name/duplicate checks.
	if err := validateNamesAndDuplicates(nodes); err != nil {
		return nil, err
	}

	// Canonical node order: ascending ASCII bytes by ID.
	// Canonical port order: ascending ASCII bytes by Name (slot order preserved).
	slices.SortFunc(nodes, func(a, b Node) int {
		return strings.Compare(a.ID, b.ID)
	})
	for i := range nodes {
		slices.SortFunc(nodes[i].Inputs, func(a, b Port) int {
			return strings.Compare(a.Name, b.Name)
		})
	}

	nodeByID := make(map[string]int, len(nodes))
	for i := range nodes {
		nodeByID[nodes[i].ID] = i
	}

	// Class 4: node shape checks.
	if err := validateNodeShapes(nodes, nodeByID); err != nil {
		return nil, err
	}

	// Class 5: unresolved edge checks.
	for i := range nodes {
		for _, port := range nodes[i].Inputs {
			if _, ok := nodeByID[port.From]; !ok {
				err := newError(ClassUnresolved, CodeUnresolvedEdge, "port references unknown producer node")
				err.Node = nodes[i].ID
				err.Port = port.Name
				return nil, err
			}
		}
	}

	// Class 6: type (exact schema match) checks.
	for i := range nodes {
		for _, port := range nodes[i].Inputs {
			prod := nodes[nodeByID[port.From]]
			if port.Schema != prod.Output {
				err := newError(ClassType, CodeSchemaMismatch, "port schema does not match producer output schema")
				err.Node = nodes[i].ID
				err.Port = port.Name
				return nil, err
			}
		}
	}

	// Class 7: cycle checks and Kahn topological ordering with min-heap tie-breaking.
	n := len(nodes)
	outgoing := make([][]int, n)
	dependents := make([][]int, n)
	inDegree := make([]int, n)
	isInput := make([]bool, n)

	for c := 0; c < n; c++ {
		if nodes[c].Kind == KindInput {
			isInput[c] = true
		}
		inDegree[c] = len(nodes[c].Inputs)
		for _, port := range nodes[c].Inputs {
			p := nodeByID[port.From]
			outgoing[p] = append(outgoing[p], c)
			if len(dependents[p]) == 0 || dependents[p][len(dependents[p])-1] != c {
				dependents[p] = append(dependents[p], c)
			}
		}
	}

	var ready intMinHeap
	ready = make(intMinHeap, 0, n)
	for i := 0; i < n; i++ {
		if inDegree[i] == 0 {
			ready.push(i)
		}
	}

	orderNodes := make([]int, 0, n)
	order := make([]string, 0, n)
	for len(ready) > 0 {
		u := ready.pop()
		orderNodes = append(orderNodes, u)
		order = append(order, nodes[u].ID)
		for _, c := range outgoing[u] {
			inDegree[c]--
			if inDegree[c] == 0 {
				ready.push(c)
			}
		}
	}

	if len(orderNodes) < n {
		return nil, localizeCycleError(nodes, dependents, nodeByID)
	}

	canonicalSpec := Spec{
		Schema: SchemaV1,
		Nodes:  nodes,
	}
	canonLen, okLen := exactCanonicalBytes(canonicalSpec)
	if !okLen || canonLen > limits.MaxSpecBytes {
		return nil, newError(ClassLimit, CodeSpecTooLarge, "canonical spec exceeds MaxSpecBytes")
	}
	canonical := encodeCanonical(canonicalSpec, canonLen)
	if len(canonical) > limits.MaxSpecBytes {
		return nil, newError(ClassLimit, CodeSpecTooLarge, "canonical spec exceeds MaxSpecBytes")
	}

	sum := sha256.Sum256(canonical)
	digest := hex.EncodeToString(sum[:])

	return &Plan{
		spec:       canonicalSpec,
		canonical:  canonical,
		digest:     digest,
		order:      order,
		orderNodes: orderNodes,
		nodeByID:   nodeByID,
		isInput:    isInput,
		dependents: dependents,
	}, nil
}

// Canonical returns a caller-owned copy of the compact canonical JSON bytes.
func (p *Plan) Canonical() []byte {
	if p == nil {
		return nil
	}
	return slices.Clone(p.canonical)
}

// Digest returns the lowercase SHA-256 hex digest of the canonical JSON bytes.
func (p *Plan) Digest() string {
	if p == nil {
		return ""
	}
	return p.digest
}

// Order returns a caller-owned copy of the deterministic topological evaluation
// order (including input nodes), produced by Kahn's algorithm selecting the
// lexicographically smallest ready node ID at every extraction.
func (p *Plan) Order() []string {
	if p == nil {
		return nil
	}
	return slices.Clone(p.order)
}

// Spec returns a caller-owned deep copy of the canonicalized graph declaration.
func (p *Plan) Spec() Spec {
	if p == nil {
		return Spec{}
	}
	return Spec{
		Schema: p.spec.Schema,
		Nodes:  cloneNodes(p.spec.Nodes),
	}
}

// Affected computes the forward closure of changedInputs and returns only
// reachable computation nodes (views and decisions) in canonical plan Order().
//
// Repeated valid input IDs are ignored. An empty input list returns an empty
// non-nil slice. Unknown node IDs and non-input (computed) node IDs fail closed
// with a typed *Error.
func (p *Plan) Affected(changedInputs []string) ([]string, error) {
	if p == nil {
		return nil, newError(ClassLimit, CodeInvalidPlan, "nil graph plan")
	}
	if len(changedInputs) == 0 {
		return []string{}, nil
	}

	var (
		hasNonInput bool
		minNonInput string
		hasUnknown  bool
		minUnknown  string
	)
	visited := make([]bool, len(p.spec.Nodes))
	queue := make([]int, 0, len(changedInputs))

	for _, id := range changedInputs {
		idx, ok := p.nodeByID[id]
		if !ok {
			if !hasUnknown || id < minUnknown {
				hasUnknown = true
				minUnknown = id
			}
			continue
		}
		if !p.isInput[idx] {
			if !hasNonInput || id < minNonInput {
				hasNonInput = true
				minNonInput = id
			}
			continue
		}
		if !visited[idx] {
			visited[idx] = true
			queue = append(queue, idx)
		}
	}

	// Deterministic diagnostic precedence: ClassNodeShape before ClassUnresolved.
	if hasNonInput {
		err := newError(ClassNodeShape, CodeNonInputSeed, "affected seed must be an input node")
		err.Node = minNonInput
		return nil, err
	}
	if hasUnknown {
		err := newError(ClassUnresolved, CodeUnknownInput, "affected seed references unknown input node")
		if isValidName(minUnknown) {
			err.Node = minUnknown
		}
		return nil, err
	}

	for head := 0; head < len(queue); head++ {
		u := queue[head]
		for _, dep := range p.dependents[u] {
			if !visited[dep] {
				visited[dep] = true
				queue = append(queue, dep)
			}
		}
	}

	affected := make([]string, 0, len(queue))
	for pos, idx := range p.orderNodes {
		if visited[idx] && !p.isInput[idx] {
			affected = append(affected, p.order[pos])
		}
	}
	return affected, nil
}

func validateLimits(l Limits) error {
	if l.MaxSpecBytes <= 0 || l.MaxNodes <= 0 || l.MaxEdges <= 0 || l.MaxFanOut <= 0 || l.MaxSlots <= 0 {
		return newError(ClassLimit, CodeInvalidLimits, "all Limits fields must be positive")
	}
	return nil
}

func checkStructuralLimits(spec Spec, limits Limits) error {
	if len(spec.Nodes) > limits.MaxNodes {
		return newError(ClassLimit, CodeTooManyNodes, "node count exceeds MaxNodes")
	}

	var (
		totalEdges int
		totalSlots int
	)
	for i := range spec.Nodes {
		n := &spec.Nodes[i]
		var ok bool
		totalEdges, ok = checkedAddInt(totalEdges, len(n.Inputs))
		if !ok {
			return newError(ClassLimit, CodeLimitOverflow, "edge count arithmetic overflow")
		}
		if totalEdges > limits.MaxEdges {
			return newError(ClassLimit, CodeTooManyEdges, "edge count exceeds MaxEdges")
		}

		totalSlots, ok = checkedAddInt(totalSlots, len(n.Slots))
		if !ok {
			return newError(ClassLimit, CodeLimitOverflow, "slot count arithmetic overflow")
		}
		if totalSlots > limits.MaxSlots {
			return newError(ClassLimit, CodeTooManySlots, "slot count exceeds MaxSlots")
		}
	}

	minBytes, okBytes := exactCanonicalBytes(spec)
	if !okBytes || minBytes > limits.MaxSpecBytes {
		return newError(ClassLimit, CodeSpecTooLarge, "canonical spec exceeds MaxSpecBytes")
	}

	// Count outgoing ports per declared producer without allocating adjacency lists.
	declared := make(map[string]struct{}, len(spec.Nodes))
	for i := range spec.Nodes {
		declared[spec.Nodes[i].ID] = struct{}{}
	}
	fanOut := make(map[string]int, len(spec.Nodes))
	var (
		hasFanOutErr bool
		minProducer  string
	)
	for i := range spec.Nodes {
		for _, port := range spec.Nodes[i].Inputs {
			if _, ok := declared[port.From]; !ok {
				continue
			}
			fanOut[port.From]++
			if fanOut[port.From] > limits.MaxFanOut {
				if !hasFanOutErr || port.From < minProducer {
					hasFanOutErr = true
					minProducer = port.From
				}
			}
		}
	}
	if hasFanOutErr {
		err := newError(ClassLimit, CodeFanOutExceeded, "producer outgoing port count exceeds MaxFanOut")
		if isValidName(minProducer) {
			err.Node = minProducer
		}
		return err
	}
	return nil
}

func cloneNodes(src []Node) []Node {
	if len(src) == 0 {
		return []Node{}
	}
	dst := make([]Node, len(src))
	for i := range src {
		n := src[i]
		if len(n.Inputs) == 0 {
			n.Inputs = []Port{}
		} else {
			n.Inputs = slices.Clone(n.Inputs)
		}
		if len(n.Slots) == 0 {
			n.Slots = []Slot{}
		} else {
			n.Slots = slices.Clone(n.Slots)
		}
		dst[i] = n
	}
	return dst
}

func validateNamesAndDuplicates(nodes []Node) error {
	// 1. Validate all node IDs first so nodes can be ordered deterministically by ID.
	var hasInvalidID bool
	for i := range nodes {
		if !isValidName(nodes[i].ID) {
			hasInvalidID = true
			break
		}
	}
	if hasInvalidID {
		return newError(ClassName, CodeInvalidName, "invalid node id")
	}

	// Inspect nodes in ascending ASCII ID order without mutating input slice order.
	order := make([]int, len(nodes))
	for i := range order {
		order[i] = i
	}
	slices.SortStableFunc(order, func(a, b int) int {
		return strings.Compare(nodes[a].ID, nodes[b].ID)
	})

	seenSlots := make(map[string]struct{})
	for pos, idx := range order {
		n := &nodes[idx]
		if pos > 0 && n.ID == nodes[order[pos-1]].ID {
			err := newError(ClassName, CodeDuplicateNode, "duplicate node id")
			err.Node = n.ID
			return err
		}
		if !isValidName(n.Output) {
			err := newError(ClassName, CodeInvalidName, "invalid node output schema")
			err.Node = n.ID
			return err
		}
		if n.Reducer != "" && !isValidName(n.Reducer) {
			err := newError(ClassName, CodeInvalidName, "invalid reducer name")
			err.Node = n.ID
			return err
		}
		if n.Policy != "" && !isValidPolicy(n.Policy) {
			err := newError(ClassName, CodeInvalidPolicy, "policy must be 64 lowercase hex characters")
			err.Node = n.ID
			return err
		}
		if err := validateNodePortNames(n.ID, n.Inputs); err != nil {
			return err
		}
		for si, s := range n.Slots {
			if !isValidName(s.Name) {
				err := newError(ClassName, CodeInvalidName, "invalid slot name")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if _, exists := seenSlots[s.Name]; exists {
				err := newError(ClassName, CodeDuplicateSlot, "duplicate slot name")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			seenSlots[s.Name] = struct{}{}
			if !isValidName(s.Capability) {
				err := newError(ClassName, CodeInvalidName, "invalid slot capability")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if !isValidName(s.Purpose) {
				err := newError(ClassName, CodeInvalidName, "invalid slot purpose")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if !isValidName(s.Schema) {
				err := newError(ClassName, CodeInvalidName, "invalid slot schema")
				err.Node = n.ID
				err.Slot = si
				return err
			}
		}
	}
	return nil
}

func validateNodePortNames(nodeID string, ports []Port) error {
	for _, port := range ports {
		if !isValidName(port.Name) {
			err := newError(ClassName, CodeInvalidName, "invalid port name")
			err.Node = nodeID
			return err
		}
	}

	portOrder := make([]int, len(ports))
	for i := range portOrder {
		portOrder[i] = i
	}
	slices.SortStableFunc(portOrder, func(a, b int) int {
		return strings.Compare(ports[a].Name, ports[b].Name)
	})
	for pos, pi := range portOrder {
		port := ports[pi]
		if pos > 0 && port.Name == ports[portOrder[pos-1]].Name {
			err := newError(ClassName, CodeDuplicatePort, "duplicate port name on consumer node")
			err.Node = nodeID
			err.Port = port.Name
			return err
		}
		if !isValidName(port.From) {
			err := newError(ClassName, CodeInvalidName, "invalid port producer reference")
			err.Node = nodeID
			err.Port = port.Name
			return err
		}
		if !isValidName(port.Schema) {
			err := newError(ClassName, CodeInvalidName, "invalid port schema")
			err.Node = nodeID
			err.Port = port.Name
			return err
		}
	}
	return nil
}

func validateNodeShapes(nodes []Node, nodeByID map[string]int) error {
	var inputCount, computeCount int
	for i := range nodes {
		n := &nodes[i]
		switch n.Kind {
		case KindInput:
			inputCount++
			if n.Reducer != "" {
				err := newError(ClassNodeShape, CodeInputHasReducer, "input node must have empty reducer")
				err.Node = n.ID
				return err
			}
			if n.Policy != "" {
				err := newError(ClassNodeShape, CodeInputHasPolicy, "input node must have empty policy")
				err.Node = n.ID
				return err
			}
			if len(n.Inputs) > 0 {
				err := newError(ClassNodeShape, CodeInputHasPorts, "input node must not declare ports")
				err.Node = n.ID
				if isValidName(n.Inputs[0].Name) {
					err.Port = n.Inputs[0].Name
				}
				return err
			}
			if len(n.Slots) > 0 {
				err := newError(ClassNodeShape, CodeInputHasSlots, "input node must not declare slots")
				err.Node = n.ID
				err.Slot = 0
				return err
			}
		case KindView:
			computeCount++
			if n.Reducer == "" {
				err := newError(ClassNodeShape, CodeMissingReducer, "view node requires reducer")
				err.Node = n.ID
				return err
			}
			if n.Policy == "" {
				err := newError(ClassNodeShape, CodeMissingPolicy, "view node requires policy pin")
				err.Node = n.ID
				return err
			}
			if len(n.Inputs) == 0 {
				err := newError(ClassNodeShape, CodeMissingPorts, "view node requires at least one input port")
				err.Node = n.ID
				return err
			}
			if len(n.Slots) > 0 {
				err := newError(ClassNodeShape, CodeViewHasSlots, "view node must not declare slots")
				err.Node = n.ID
				err.Slot = 0
				return err
			}
		case KindDecision:
			computeCount++
			if n.Reducer == "" {
				err := newError(ClassNodeShape, CodeMissingReducer, "decision node requires reducer")
				err.Node = n.ID
				return err
			}
			if n.Policy == "" {
				err := newError(ClassNodeShape, CodeMissingPolicy, "decision node requires policy pin")
				err.Node = n.ID
				return err
			}
			if len(n.Inputs) == 0 {
				err := newError(ClassNodeShape, CodeMissingPorts, "decision node requires at least one input port")
				err.Node = n.ID
				return err
			}
			for si, s := range n.Slots {
				if s.Ceiling <= 0 {
					err := newError(ClassNodeShape, CodeInvalidCeiling, "slot ceiling must be positive")
					err.Node = n.ID
					err.Slot = si
					return err
				}
			}
		default:
			err := newError(ClassNodeShape, CodeInvalidKind, "node kind must be input, view, or decision")
			err.Node = n.ID
			return err
		}
		// Decisions are terminal: reject any port whose resolved producer is a decision.
		for _, port := range n.Inputs {
			if prodIdx, ok := nodeByID[port.From]; ok && nodes[prodIdx].Kind == KindDecision {
				err := newError(ClassNodeShape, CodeDecisionAsProducer, "decision node is terminal and cannot feed another node")
				err.Node = n.ID
				err.Port = port.Name
				return err
			}
		}
	}

	if inputCount == 0 {
		return newError(ClassNodeShape, CodeMissingInput, "graph requires at least one input node")
	}
	if computeCount == 0 {
		return newError(ClassNodeShape, CodeMissingCompute, "graph requires at least one view or decision node")
	}
	return nil
}

// localizeCycleError identifies the lexicographically smallest node belonging
// to a self-edge or directed cycle using iterative Tarjan SCC (O(V + E)).
func localizeCycleError(nodes []Node, dependents [][]int, nodeByID map[string]int) *Error {
	n := len(nodes)
	inCycle := make([]bool, n)

	// Mark self-edges directly.
	for u := 0; u < n; u++ {
		for _, port := range nodes[u].Inputs {
			if nodeByID[port.From] == u {
				inCycle[u] = true
				break
			}
		}
	}

	// Iterative Tarjan SCC to mark every node in an SCC of size >= 2.
	index := make([]int, n)
	lowlink := make([]int, n)
	onStack := make([]bool, n)
	for i := range index {
		index[i] = -1
	}
	var tarjanStack []int
	nextIndex := 0

	type frame struct {
		u    int
		next int
	}
	var callStack []frame

	for start := 0; start < n; start++ {
		if index[start] != -1 {
			continue
		}
		index[start] = nextIndex
		lowlink[start] = nextIndex
		nextIndex++
		tarjanStack = append(tarjanStack, start)
		onStack[start] = true
		callStack = append(callStack, frame{u: start, next: 0})

		for len(callStack) > 0 {
			top := &callStack[len(callStack)-1]
			u := top.u
			if top.next < len(dependents[u]) {
				v := dependents[u][top.next]
				top.next++
				if index[v] == -1 {
					index[v] = nextIndex
					lowlink[v] = nextIndex
					nextIndex++
					tarjanStack = append(tarjanStack, v)
					onStack[v] = true
					callStack = append(callStack, frame{u: v, next: 0})
				} else if onStack[v] {
					if index[v] < lowlink[u] {
						lowlink[u] = index[v]
					}
				}
				continue
			}

			// Finished exploring u's outgoing edges.
			if lowlink[u] == index[u] {
				sccStart := len(tarjanStack) - 1
				for tarjanStack[sccStart] != u {
					sccStart--
				}
				scc := tarjanStack[sccStart:]
				if len(scc) >= 2 {
					for _, w := range scc {
						inCycle[w] = true
					}
				}
				for _, w := range scc {
					onStack[w] = false
				}
				tarjanStack = tarjanStack[:sccStart]
			}
			callStack = callStack[:len(callStack)-1]
			if len(callStack) > 0 {
				parent := callStack[len(callStack)-1].u
				if lowlink[u] < lowlink[parent] {
					lowlink[parent] = lowlink[u]
				}
			}
		}
	}

	// Pick the smallest node index (lexicographically smallest ID) in any cycle.
	for u := 0; u < n; u++ {
		if !inCycle[u] {
			continue
		}
		for _, port := range nodes[u].Inputs {
			if nodeByID[port.From] == u {
				err := newError(ClassCycle, CodeSelfEdge, "node cannot depend on itself")
				err.Node = nodes[u].ID
				err.Port = port.Name
				return err
			}
		}
		err := newError(ClassCycle, CodeCycle, "graph contains a dependency cycle")
		err.Node = nodes[u].ID
		return err
	}

	return newError(ClassCycle, CodeCycle, "graph contains a dependency cycle")
}

func isValidName(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	c0 := s[0]
	if c0 < 'a' || c0 > 'z' {
		return false
	}
	for i := 1; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}

func isValidPolicy(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') {
			continue
		}
		return false
	}
	return true
}

func checkedAddInt(a, b int) (int, bool) {
	if a < 0 || b < 0 || a > math.MaxInt-b {
		return 0, false
	}
	return a + b, true
}

func decimalLenInt64(v int64) int {
	var buf [20]byte
	return len(strconv.AppendInt(buf[:0], v, 10))
}

// exactCanonicalBytes computes the exact canonical JSON byte length for a
// validated Spec (and a tight unescaped lower bound for an unvalidated Spec)
// using checked integer arithmetic.
func exactCanonicalBytes(spec Spec) (int, bool) {
	// {"schema":"<schema>","nodes":[...]}
	total, ok := checkedAddInt(len(`{"schema":"","nodes":[]}`), len(spec.Schema))
	if !ok {
		return 0, false
	}
	const (
		nodeFixed = len(`{"id":"","kind":"","output":"","reducer":"","policy":"","inputs":[],"slots":[]}`)
		portFixed = len(`{"name":"","from":"","schema":""}`)
		slotFixed = len(`{"name":"","capability":"","purpose":"","schema":"","ceiling":}`)
	)
	for i := range spec.Nodes {
		if i > 0 {
			total, ok = checkedAddInt(total, 1)
			if !ok {
				return 0, false
			}
		}
		n := &spec.Nodes[i]
		for _, add := range []int{
			nodeFixed,
			len(n.ID),
			len(n.Kind),
			len(n.Output),
			len(n.Reducer),
			len(n.Policy),
		} {
			total, ok = checkedAddInt(total, add)
			if !ok {
				return 0, false
			}
		}
		for j, port := range n.Inputs {
			if j > 0 {
				total, ok = checkedAddInt(total, 1)
				if !ok {
					return 0, false
				}
			}
			for _, add := range []int{portFixed, len(port.Name), len(port.From), len(port.Schema)} {
				total, ok = checkedAddInt(total, add)
				if !ok {
					return 0, false
				}
			}
		}
		for j, slot := range n.Slots {
			if j > 0 {
				total, ok = checkedAddInt(total, 1)
				if !ok {
					return 0, false
				}
			}
			for _, add := range []int{
				slotFixed,
				len(slot.Name),
				len(slot.Capability),
				len(slot.Purpose),
				len(slot.Schema),
				decimalLenInt64(slot.Ceiling),
			} {
				total, ok = checkedAddInt(total, add)
				if !ok {
					return 0, false
				}
			}
		}
	}
	return total, true
}

// encodeCanonical encodes a validated canonical Spec into compact JSON in the
// exact fixed field order specified by CONTRACT.md §1. All strings in a
// validated Spec are restricted ASCII without characters requiring JSON escapes.
func encodeCanonical(spec Spec, sizeHint int) []byte {
	b := make([]byte, 0, sizeHint)
	b = append(b, `{"schema":"`...)
	b = append(b, spec.Schema...)
	b = append(b, `","nodes":[`...)
	for i := range spec.Nodes {
		if i > 0 {
			b = append(b, ',')
		}
		n := &spec.Nodes[i]
		b = append(b, `{"id":"`...)
		b = append(b, n.ID...)
		b = append(b, `","kind":"`...)
		b = append(b, n.Kind...)
		b = append(b, `","output":"`...)
		b = append(b, n.Output...)
		b = append(b, `","reducer":"`...)
		b = append(b, n.Reducer...)
		b = append(b, `","policy":"`...)
		b = append(b, n.Policy...)
		b = append(b, `","inputs":[`...)
		for j, port := range n.Inputs {
			if j > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"name":"`...)
			b = append(b, port.Name...)
			b = append(b, `","from":"`...)
			b = append(b, port.From...)
			b = append(b, `","schema":"`...)
			b = append(b, port.Schema...)
			b = append(b, `"}`...)
		}
		b = append(b, `],"slots":[`...)
		for j, slot := range n.Slots {
			if j > 0 {
				b = append(b, ',')
			}
			b = append(b, `{"name":"`...)
			b = append(b, slot.Name...)
			b = append(b, `","capability":"`...)
			b = append(b, slot.Capability...)
			b = append(b, `","purpose":"`...)
			b = append(b, slot.Purpose...)
			b = append(b, `","schema":"`...)
			b = append(b, slot.Schema...)
			b = append(b, `","ceiling":`...)
			b = strconv.AppendInt(b, slot.Ceiling, 10)
			b = append(b, '}')
		}
		b = append(b, `]}`...)
	}
	b = append(b, `]}`...)
	return b
}

// intMinHeap is a zero-boxing binary min-heap of node indices.
type intMinHeap []int

func (h *intMinHeap) push(x int) {
	*h = append(*h, x)
	i := len(*h) - 1
	for i > 0 {
		parent := (i - 1) / 2
		if (*h)[parent] <= (*h)[i] {
			break
		}
		(*h)[parent], (*h)[i] = (*h)[i], (*h)[parent]
		i = parent
	}
}

func (h *intMinHeap) pop() int {
	s := *h
	min := s[0]
	last := s[len(s)-1]
	s = s[:len(s)-1]
	if len(s) > 0 {
		s[0] = last
		i := 0
		for {
			left := 2*i + 1
			if left >= len(s) {
				break
			}
			smallest := left
			if right := left + 1; right < len(s) && s[right] < s[left] {
				smallest = right
			}
			if s[i] <= s[smallest] {
				break
			}
			s[i], s[smallest] = s[smallest], s[i]
			i = smallest
		}
	}
	*h = s
	return min
}
