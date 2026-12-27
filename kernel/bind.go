package kernel

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"slices"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
)

// ContentDigest computes the canonical lowercase SHA-256 hex digest of payload.
func ContentDigest(payload []byte) string {
	sum := sha256.Sum256(payload)
	return hex.EncodeToString(sum[:])
}

// DataValue is an immutable typed value pairing a schema ID with owned
// canonical bytes.
type DataValue struct {
	schema string
	bytes  []byte
}

// NewDataValue constructs an immutable DataValue by cloning payload. A nil
// payload is normalized to a non-nil empty byte slice when constructed via
// NewDataValue so initialized values are distinguishable from unset values.
func NewDataValue(schema string, payload []byte) DataValue {
	var copied []byte
	if payload == nil {
		copied = []byte{}
	} else {
		copied = slices.Clone(payload)
	}
	return DataValue{
		schema: schema,
		bytes:  copied,
	}
}

// Schema returns the value's schema ID.
func (v DataValue) Schema() string { return v.schema }

// Bytes returns a caller-owned defensive copy of the canonical bytes.
func (v DataValue) Bytes() []byte {
	if v.bytes == nil {
		return nil
	}
	return slices.Clone(v.bytes)
}

// Len returns the byte length of the value payload.
func (v DataValue) Len() int { return len(v.bytes) }

// IsSet reports whether v was constructed with a payload (even if zero bytes).
func (v DataValue) IsSet() bool { return v.bytes != nil }

// Digest returns the lowercase SHA-256 hex digest of v's canonical bytes, or ""
// if v is unset.
func (v DataValue) Digest() string {
	if v.bytes == nil {
		return ""
	}
	return ContentDigest(v.bytes)
}

// NamedValue is a read-only predecessor value passed to a pure Reducer.
type NamedValue struct {
	port  string
	value DataValue
}

// NewNamedValue constructs a read-only NamedValue for port.
func NewNamedValue(port string, value DataValue) NamedValue {
	return NamedValue{port: port, value: value}
}

// Port returns the consumer port name bound to this predecessor value.
func (n NamedValue) Port() string { return n.port }

// Value returns the immutable DataValue supplied on this port.
func (n NamedValue) Value() DataValue { return n.value }

// Outcome identifies the deterministic disposition of a computation node.
type Outcome string

const (
	OutcomeValue   Outcome = "value"
	OutcomeAbstain Outcome = "abstain"
	OutcomeDeny    Outcome = "deny"
)

// IsValid reports whether o is one of value, abstain, or deny.
func (o Outcome) IsValid() bool {
	switch o {
	case OutcomeValue, OutcomeAbstain, OutcomeDeny:
		return true
	default:
		return false
	}
}

// SlotProposal represents one ordered potential effect request emitted by a
// successful decision node.
type SlotProposal struct {
	Name    string
	Payload DataValue
	Cost    int64
}

// ReducerOutput is the bounded pure output returned by a Reducer.
type ReducerOutput struct {
	Outcome Outcome
	Reason  string
	Value   DataValue
	Slots   []SlotProposal
}

// Reducer is a pure function from read-only named predecessor values to a
// bounded Outcome, stable reason code, value, and ordered optional slot
// proposals.
type Reducer func(inputs []NamedValue) (ReducerOutput, error)

// PortSpec describes one named, typed input port in a reducer signature.
type PortSpec struct {
	Name   string
	Schema string
}

// Binding binds one compiled pure Reducer implementation to an exact declared
// node signature. Multiple nodes may share a Binding only when their reducer
// name, policy pin, ordered port schemas, output schema, and exact slot
// declarations are identical.
type Binding struct {
	Reducer string
	Policy  string
	Inputs  []PortSpec
	Output  string
	Slots   []graph.Slot
	Fn      Reducer
}

type boundNode struct {
	node    graph.Node
	portIdx []int // producer node index in Program.nodes corresponding to node.Inputs[j]
	support []int // sorted indices into Program.inputIDs
	binding Binding
}

// Program is an immutable, verified binding of a *graph.Plan, a host-approved
// Profile, and exact reducer implementations.
type Program struct {
	plan          *graph.Plan
	profile       Profile
	planDigest    string
	profileDigest string
	nodes         []boundNode // ordered identically to plan.Spec().Nodes (ascending ASCII ID)
	nodeIndex     map[string]int
	orderIndices  []int    // indices into Program.nodes in plan.Order()
	inputIDs      []string // ascending ASCII order
	inputIndex    map[string]int
}

// Bind validates plan against profile, checks profile ceilings against a fresh
// pass without arithmetic overflow, forbids slots in mater.Projection scope, and
// binds exactly one Reducer implementation per declared signature.
func Bind(plan *graph.Plan, profile Profile, bindings []Binding) (*Program, error) {
	if err := profile.Validate(); err != nil {
		return nil, err
	}
	if plan == nil || plan.Digest() == "" {
		return nil, newKernelError(ErrBinding, ClassLimit, CodeInvalidPlan, "nil or uncompiled graph plan")
	}

	// Re-verify the plan against profile.GraphLimits so looser plans cannot bypass
	// profile graph ceilings or pass forged/mutated plan structures.
	spec := plan.Spec()
	recompiled, gerr := graph.Compile(spec, profile.GraphLimits())
	if gerr != nil {
		return nil, newKernelError(errors.Join(ErrBinding, gerr), ClassLimit, CodeInvalidPlan, "plan violates profile graph limits")
	}
	if recompiled.Digest() != plan.Digest() {
		return nil, newKernelError(ErrBinding, ClassLimit, CodeInvalidPlan, "plan digest mismatch against compiled spec")
	}
	canonSpec := recompiled.Spec()

	// Validate all provided bindings once and forbid duplicate reducer names.
	byReducer, err := validateAndIndexBindings(profile, bindings)
	if err != nil {
		return nil, err
	}

	// Check graph-wide schema permissions, scope slot rules, and fresh-pass ceilings
	// in canonical node/port/slot order with checked arithmetic.
	if err := checkPlanAgainstProfile(canonSpec, profile); err != nil {
		return nil, err
	}

	nodes := make([]boundNode, len(canonSpec.Nodes))
	nodeIndex := make(map[string]int, len(canonSpec.Nodes))
	inputIDs := make([]string, 0, len(canonSpec.Nodes))
	inputIndex := make(map[string]int)

	for i, n := range canonSpec.Nodes {
		nodeIndex[n.ID] = i
		nodes[i] = boundNode{node: n}
		if n.Kind == graph.KindInput {
			inputIndex[n.ID] = len(inputIDs)
			inputIDs = append(inputIDs, n.ID)
		}
	}

	for i := range nodes {
		n := &nodes[i].node
		if len(n.Inputs) > 0 {
			nodes[i].portIdx = make([]int, len(n.Inputs))
			for j, port := range n.Inputs {
				nodes[i].portIdx[j] = nodeIndex[port.From]
			}
		}
		if n.Kind == graph.KindInput {
			continue
		}
		b, ok := byReducer[n.Reducer]
		if !ok {
			err := newKernelError(ErrBinding, ClassBinding, CodeMissingBinding, "missing reducer binding for computation node")
			err.Node = n.ID
			return nil, err
		}
		if err := matchBindingSignature(n, b); err != nil {
			return nil, err
		}
		nodes[i].binding = b
	}

	order := recompiled.Order()
	orderIndices := make([]int, len(order))
	for pos, id := range order {
		orderIndices[pos] = nodeIndex[id]
	}

	// Compute exact transitive source support sets in topological order.
	for _, idx := range orderIndices {
		bn := &nodes[idx]
		if bn.node.Kind == graph.KindInput {
			bn.support = []int{inputIndex[bn.node.ID]}
			continue
		}
		bn.support = mergeSupport(nodes, bn.portIdx)
	}

	return &Program{
		plan:          recompiled,
		profile:       profile,
		planDigest:    recompiled.Digest(),
		profileDigest: profile.Digest(),
		nodes:         nodes,
		nodeIndex:     nodeIndex,
		orderIndices:  orderIndices,
		inputIDs:      inputIDs,
		inputIndex:    inputIndex,
	}, nil
}

func validateAndIndexBindings(profile Profile, bindings []Binding) (map[string]Binding, error) {
	byReducer := make(map[string]Binding, len(bindings))
	for _, raw := range bindings {
		if !isValidName(raw.Reducer) {
			return nil, newKernelError(ErrBinding, ClassName, CodeInvalidBinding, "invalid reducer binding name")
		}
		if _, dup := byReducer[raw.Reducer]; dup {
			return nil, newKernelError(ErrBinding, ClassBinding, CodeDuplicateBinding, "duplicate reducer binding")
		}
		if !isValidPolicy(raw.Policy) {
			return nil, newKernelError(ErrBinding, ClassName, CodeInvalidBinding, "binding policy must be 64 lowercase hex characters")
		}
		if raw.Fn == nil {
			return nil, newKernelError(ErrBinding, ClassBinding, CodeInvalidBinding, "binding reducer function cannot be nil")
		}
		if !isValidName(raw.Output) {
			return nil, newKernelError(ErrBinding, ClassName, CodeInvalidBinding, "invalid binding output schema")
		}
		if _, ok := profile.codecBySchema[raw.Output]; !ok {
			return nil, newKernelError(ErrBinding, ClassType, CodeDisallowedSchema, "binding output schema not permitted by profile")
		}
		if len(profile.policyByReducer) > 0 {
			ap, ok := profile.policyByReducer[raw.Reducer]
			if !ok || ap.Policy != raw.Policy {
				return nil, newKernelError(ErrBinding, ClassBinding, CodeDisallowedPolicy, "reducer policy pin not approved by profile")
			}
		}

		seenPorts := make(map[string]struct{}, len(raw.Inputs))
		for pi, port := range raw.Inputs {
			if !isValidName(port.Name) || !isValidName(port.Schema) {
				err := newKernelError(ErrBinding, ClassName, CodeInvalidBinding, "invalid binding port name or schema")
				err.Port = port.Name
				return nil, err
			}
			if _, dup := seenPorts[port.Name]; dup {
				err := newKernelError(ErrBinding, ClassName, CodeInvalidBinding, "duplicate port in binding")
				err.Port = port.Name
				return nil, err
			}
			seenPorts[port.Name] = struct{}{}
			if pi > 0 && raw.Inputs[pi-1].Name >= port.Name {
				err := newKernelError(ErrBinding, ClassBinding, CodeSignatureMismatch, "binding input ports must be strictly ordered by ascending name")
				err.Port = port.Name
				return nil, err
			}
			if _, ok := profile.codecBySchema[port.Schema]; !ok {
				err := newKernelError(ErrBinding, ClassType, CodeDisallowedSchema, "binding port schema not permitted by profile")
				err.Port = port.Name
				return nil, err
			}
		}

		if profile.Scope().Kind == mater.Projection && len(raw.Slots) > 0 {
			err := newKernelError(ErrBinding, ClassBinding, CodeProjectionSlots, "projection scope forbids bindings with slots")
			err.Slot = 0
			return nil, err
		}

		seenSlots := make(map[string]struct{}, len(raw.Slots))
		for si, s := range raw.Slots {
			if !isValidName(s.Name) || !isValidName(s.Capability) || !isValidName(s.Purpose) || !isValidName(s.Schema) || s.Ceiling <= 0 {
				err := newKernelError(ErrBinding, ClassBinding, CodeInvalidBinding, "invalid slot descriptor in binding")
				err.Slot = si
				return nil, err
			}
			if _, dup := seenSlots[s.Name]; dup {
				err := newKernelError(ErrBinding, ClassName, CodeInvalidBinding, "duplicate slot name in binding")
				err.Slot = si
				return nil, err
			}
			seenSlots[s.Name] = struct{}{}
			rightOK, purposeOK := profile.allowsSlotCapabilityPurpose(s.Capability, s.Purpose)
			if !rightOK {
				err := newKernelError(ErrBinding, ClassBinding, CodeDisallowedRight, "binding slot capability not allowed by profile")
				err.Slot = si
				return nil, err
			}
			if !purposeOK {
				detail := "binding slot purpose not allowed by profile"
				if len(profile.slotPairSet) > 0 {
					detail = "binding slot capability and purpose pair not authorized by profile"
				}
				err := newKernelError(ErrBinding, ClassBinding, CodeDisallowedPurpose, detail)
				err.Slot = si
				return nil, err
			}
			if _, ok := profile.codecBySchema[s.Schema]; !ok {
				err := newKernelError(ErrBinding, ClassType, CodeDisallowedSchema, "binding slot schema not permitted by profile")
				err.Slot = si
				return nil, err
			}
		}

		cloned := Binding{
			Reducer: raw.Reducer,
			Policy:  raw.Policy,
			Inputs:  slices.Clone(raw.Inputs),
			Output:  raw.Output,
			Slots:   slices.Clone(raw.Slots),
			Fn:      raw.Fn,
		}
		byReducer[cloned.Reducer] = cloned
	}
	return byReducer, nil
}

func checkPlanAgainstProfile(spec graph.Spec, profile Profile) error {
	pl := profile.PassLimits()
	var (
		computeCount int
		totalSlots   int
		sumSlotCost  int64
	)

	for i := range spec.Nodes {
		n := &spec.Nodes[i]
		if _, ok := profile.codecBySchema[n.Output]; !ok {
			err := newKernelError(ErrInvalidProfile, ClassType, CodeDisallowedSchema, "node output schema not permitted by profile")
			err.Node = n.ID
			return err
		}
		for _, port := range n.Inputs {
			if _, ok := profile.codecBySchema[port.Schema]; !ok {
				err := newKernelError(ErrInvalidProfile, ClassType, CodeDisallowedSchema, "port schema not permitted by profile")
				err.Node = n.ID
				err.Port = port.Name
				return err
			}
		}

		if n.Kind == graph.KindView || n.Kind == graph.KindDecision {
			var ok bool
			computeCount, ok = checkedAddInt(computeCount, 1)
			if !ok {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingOverflow, "computation count overflow")
				err.Node = n.ID
				return err
			}
			if computeCount > pl.MaxEvaluations {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingExceeded, "fresh pass computation count exceeds profile MaxEvaluations")
				err.Node = n.ID
				return err
			}
			if computeCount > pl.MaxTraceEntries {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingExceeded, "fresh pass trace count exceeds profile MaxTraceEntries")
				err.Node = n.ID
				return err
			}
		}

		if n.Kind == graph.KindDecision {
			if _, ok := profile.permittedOutputs[n.Output]; !ok {
				err := newKernelError(ErrInvalidProfile, ClassType, CodeDisallowedSchema, "decision output schema not in profile permitted outputs")
				err.Node = n.ID
				return err
			}
		}

		if len(n.Slots) > 0 && profile.Scope().Kind == mater.Projection {
			err := newKernelError(ErrInvalidProfile, ClassBinding, CodeProjectionSlots, "projection scope forbids declared slots")
			err.Node = n.ID
			err.Slot = 0
			return err
		}

		for si, s := range n.Slots {
			rightOK, purposeOK := profile.allowsSlotCapabilityPurpose(s.Capability, s.Purpose)
			if !rightOK {
				err := newKernelError(ErrInvalidProfile, ClassBinding, CodeDisallowedRight, "slot capability not in profile AllowedRights")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if !purposeOK {
				detail := "slot purpose not in profile AllowedPurposes"
				if len(profile.slotPairSet) > 0 {
					detail = "slot capability and purpose pair not authorized by profile"
				}
				err := newKernelError(ErrInvalidProfile, ClassBinding, CodeDisallowedPurpose, detail)
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if _, ok := profile.codecBySchema[s.Schema]; !ok {
				err := newKernelError(ErrInvalidProfile, ClassType, CodeDisallowedSchema, "slot schema not permitted by profile")
				err.Node = n.ID
				err.Slot = si
				return err
			}

			var ok bool
			totalSlots, ok = checkedAddInt(totalSlots, 1)
			if !ok {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingOverflow, "slot count arithmetic overflow")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if totalSlots > pl.MaxProposedSlots {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingExceeded, "plan slot count exceeds profile MaxProposedSlots")
				err.Node = n.ID
				err.Slot = si
				return err
			}

			sumSlotCost, ok = checkedAddInt64(sumSlotCost, s.Ceiling)
			if !ok {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingOverflow, "summed slot cost arithmetic overflow")
				err.Node = n.ID
				err.Slot = si
				return err
			}
			if sumSlotCost > pl.MaxSlotCost {
				err := newKernelError(ErrInvalidProfile, ClassLimit, CodeCeilingExceeded, "summed slot ceilings exceed profile MaxSlotCost")
				err.Node = n.ID
				err.Slot = si
				return err
			}
		}
	}
	return nil
}

func matchBindingSignature(n *graph.Node, b Binding) error {
	if b.Policy != n.Policy {
		err := newKernelError(ErrBinding, ClassBinding, CodeSignatureMismatch, "binding policy pin mismatch")
		err.Node = n.ID
		return err
	}
	if b.Output != n.Output {
		err := newKernelError(ErrBinding, ClassType, CodeSignatureMismatch, "binding output schema mismatch")
		err.Node = n.ID
		return err
	}
	if len(b.Inputs) != len(n.Inputs) {
		err := newKernelError(ErrBinding, ClassBinding, CodeSignatureMismatch, "binding input port count mismatch")
		err.Node = n.ID
		return err
	}
	for i, np := range n.Inputs {
		bp := b.Inputs[i]
		if bp.Name != np.Name || bp.Schema != np.Schema {
			err := newKernelError(ErrBinding, ClassType, CodeSignatureMismatch, "binding input port name or schema mismatch")
			err.Node = n.ID
			err.Port = np.Name
			return err
		}
	}
	if len(b.Slots) != len(n.Slots) {
		err := newKernelError(ErrBinding, ClassBinding, CodeSignatureMismatch, "binding slot count mismatch")
		err.Node = n.ID
		return err
	}
	for si, ns := range n.Slots {
		if b.Slots[si] != ns {
			err := newKernelError(ErrBinding, ClassBinding, CodeSignatureMismatch, "binding slot descriptor mismatch")
			err.Node = n.ID
			err.Slot = si
			return err
		}
	}
	return nil
}

func mergeSupport(nodes []boundNode, producerIdx []int) []int {
	if len(producerIdx) == 0 {
		return nil
	}
	seen := make(map[int]struct{})
	var out []int
	for _, p := range producerIdx {
		for _, inp := range nodes[p].support {
			if _, ok := seen[inp]; !ok {
				seen[inp] = struct{}{}
				out = append(out, inp)
			}
		}
	}
	slices.Sort(out)
	return out
}

// Plan returns an independent *graph.Plan header pointing to p's immutable
// compiled plan data so assigning *p.Plan() = *otherPlan cannot mutate p.
func (p *Program) Plan() *graph.Plan {
	if p == nil || p.plan == nil {
		return nil
	}
	cp := *p.plan
	return &cp
}

// Profile returns the immutable Profile bound to p.
func (p *Program) Profile() Profile {
	if p == nil {
		return Profile{}
	}
	return p.profile
}

// Support returns a caller-owned sorted slice of transitive input source IDs
// supporting nodeID, or false if p is nil or nodeID is unknown.
func (p *Program) Support(nodeID string) ([]string, bool) {
	if p == nil {
		return nil, false
	}
	idx, ok := p.nodeIndex[nodeID]
	if !ok {
		return nil, false
	}
	sup := p.nodes[idx].support
	out := make([]string, len(sup))
	for i, sidx := range sup {
		out[i] = p.inputIDs[sidx]
	}
	return out, true
}

// ValidatePrepared checks that prep is non-zero and was constructed by p for its
// exact Plan and Profile digests.
func (p *Program) ValidatePrepared(prep Prepared) error {
	return p.validatePrepared(prep)
}

func (p *Program) validatePrepared(prep Prepared) error {
	if p == nil || prep.program == nil || prep.version == "" {
		return newKernelError(ErrProgramMismatch, ClassSnapshot, CodeProgramMismatch, "uninitialized program or prepared snapshot")
	}
	if prep.program != p || prep.planDigest != p.planDigest || prep.profileDigest != p.profileDigest {
		return newKernelError(ErrProgramMismatch, ClassSnapshot, CodeProgramMismatch, "prepared snapshot does not match program")
	}
	return nil
}
