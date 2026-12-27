package kernel

import (
	"errors"
	"slices"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
)

const (
	// ReasonUpstreamDenied is emitted when a node is short-circuited because at
	// least one required parent produced OutcomeDeny.
	ReasonUpstreamDenied = "upstream_denied"
	// ReasonMissingEvidence is emitted when a node is short-circuited because no
	// required parent denied, and at least one required parent is unavailable or
	// produced OutcomeAbstain.
	ReasonMissingEvidence = "missing_evidence"
)

// Compile-time check that (*Program) directly satisfies mater.Reducer[Prepared, Proposal].
var _ mater.Reducer[Prepared, Proposal] = (*Program)(nil)

// ViewDelta records the deterministic outcome of one evaluated view node in
// canonical plan order, pinned to its exact transitive source support vector.
type ViewDelta struct {
	NodeID         string
	Schema         string
	Outcome        Outcome
	Reason         string
	Value          DataValue
	ContentDigest  string
	ProducerPolicy string
	PlanDigest     string
	ProfileDigest  string
	Support        []SourceSupport
}

// CachedValue converts v into an independent CachedValue with a cloned support
// slice suitable for feeding back into Input.CachedValues on a subsequent pass.
func (v ViewDelta) CachedValue() CachedValue {
	return CachedValue{
		NodeID:         v.NodeID,
		Schema:         v.Schema,
		Outcome:        v.Outcome,
		Reason:         v.Reason,
		Value:          v.Value,
		ContentDigest:  v.ContentDigest,
		ProducerPolicy: v.ProducerPolicy,
		PlanDigest:     v.PlanDigest,
		ProfileDigest:  v.ProfileDigest,
		Support:        slices.Clone(v.Support),
	}
}

// DecisionRecord records the deterministic outcome of one evaluated decision
// node in canonical plan order.
type DecisionRecord struct {
	NodeID         string
	Schema         string
	Outcome        Outcome
	Reason         string
	Value          DataValue
	ContentDigest  string
	ProducerPolicy string
	SlotNames      []string
}

// RequestedSlot records one ordered effect slot proposed by a successful
// decision node.
type RequestedSlot struct {
	NodeID     string
	Name       string
	Capability string
	Purpose    string
	Schema     string
	Payload    DataValue
	Cost       int64
	Ceiling    int64
}

// TraceInput records the payload-free status and digest of one named predecessor
// consumed by a computation node.
type TraceInput struct {
	Port   string
	From   string
	Status string
	Digest string
}

// TraceSlot records payload-free metadata for one proposed slot in a trace.
type TraceSlot struct {
	Name          string
	Capability    string
	Purpose       string
	Schema        string
	PayloadDigest string
	Cost          int64
}

// TraceEntry is one deterministic, payload-free semantic transition record for
// an evaluated or propagated computation node. It contains no timings,
// observation counts, raw payloads, or secrets.
type TraceEntry struct {
	NodeID          string
	Kind            string
	Policy          string
	Inputs          []TraceInput
	Outcome         Outcome
	Reason          string
	OutputDigest    string
	Propagated      bool
	Slots           []TraceSlot
	SlotsSuppressed bool
}

// Proposal is the immutable, caller-isolated candidate output of one bounded
// pass of (*Program).Decide. All slice-returning getters return fresh defensive
// copies.
type Proposal struct {
	version         string
	readOnlyRebuild bool
	views           []ViewDelta
	decisions       []DecisionRecord
	slots           []RequestedSlot
	affected        []string
	trace           []TraceEntry
}

// Version returns the Prepared.Version() pin bound to this Proposal.
func (p Proposal) Version() string { return p.version }

// IsReadOnlyRebuild reports whether this Proposal was produced in read-only
// rebuild mode with effect slots suppressed.
func (p Proposal) IsReadOnlyRebuild() bool { return p.readOnlyRebuild }

// IsEmpty reports whether the pass produced no affected nodes, deltas, slots,
// or trace entries (e.g. an idle reconciliation pass).
func (p Proposal) IsEmpty() bool {
	return len(p.affected) == 0 && len(p.views) == 0 && len(p.decisions) == 0 && len(p.slots) == 0 && len(p.trace) == 0
}

// Views returns a caller-owned deep copy of the ordered view deltas.
func (p Proposal) Views() []ViewDelta {
	out := make([]ViewDelta, len(p.views))
	for i, v := range p.views {
		v.Support = slices.Clone(v.Support)
		out[i] = v
	}
	return out
}

// Decisions returns a caller-owned deep copy of the ordered decision records.
func (p Proposal) Decisions() []DecisionRecord {
	out := make([]DecisionRecord, len(p.decisions))
	for i, d := range p.decisions {
		d.SlotNames = slices.Clone(d.SlotNames)
		out[i] = d
	}
	return out
}

// Slots returns a caller-owned copy of the ordered requested effect slots.
func (p Proposal) Slots() []RequestedSlot {
	return slices.Clone(p.slots)
}

// Affected returns a caller-owned copy of the affected computation node IDs in
// canonical plan order.
func (p Proposal) Affected() []string {
	return slices.Clone(p.affected)
}

// Trace returns a caller-owned deep copy of the bounded semantic trace entries.
func (p Proposal) Trace() []TraceEntry {
	out := make([]TraceEntry, len(p.trace))
	for i, tr := range p.trace {
		tr.Inputs = slices.Clone(tr.Inputs)
		tr.Slots = slices.Clone(tr.Slots)
		out[i] = tr
	}
	return out
}

type nodeResult struct {
	set     bool
	outcome Outcome
	reason  string
	value   DataValue
	digest  string
}

type passState struct {
	prog           *Program
	prep           Prepared
	limits         PassLimits
	results        []nodeResult
	evalCount      int
	traceCount     int
	transientBytes int
	totalSlots     int
	totalSlotCost  int64
	views          []ViewDelta
	decisions      []DecisionRecord
	slots          []RequestedSlot
	affected       []string
	trace          []TraceEntry
}

// Decide evaluates one validated Prepared snapshot purely and deterministically
// in canonical Plan.Order(), enforcing propagation rules (deny before abstain),
// reducer isolation, output/slot contract validation, and checked pass limits.
//
// On any contract fault, reducer error, panic, or ceiling overflow, Decide
// returns the zero Proposal{} and a typed payload-free *Error without exposing
// partial deltas.
func (p *Program) Decide(prep Prepared) (Proposal, error) {
	if err := p.validatePrepared(prep); err != nil {
		return Proposal{}, err
	}

	if len(prep.dirty) == 0 {
		if p.profile.Scope().Kind == mater.Obligation && !prep.readOnlyRebuild {
			return Proposal{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingChangedInput, "obligation pass cannot evaluate with zero affected nodes")
		}
		return Proposal{
			version:         prep.version,
			readOnlyRebuild: prep.readOnlyRebuild,
			views:           []ViewDelta{},
			decisions:       []DecisionRecord{},
			slots:           []RequestedSlot{},
			affected:        []string{},
			trace:           []TraceEntry{},
		}, nil
	}

	st := passState{
		prog:      p,
		prep:      prep,
		limits:    p.profile.PassLimits(),
		results:   make([]nodeResult, len(p.nodes)),
		views:     make([]ViewDelta, 0, len(prep.dirty)),
		decisions: make([]DecisionRecord, 0, len(prep.dirty)),
		slots:     make([]RequestedSlot, 0),
		affected:  make([]string, 0, len(prep.dirty)),
		trace:     make([]TraceEntry, 0, len(prep.dirty)),
	}

	for _, nodeID := range prep.dirty {
		idx, ok := p.nodeIndex[nodeID]
		if !ok {
			return Proposal{}, newKernelError(ErrProgramMismatch, ClassSnapshot, CodeProgramMismatch, "dirty node unknown to program")
		}
		if st.results[idx].set {
			continue
		}
		if err := st.evalNode(idx); err != nil {
			return Proposal{}, err
		}
	}

	return Proposal{
		version:         prep.version,
		readOnlyRebuild: prep.readOnlyRebuild,
		views:           st.views,
		decisions:       st.decisions,
		slots:           st.slots,
		affected:        st.affected,
		trace:           st.trace,
	}, nil
}

func (st *passState) evalNode(idx int) error {
	bn := &st.prog.nodes[idx]
	if bn.node.Kind == graph.KindInput {
		return newKernelError(ErrProgramMismatch, ClassSnapshot, CodeProgramMismatch, "cannot evaluate input node as computation")
	}

	var ok bool
	st.evalCount, ok = checkedAddInt(st.evalCount, 1)
	if !ok {
		return nodeError(ErrProposal, ClassLimit, CodeCeilingOverflow, bn.node.ID, "evaluation count overflow")
	}
	if st.evalCount > st.limits.MaxEvaluations {
		return nodeError(ErrProposal, ClassLimit, CodeEvaluationLimit, bn.node.ID, "evaluation count exceeds MaxEvaluations")
	}

	st.traceCount, ok = checkedAddInt(st.traceCount, 1)
	if !ok {
		return nodeError(ErrProposal, ClassLimit, CodeCeilingOverflow, bn.node.ID, "trace count overflow")
	}
	if st.traceCount > st.limits.MaxTraceEntries {
		return nodeError(ErrProposal, ClassLimit, CodeTraceLimit, bn.node.ID, "trace count exceeds MaxTraceEntries")
	}

	namedInputs, traceInputs, hasDeny, hasMissing, err := st.resolveInputs(bn)
	if err != nil {
		return err
	}

	if hasDeny {
		st.recordOutcome(idx, bn, traceInputs, OutcomeDeny, ReasonUpstreamDenied, DataValue{}, "", true, nil, nil, false)
		return nil
	}
	if hasMissing {
		st.recordOutcome(idx, bn, traceInputs, OutcomeAbstain, ReasonMissingEvidence, DataValue{}, "", true, nil, nil, false)
		return nil
	}

	callInputs := slices.Clone(namedInputs)
	out, panicked, rerr := invokeReducer(bn.binding.Fn, callInputs)
	if panicked {
		return nodeError(ErrReducer, ClassReducer, CodeReducerPanic, bn.node.ID, "reducer panicked during evaluation")
	}
	if rerr != nil {
		return nodeError(ErrReducer, ClassReducer, CodeReducerError, bn.node.ID, "reducer returned error")
	}
	if inputSliceMutated(namedInputs, callInputs) {
		return nodeError(ErrReducer, ClassReducer, CodeInputAliased, bn.node.ID, "reducer mutated read-only input slice")
	}

	if !out.Outcome.IsValid() {
		return nodeError(ErrReducer, ClassReducer, CodeInvalidOutcome, bn.node.ID, "reducer returned unknown outcome")
	}
	if !isValidName(out.Reason) {
		return nodeError(ErrReducer, ClassReducer, CodeInvalidReason, bn.node.ID, "reducer returned invalid or overlong reason code")
	}

	if out.Outcome != OutcomeValue {
		if len(out.Slots) > 0 {
			err := nodeError(ErrProposal, ClassProposal, CodeSlotForbidden, bn.node.ID, "non-value outcome cannot emit slots")
			err.Slot = 0
			return err
		}
		if out.Value.IsSet() || out.Value.Schema() != "" {
			return nodeError(ErrReducer, ClassReducer, CodeInvalidValue, bn.node.ID, "non-value outcome must not carry a payload value")
		}
		st.recordOutcome(idx, bn, traceInputs, out.Outcome, out.Reason, DataValue{}, "", false, nil, nil, false)
		return nil
	}

	if !out.Value.IsSet() || out.Value.Schema() != bn.node.Output {
		return nodeError(ErrReducer, ClassType, CodeInvalidValue, bn.node.ID, "reducer output value missing or wrong schema")
	}
	valLen := out.Value.Len()
	if valLen > st.limits.MaxPayloadBytes {
		return nodeError(ErrProposal, ClassLimit, CodeCeilingExceeded, bn.node.ID, "reducer output payload exceeds MaxPayloadBytes")
	}
	if err := st.addTransientBytes(bn.node.ID, valLen); err != nil {
		return err
	}
	if err := st.prog.profile.validateSchemaBytes(bn.node.Output, out.Value.bytes); err != nil {
		if errors.Is(err, errCodecPanicked) {
			return nodeError(ErrReducer, ClassReducer, CodeCodecPanic, bn.node.ID, "reducer output schema codec panicked")
		}
		return nodeError(ErrReducer, ClassType, CodeInvalidValue, bn.node.ID, "reducer output payload failed schema codec validation")
	}
	ownedVal := out.Value
	outDigest := ownedVal.Digest()

	reqSlots, traceSlots, suppressed, err := st.validateAndCollectSlots(bn, out.Slots)
	if err != nil {
		return err
	}

	st.recordOutcome(idx, bn, traceInputs, OutcomeValue, out.Reason, ownedVal, outDigest, false, reqSlots, traceSlots, suppressed)
	return nil
}

func (st *passState) resolveInputs(bn *boundNode) ([]NamedValue, []TraceInput, bool, bool, error) {
	traceIn := make([]TraceInput, len(bn.node.Inputs))
	var (
		hasDeny    bool
		hasMissing bool
		sharedVals []DataValue
	)

	for j, port := range bn.node.Inputs {
		prodIdx := bn.portIdx[j]
		prod := &st.prog.nodes[prodIdx]

		if prod.node.Kind == graph.KindInput {
			sidx, ok := st.prep.sourceByID[prod.node.ID]
			if !ok {
				err := nodeError(ErrInvalidInput, ClassSnapshot, CodeMissingSource, bn.node.ID, "missing prepared source entry")
				err.Port = port.Name
				err.Source = prod.node.ID
				return nil, nil, false, false, err
			}
			src := st.prep.sources[sidx]
			if src.Status != SourceValid {
				hasMissing = true
				traceIn[j] = TraceInput{
					Port:   port.Name,
					From:   prod.node.ID,
					Status: string(src.Status),
				}
				continue
			}
			if src.Bytes == nil {
				err := nodeError(ErrInvalidInput, ClassSnapshot, CodeMissingSourceBytes, bn.node.ID, "valid source missing verified bytes")
				err.Port = port.Name
				err.Source = prod.node.ID
				return nil, nil, false, false, err
			}
			if !hasDeny && !hasMissing {
				if sharedVals == nil {
					sharedVals = make([]DataValue, len(bn.node.Inputs))
				}
				// Share the immutable Prepared bytes without copying per port;
				// DataValue.Bytes() clones on caller read.
				sharedVals[j] = DataValue{schema: src.Schema, bytes: src.Bytes}
			}
			traceIn[j] = TraceInput{
				Port:   port.Name,
				From:   prod.node.ID,
				Status: string(SourceValid),
				Digest: src.ContentDigest,
			}
			continue
		}

		// Producer is a view node: resolve from current pass or validated clean parent cache.
		var (
			outcome Outcome
			val     DataValue
			digest  string
		)
		if res := st.results[prodIdx]; res.set {
			outcome = res.outcome
			val = res.value
			digest = res.digest
		} else if cv, ok := st.prep.cachedParents[prod.node.ID]; ok {
			outcome = cv.Outcome
			val = cv.Value
			digest = cv.ContentDigest
		} else {
			err := nodeError(ErrRebuildRequired, ClassSnapshot, CodeRebuildRequired, prod.node.ID, "missing clean boundary parent during evaluation")
			err.Port = port.Name
			return nil, nil, false, false, err
		}

		switch outcome {
		case OutcomeDeny:
			hasDeny = true
			traceIn[j] = TraceInput{Port: port.Name, From: prod.node.ID, Status: string(OutcomeDeny)}
		case OutcomeAbstain:
			hasMissing = true
			traceIn[j] = TraceInput{Port: port.Name, From: prod.node.ID, Status: string(OutcomeAbstain)}
		case OutcomeValue:
			if !hasDeny && !hasMissing {
				if sharedVals == nil {
					sharedVals = make([]DataValue, len(bn.node.Inputs))
				}
				// Share immutable DataValue directly without copying per port.
				sharedVals[j] = val
			}
			traceIn[j] = TraceInput{Port: port.Name, From: prod.node.ID, Status: string(OutcomeValue), Digest: digest}
		default:
			return nil, nil, false, false, nodeError(ErrReducer, ClassReducer, CodeInvalidOutcome, prod.node.ID, "unexpected producer outcome")
		}
	}

	if hasDeny || hasMissing {
		return nil, traceIn, hasDeny, hasMissing, nil
	}

	named := make([]NamedValue, len(bn.node.Inputs))
	for j, port := range bn.node.Inputs {
		named[j] = NewNamedValue(port.Name, sharedVals[j])
	}
	return named, traceIn, false, false, nil
}

func (st *passState) validateAndCollectSlots(bn *boundNode, proposals []SlotProposal) ([]RequestedSlot, []TraceSlot, bool, error) {
	if len(proposals) == 0 {
		return nil, nil, false, nil
	}
	if bn.node.Kind == graph.KindView {
		err := nodeError(ErrProposal, ClassProposal, CodeSlotForbidden, bn.node.ID, "view node cannot emit slots")
		err.Slot = 0
		return nil, nil, false, err
	}
	if st.prog.profile.Scope().Kind == mater.Projection {
		err := nodeError(ErrProposal, ClassProposal, CodeSlotForbidden, bn.node.ID, "projection scope cannot emit slots")
		err.Slot = 0
		return nil, nil, false, err
	}

	declByName := make(map[string]int, len(bn.node.Slots))
	for i, s := range bn.node.Slots {
		declByName[s.Name] = i
	}
	seen := make([]bool, len(bn.node.Slots))
	lastDeclIdx := -1

	var (
		reqSlots   []RequestedSlot
		traceSlots []TraceSlot
		suppressed bool
	)
	if !st.prep.readOnlyRebuild {
		capSlots := min(len(proposals), len(bn.node.Slots))
		reqSlots = make([]RequestedSlot, 0, capSlots)
		traceSlots = make([]TraceSlot, 0, capSlots)
	}

	for propIdx, sp := range proposals {
		declIdx, ok := declByName[sp.Name]
		if !ok {
			err := nodeError(ErrProposal, ClassProposal, CodeInvalidSlot, bn.node.ID, "decision emitted undeclared slot")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		if seen[declIdx] {
			err := nodeError(ErrProposal, ClassProposal, CodeDuplicateSlot, bn.node.ID, "decision emitted duplicate slot")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		if declIdx < lastDeclIdx {
			err := nodeError(ErrProposal, ClassProposal, CodeSlotOrder, bn.node.ID, "decision emitted slots out of declared order")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		seen[declIdx] = true
		lastDeclIdx = declIdx

		decl := bn.node.Slots[declIdx]
		if sp.Cost <= 0 || sp.Cost > decl.Ceiling {
			err := nodeError(ErrProposal, ClassProposal, CodeSlotCostInvalid, bn.node.ID, "slot requested cost must be positive and within ceiling")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		if !sp.Payload.IsSet() || sp.Payload.Schema() != decl.Schema {
			err := nodeError(ErrProposal, ClassType, CodeInvalidSlot, bn.node.ID, "slot payload missing or wrong schema")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		spLen := sp.Payload.Len()
		if spLen > st.limits.MaxPayloadBytes {
			err := nodeError(ErrProposal, ClassLimit, CodeCeilingExceeded, bn.node.ID, "slot payload exceeds MaxPayloadBytes")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		if err := st.addTransientBytes(bn.node.ID, spLen); err != nil {
			return nil, nil, false, err
		}
		if err := st.prog.profile.validateSchemaBytes(decl.Schema, sp.Payload.bytes); err != nil {
			if errors.Is(err, errCodecPanicked) {
				err := nodeError(ErrProposal, ClassProposal, CodeCodecPanic, bn.node.ID, "slot payload schema codec panicked")
				err.Slot = propIdx
				return nil, nil, false, err
			}
			err := nodeError(ErrProposal, ClassType, CodeInvalidSlot, bn.node.ID, "slot payload failed schema codec validation")
			err.Slot = propIdx
			return nil, nil, false, err
		}

		if st.prep.readOnlyRebuild {
			suppressed = true
			continue
		}

		var addOK bool
		st.totalSlots, addOK = checkedAddInt(st.totalSlots, 1)
		if !addOK {
			err := nodeError(ErrProposal, ClassLimit, CodeCeilingOverflow, bn.node.ID, "proposed slot count overflow")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		if st.totalSlots > st.limits.MaxProposedSlots {
			err := nodeError(ErrProposal, ClassLimit, CodeSlotLimit, bn.node.ID, "proposed slot count exceeds MaxProposedSlots")
			err.Slot = propIdx
			return nil, nil, false, err
		}

		st.totalSlotCost, addOK = checkedAddInt64(st.totalSlotCost, sp.Cost)
		if !addOK {
			err := nodeError(ErrProposal, ClassLimit, CodeCeilingOverflow, bn.node.ID, "summed slot cost overflow")
			err.Slot = propIdx
			return nil, nil, false, err
		}
		if st.totalSlotCost > st.limits.MaxSlotCost {
			err := nodeError(ErrProposal, ClassLimit, CodeSlotCostLimit, bn.node.ID, "summed slot cost exceeds MaxSlotCost")
			err.Slot = propIdx
			return nil, nil, false, err
		}

		ownedPayload := sp.Payload
		reqSlots = append(reqSlots, RequestedSlot{
			NodeID:     bn.node.ID,
			Name:       decl.Name,
			Capability: decl.Capability,
			Purpose:    decl.Purpose,
			Schema:     decl.Schema,
			Payload:    ownedPayload,
			Cost:       sp.Cost,
			Ceiling:    decl.Ceiling,
		})
		traceSlots = append(traceSlots, TraceSlot{
			Name:          decl.Name,
			Capability:    decl.Capability,
			Purpose:       decl.Purpose,
			Schema:        decl.Schema,
			PayloadDigest: ownedPayload.Digest(),
			Cost:          sp.Cost,
		})
	}

	return reqSlots, traceSlots, suppressed, nil
}

func (st *passState) addTransientBytes(nodeID string, n int) error {
	next, ok := checkedAddInt(st.transientBytes, n)
	if !ok {
		return nodeError(ErrProposal, ClassLimit, CodeCeilingOverflow, nodeID, "aggregate transient bytes overflow")
	}
	if next > st.limits.MaxTransientBytes {
		return nodeError(ErrProposal, ClassLimit, CodeTransientLimit, nodeID, "aggregate transient bytes exceed MaxTransientBytes")
	}
	st.transientBytes = next
	return nil
}

func (st *passState) recordOutcome(
	idx int,
	bn *boundNode,
	traceInputs []TraceInput,
	outcome Outcome,
	reason string,
	val DataValue,
	digest string,
	propagated bool,
	reqSlots []RequestedSlot,
	traceSlots []TraceSlot,
	suppressed bool,
) {
	st.results[idx] = nodeResult{
		set:     true,
		outcome: outcome,
		reason:  reason,
		value:   val,
		digest:  digest,
	}
	st.affected = append(st.affected, bn.node.ID)

	if bn.node.Kind == graph.KindView {
		support := make([]SourceSupport, len(bn.support))
		for k, sidx := range bn.support {
			src := st.prep.sources[sidx]
			sd := src.ContentDigest
			if src.Status != SourceValid {
				sd = ""
			}
			support[k] = SourceSupport{
				ID:            src.ID,
				Revision:      src.Revision,
				LineageDigest: src.LineageDigest,
				Status:        src.Status,
				ContentDigest: sd,
			}
		}
		st.views = append(st.views, ViewDelta{
			NodeID:         bn.node.ID,
			Schema:         bn.node.Output,
			Outcome:        outcome,
			Reason:         reason,
			Value:          val,
			ContentDigest:  digest,
			ProducerPolicy: bn.node.Policy,
			PlanDigest:     st.prep.planDigest,
			ProfileDigest:  st.prep.profileDigest,
			Support:        support,
		})
	} else {
		var slotNames []string
		if len(reqSlots) > 0 {
			slotNames = make([]string, len(reqSlots))
			for i, rs := range reqSlots {
				slotNames[i] = rs.Name
			}
			st.slots = append(st.slots, reqSlots...)
		}
		st.decisions = append(st.decisions, DecisionRecord{
			NodeID:         bn.node.ID,
			Schema:         bn.node.Output,
			Outcome:        outcome,
			Reason:         reason,
			Value:          val,
			ContentDigest:  digest,
			ProducerPolicy: bn.node.Policy,
			SlotNames:      slotNames,
		})
	}

	st.trace = append(st.trace, TraceEntry{
		NodeID:          bn.node.ID,
		Kind:            bn.node.Kind,
		Policy:          bn.node.Policy,
		Inputs:          traceInputs,
		Outcome:         outcome,
		Reason:          reason,
		OutputDigest:    digest,
		Propagated:      propagated,
		Slots:           traceSlots,
		SlotsSuppressed: suppressed,
	})
}

func invokeReducer(fn Reducer, inputs []NamedValue) (out ReducerOutput, panicked bool, err error) {
	completed := false
	defer func() {
		if r := recover(); r != nil || !completed {
			panicked = true
			out = ReducerOutput{}
			err = nil
		}
	}()
	out, err = fn(inputs)
	completed = true
	return out, false, err
}

func inputSliceMutated(orig, after []NamedValue) bool {
	if len(orig) != len(after) {
		return true
	}
	for i := range orig {
		if orig[i].port != after[i].port ||
			orig[i].value.schema != after[i].value.schema ||
			orig[i].value.IsSet() != after[i].value.IsSet() ||
			!slices.Equal(orig[i].value.bytes, after[i].value.bytes) {
			return true
		}
	}
	return false
}

func nodeError(cause error, class ErrorClass, code ErrorCode, nodeID, detail string) *Error {
	err := newKernelError(cause, class, code, detail)
	err.Node = nodeID
	return err
}
