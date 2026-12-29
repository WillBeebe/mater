package kernel

import (
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
)

// SourceStatus names the allowed observation states for an input source entry.
type SourceStatus string

const (
	SourceValid     SourceStatus = "valid"
	SourceMissing   SourceStatus = "missing"
	SourceExpired   SourceStatus = "expired"
	SourceRevoked   SourceStatus = "revoked"
	SourceContested SourceStatus = "contested"
)

// IsValid reports whether s is one of the canonical v1 source statuses.
func (s SourceStatus) IsValid() bool {
	switch s {
	case SourceValid, SourceMissing, SourceExpired, SourceRevoked, SourceContested:
		return true
	default:
		return false
	}
}

// SourceEntry captures one immutable source observation in an input vector.
// Unavailable statuses (missing, expired, revoked, contested) must carry no
// usable bytes (Bytes == nil) and an empty ContentDigest.
type SourceEntry struct {
	ID            string
	Revision      uint64
	LineageDigest string
	Schema        string
	Status        SourceStatus
	ContentDigest string
	Bytes         []byte
}

// SourceSupport records the exact source identity, lineage, revision, status,
// and content digest backing a CachedValue.
type SourceSupport struct {
	ID            string
	Revision      uint64
	LineageDigest string
	Status        SourceStatus
	ContentDigest string
}

// CachedValue holds a host-supplied cached computation result for a clean
// boundary parent view, pinned to node, schema, content digest, producer
// policy, plan/profile digests, and exact transitive source support.
type CachedValue struct {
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

// Input supplies the host-constructed snapshot evidence for one pure pass.
//
// In mater.Obligation scopes (non-rebuild):
//   - New obligation intake (FollowUp == false) requires RequestSource to name
//     the declared input node carrying the admitted request; that source must
//     be SourceValid with verified bytes, listed in Changed, actually changed
//     relative to PriorSources (when supplied), and TriggerBindingDigest must
//     be distinct from the request source's raw ContentDigest.
//   - Follow-up fact passes (FollowUp == true) require PriorSources to be
//     populated, RequestSource to be empty, and at least one actually changed
//     source.
//
// In mater.Projection scopes, FollowUp and RequestSource must be empty; zero
// changes with PriorSources runs an idle reconciliation pass (zero reducer
// calls).
type Input struct {
	Trigger              string
	TriggerBindingDigest string
	RequestSource        string
	FollowUp             bool
	Sources              []SourceEntry
	PriorSources         []SourceEntry
	Changed              []string
	CachedValues         []CachedValue
	ReadOnlyRebuild      bool
}

// Prepared is an immutable, verified snapshot bound to a single *Program and
// stamped with its deterministic guard Version.
type Prepared struct {
	program              *Program
	planDigest           string
	profileDigest        string
	trigger              string
	triggerBindingDigest string
	requestSource        string
	followUp             bool
	version              string
	readOnlyRebuild      bool
	changed              []string
	dirty                []string
	sources              []SourceEntry          // sorted by ID ascending, defensive Bytes copies
	sourceByID           map[string]int         // source ID -> index in sources
	cachedParents        map[string]CachedValue // validated clean boundary parents
	byteSize             int
}

// Prepare validates in against p's bound graph and profile, checks prior vs
// current source vectors, validates needed clean boundary parent caches (or
// requests a read-only rebuild on absent/stale parents), clones all caller
// slices, and derives the deterministic Guard.Version.
func (p *Program) Prepare(in Input) (Prepared, error) {
	if p == nil {
		return Prepared{}, newKernelError(ErrProgramMismatch, ClassSnapshot, CodeProgramMismatch, "nil program")
	}
	if strings.TrimSpace(in.Trigger) == "" {
		return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "trigger is required")
	}
	if strings.TrimSpace(in.TriggerBindingDigest) == "" {
		return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "trigger binding digest is required")
	}

	currSources, sourceByID, sourceBytesTotal, err := p.validateSourceVector(in.Sources, true)
	if err != nil {
		return Prepared{}, err
	}

	var priorSources []SourceEntry
	if len(in.PriorSources) > 0 {
		priorSources, _, _, err = p.validateSourceVector(in.PriorSources, false)
		if err != nil {
			return Prepared{}, err
		}
	}

	dirty, changedCopy, changedSet, err := p.resolveDirtySet(in)
	if err != nil {
		return Prepared{}, err
	}

	if in.FollowUp && in.ReadOnlyRebuild {
		return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "followup and readonly rebuild modes are mutually exclusive")
	}

	reqSource := strings.TrimSpace(in.RequestSource)
	scopeKind := p.profile.Scope().Kind

	if scopeKind == mater.Projection {
		if in.FollowUp {
			return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "projection scope cannot use obligation followup mode")
		}
		if reqSource != "" {
			return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "projection scope cannot bind an obligation request source")
		}
		if in.ReadOnlyRebuild {
			if len(priorSources) > 0 {
				if _, err := compareSourceVectors(priorSources, currSources, changedSet, false); err != nil {
					return Prepared{}, err
				}
			}
		} else if len(priorSources) == 0 {
			for _, id := range p.inputIDs {
				if _, seeded := changedSet[id]; !seeded {
					err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeIncompleteInitialSeed, "initial pass without prior source vector must seed all declared inputs")
					err.Source = id
					return Prepared{}, err
				}
			}
		} else {
			if _, err := compareSourceVectors(priorSources, currSources, changedSet, true); err != nil {
				return Prepared{}, err
			}
		}
	} else {
		// mater.Obligation scope: distinguish ReadOnlyRebuild, FollowUp, and new intake.
		switch {
		case in.ReadOnlyRebuild:
			if reqSource != "" {
				return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "readonly rebuild cannot bind an intake request source")
			}
			if len(priorSources) > 0 {
				if _, err := compareSourceVectors(priorSources, currSources, changedSet, false); err != nil {
					return Prepared{}, err
				}
			}
		case in.FollowUp:
			if reqSource != "" {
				return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "followup pass cannot bind an intake request source")
			}
			if len(priorSources) == 0 {
				return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingPriorSources, "obligation followup pass requires prior committed source vector")
			}
			actualChanges, err := compareSourceVectors(priorSources, currSources, changedSet, true)
			if err != nil {
				return Prepared{}, err
			}
			if actualChanges == 0 || len(dirty) == 0 {
				return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingChangedInput, "obligation followup pass requires at least one actually changed source")
			}
		default:
			// New obligation intake requires an explicit host-identified RequestSource that is
			// valid with verified bytes, changed/versioned, and bound via a host binding digest
			// distinct from the raw payload digest.
			if reqSource == "" {
				return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingRequestBinding, "obligation intake requires an explicit host-identified RequestSource")
			}
			reqIdx, ok := sourceByID[reqSource]
			if !ok {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingRequestBinding, "RequestSource does not name a declared input node")
				if isValidName(reqSource) {
					err.Source = reqSource
				}
				return Prepared{}, err
			}
			reqEntry := currSources[reqIdx]
			if reqEntry.Status != SourceValid {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingRequestBinding, "obligation intake RequestSource must be valid")
				err.Source = reqSource
				return Prepared{}, err
			}
			if reqEntry.Bytes == nil {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingSourceBytes, "valid obligation intake RequestSource is missing verified bytes")
				err.Source = reqSource
				return Prepared{}, err
			}
			if in.TriggerBindingDigest == reqEntry.ContentDigest {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeBindingDigestCollision, "TriggerBindingDigest must be a host binding digest distinct from raw payload ContentDigest")
				err.Source = reqSource
				return Prepared{}, err
			}
			if len(priorSources) == 0 {
				for _, id := range p.inputIDs {
					if _, seeded := changedSet[id]; !seeded {
						err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeIncompleteInitialSeed, "initial pass without prior source vector must seed all declared inputs")
						err.Source = id
						return Prepared{}, err
					}
				}
			} else {
				actualChanges, err := compareSourceVectors(priorSources, currSources, changedSet, true)
				if err != nil {
					return Prepared{}, err
				}
				if actualChanges == 0 || len(dirty) == 0 {
					return Prepared{}, newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingChangedInput, "new obligation intake requires at least one actually changed source")
				}
				priorReq := priorSources[reqIdx]
				reqChanged := reqEntry.LineageDigest != priorReq.LineageDigest ||
					reqEntry.Revision != priorReq.Revision ||
					reqEntry.Status != priorReq.Status ||
					reqEntry.ContentDigest != priorReq.ContentDigest
				if !reqChanged {
					err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingRequestBinding, "obligation intake RequestSource must be changed and versioned")
					err.Source = reqSource
					return Prepared{}, err
				}
			}
			if _, listed := changedSet[reqSource]; !listed {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingRequestBinding, "obligation intake RequestSource must be listed in Changed")
				err.Source = reqSource
				return Prepared{}, err
			}
		}
	}

	cachedIndex, err := p.indexCachedValues(in.CachedValues)
	if err != nil {
		return Prepared{}, err
	}

	dirtySet := make(map[string]struct{}, len(dirty))
	for _, id := range dirty {
		dirtySet[id] = struct{}{}
	}

	cachedParents := make(map[string]CachedValue)
	cachedBytesTotal := 0

	for _, id := range dirty {
		bn := &p.nodes[p.nodeIndex[id]]
		for _, port := range bn.node.Inputs {
			prodIdx := p.nodeIndex[port.From]
			prod := &p.nodes[prodIdx]
			if prod.node.Kind == graph.KindInput {
				src := currSources[sourceByID[prod.node.ID]]
				if src.Status == SourceValid && src.Bytes == nil {
					err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingSourceBytes, "valid source consumed by dirty node is missing verified bytes")
					err.Node = bn.node.ID
					err.Port = port.Name
					err.Source = src.ID
					return Prepared{}, err
				}
				continue
			}

			// Producer is a view node. If dirty in this pass, Decide evaluates it.
			if _, prodDirty := dirtySet[prod.node.ID]; prodDirty {
				continue
			}

			// Otherwise prod is a clean boundary parent that must match CachedValues exactly.
			if _, already := cachedParents[prod.node.ID]; already {
				continue
			}
			cv, ok := cachedIndex[prod.node.ID]
			if !ok {
				err := newKernelError(ErrRebuildRequired, ClassSnapshot, CodeRebuildRequired, "missing cached value for clean boundary parent")
				err.Node = prod.node.ID
				err.Port = port.Name
				return Prepared{}, err
			}
			validated, err := p.validateCachedParent(prod, cv, currSources, sourceByID)
			if err != nil {
				return Prepared{}, err
			}
			cachedParents[prod.node.ID] = validated
			var addOK bool
			cachedBytesTotal, addOK = checkedAddInt(cachedBytesTotal, validated.Value.Len())
			if !addOK {
				return Prepared{}, newKernelError(ErrInvalidInput, ClassLimit, CodeCeilingOverflow, "cached payload byte sum overflow")
			}
		}
	}

	totalBytes, ok := checkedAddInt(sourceBytesTotal, cachedBytesTotal)
	if !ok {
		return Prepared{}, newKernelError(ErrInvalidInput, ClassLimit, CodeCeilingOverflow, "prepared byte count overflow")
	}

	version := derivePreparedVersion(p.planDigest, p.profileDigest, in.TriggerBindingDigest, currSources)

	return Prepared{
		program:              p,
		planDigest:           p.planDigest,
		profileDigest:        p.profileDigest,
		trigger:              in.Trigger,
		triggerBindingDigest: in.TriggerBindingDigest,
		requestSource:        reqSource,
		followUp:             in.FollowUp,
		version:              version,
		readOnlyRebuild:      in.ReadOnlyRebuild,
		changed:              changedCopy,
		dirty:                dirty,
		sources:              currSources,
		sourceByID:           sourceByID,
		cachedParents:        cachedParents,
		byteSize:             totalBytes,
	}, nil
}

func (p *Program) validateSourceVector(entries []SourceEntry, checkCodec bool) ([]SourceEntry, map[string]int, int, error) {
	if len(entries) != len(p.inputIDs) {
		return nil, nil, 0, newKernelError(ErrInvalidInput, ClassSnapshot, CodeMissingSource, "source vector count does not match declared input nodes")
	}

	out := make([]SourceEntry, len(p.inputIDs))
	seen := make([]bool, len(p.inputIDs))
	byID := make(map[string]int, len(p.inputIDs))
	maxPayload := p.profile.PassLimits().MaxPayloadBytes
	totalBytes := 0

	for _, e := range entries {
		idx, ok := p.inputIndex[e.ID]
		if !ok {
			err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "source entry does not match a declared input node")
			if isValidName(e.ID) {
				err.Source = e.ID
			}
			return nil, nil, 0, err
		}
		if seen[idx] {
			err := newKernelError(ErrInvalidInput, ClassName, CodeInvalidInput, "duplicate source entry")
			err.Source = e.ID
			return nil, nil, 0, err
		}
		seen[idx] = true

		if e.Revision == 0 {
			err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidRevision, "source revision must be nonzero")
			err.Source = e.ID
			return nil, nil, 0, err
		}
		if strings.TrimSpace(e.LineageDigest) == "" {
			err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "source lineage digest is required")
			err.Source = e.ID
			return nil, nil, 0, err
		}
		inputNode := p.nodes[p.nodeIndex[e.ID]].node
		if e.Schema != inputNode.Output {
			err := newKernelError(ErrInvalidInput, ClassType, CodeDisallowedSchema, "source schema does not match input node schema")
			err.Node = e.ID
			err.Source = e.ID
			return nil, nil, 0, err
		}
		if !e.Status.IsValid() {
			err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "invalid source status")
			err.Source = e.ID
			return nil, nil, 0, err
		}

		var clonedBytes []byte
		if e.Status == SourceValid {
			if !isValidPolicy(e.ContentDigest) {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeDigestMismatch, "valid source must carry a 64-hex SHA-256 content digest")
				err.Source = e.ID
				return nil, nil, 0, err
			}
			if e.Bytes != nil {
				if len(e.Bytes) > maxPayload {
					err := newKernelError(ErrInvalidInput, ClassLimit, CodeCeilingExceeded, "source payload exceeds profile MaxPayloadBytes")
					err.Source = e.ID
					return nil, nil, 0, err
				}
				if ContentDigest(e.Bytes) != e.ContentDigest {
					err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeDigestMismatch, "source bytes do not match content digest")
					err.Source = e.ID
					return nil, nil, 0, err
				}
				if checkCodec {
					if err := p.profile.validateSchemaBytes(e.Schema, e.Bytes); err != nil {
						if errors.Is(err, errCodecPanicked) {
							ke := newKernelError(ErrInvalidInput, ClassSnapshot, CodeCodecPanic, "source schema codec panicked")
							ke.Source = e.ID
							return nil, nil, 0, ke
						}
						ke := newKernelError(ErrInvalidInput, ClassType, CodeDisallowedSchema, "source payload failed schema codec validation")
						ke.Source = e.ID
						return nil, nil, 0, ke
					}
				}
				clonedBytes = slices.Clone(e.Bytes)
				var addOK bool
				totalBytes, addOK = checkedAddInt(totalBytes, len(clonedBytes))
				if !addOK {
					return nil, nil, 0, newKernelError(ErrInvalidInput, ClassLimit, CodeCeilingOverflow, "source byte sum overflow")
				}
			}
		} else {
			if e.Bytes != nil {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "unavailable source must carry nil bytes")
				err.Source = e.ID
				return nil, nil, 0, err
			}
			if e.ContentDigest != "" {
				err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "unavailable source must carry empty content digest")
				err.Source = e.ID
				return nil, nil, 0, err
			}
		}

		out[idx] = SourceEntry{
			ID:            e.ID,
			Revision:      e.Revision,
			LineageDigest: e.LineageDigest,
			Schema:        e.Schema,
			Status:        e.Status,
			ContentDigest: e.ContentDigest,
			Bytes:         clonedBytes,
		}
		byID[e.ID] = idx
	}

	return out, byID, totalBytes, nil
}

func (p *Program) resolveDirtySet(in Input) ([]string, []string, map[string]struct{}, error) {
	changedSet := make(map[string]struct{}, len(in.Changed))
	changedCopy := make([]string, 0, len(in.Changed))
	for _, id := range in.Changed {
		if _, ok := changedSet[id]; !ok {
			changedSet[id] = struct{}{}
			changedCopy = append(changedCopy, id)
		}
	}

	affected, err := p.plan.Affected(in.Changed)
	if err != nil {
		return nil, nil, nil, newKernelError(errors.Join(ErrInvalidInput, err), ClassSnapshot, CodeInvalidInput, "invalid changed source seed")
	}

	if !in.ReadOnlyRebuild {
		slices.Sort(changedCopy)
		return affected, changedCopy, changedSet, nil
	}

	// Read-only rebuild evaluates all computation nodes in plan order without relying
	// on cached boundary parents and with effects suppressed in Decide.
	dirty := make([]string, 0, len(p.orderIndices))
	for _, idx := range p.orderIndices {
		if p.nodes[idx].node.Kind != graph.KindInput {
			dirty = append(dirty, p.nodes[idx].node.ID)
		}
	}
	slices.Sort(changedCopy)
	return dirty, changedCopy, changedSet, nil
}

func compareSourceVectors(prior, curr []SourceEntry, changedSet map[string]struct{}, strictChanged bool) (int, error) {
	actualChanges := 0
	for i := range curr {
		pr := prior[i]
		cu := curr[i]
		if cu.LineageDigest == pr.LineageDigest {
			if cu.Revision < pr.Revision {
				err := newKernelError(ErrSourceConflict, ClassSnapshot, CodeRevisionRollback, "source revision decreased within stable lineage")
				err.Source = cu.ID
				return 0, err
			}
			if cu.Revision == pr.Revision && (cu.Status != pr.Status || cu.ContentDigest != pr.ContentDigest || cu.Schema != pr.Schema) {
				err := newKernelError(ErrSourceConflict, ClassSnapshot, CodeSameRevisionMutated, "source content or status changed without advancing revision")
				err.Source = cu.ID
				return 0, err
			}
		}
		changed := cu.LineageDigest != pr.LineageDigest ||
			cu.Revision != pr.Revision ||
			cu.Status != pr.Status ||
			cu.ContentDigest != pr.ContentDigest
		_, listed := changedSet[cu.ID]
		if changed {
			actualChanges++
			if strictChanged && !listed {
				err := newKernelError(ErrSourceConflict, ClassSnapshot, CodeOmittedChange, "changed source omitted from Changed list")
				err.Source = cu.ID
				return 0, err
			}
		} else if strictChanged && listed {
			err := newKernelError(ErrSourceConflict, ClassSnapshot, CodeSpuriousChange, "unchanged source listed in Changed list")
			err.Source = cu.ID
			return 0, err
		}
	}
	return actualChanges, nil
}

func (p *Program) indexCachedValues(entries []CachedValue) (map[string]CachedValue, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	out := make(map[string]CachedValue, len(entries))
	for _, cv := range entries {
		idx, ok := p.nodeIndex[cv.NodeID]
		if !ok || p.nodes[idx].node.Kind != graph.KindView {
			err := newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "cached value must target a declared view node")
			if isValidName(cv.NodeID) {
				err.Node = cv.NodeID
			}
			return nil, err
		}
		if _, dup := out[cv.NodeID]; dup {
			err := newKernelError(ErrInvalidInput, ClassName, CodeInvalidInput, "duplicate cached value for view node")
			err.Node = cv.NodeID
			return nil, err
		}
		out[cv.NodeID] = cv
	}
	return out, nil
}

func (p *Program) validateCachedParent(prod *boundNode, cv CachedValue, currSources []SourceEntry, sourceByID map[string]int) (CachedValue, error) {
	rebuildErr := func(detail string) error {
		err := newKernelError(ErrRebuildRequired, ClassSnapshot, CodeRebuildRequired, detail)
		err.Node = prod.node.ID
		return err
	}

	if cv.NodeID != prod.node.ID ||
		cv.Schema != prod.node.Output ||
		cv.ProducerPolicy != prod.node.Policy ||
		cv.PlanDigest != p.planDigest ||
		cv.ProfileDigest != p.profileDigest {
		return CachedValue{}, rebuildErr("cached parent binding mismatch")
	}

	if !cv.Outcome.IsValid() {
		return CachedValue{}, rebuildErr("cached parent outcome is invalid")
	}
	if !isValidName(cv.Reason) {
		return CachedValue{}, rebuildErr("cached parent reason code is invalid")
	}

	if len(cv.Support) != len(prod.support) {
		return CachedValue{}, rebuildErr("cached parent support count mismatch")
	}
	supByID := make(map[string]SourceSupport, len(cv.Support))
	for _, s := range cv.Support {
		if _, dup := supByID[s.ID]; dup {
			return CachedValue{}, rebuildErr("cached parent has duplicate source support")
		}
		supByID[s.ID] = s
	}

	clonedSupport := make([]SourceSupport, len(prod.support))
	hasUnavailable := false
	for i, sidx := range prod.support {
		id := p.inputIDs[sidx]
		curr := currSources[sourceByID[id]]
		got, ok := supByID[id]
		if !ok {
			return CachedValue{}, rebuildErr("cached parent missing transitive source support")
		}
		expectedDigest := curr.ContentDigest
		if curr.Status != SourceValid {
			expectedDigest = ""
			hasUnavailable = true
		}
		if got.Revision != curr.Revision ||
			got.LineageDigest != curr.LineageDigest ||
			got.Status != curr.Status ||
			got.ContentDigest != expectedDigest {
			return CachedValue{}, rebuildErr("cached parent transitive source support stale or mismatched")
		}
		clonedSupport[i] = got
	}

	var clonedVal DataValue
	if cv.Outcome == OutcomeValue {
		if hasUnavailable {
			return CachedValue{}, rebuildErr("cached value parent cannot have unavailable transitive source support")
		}
		if !cv.Value.IsSet() || cv.Value.Schema() != prod.node.Output {
			return CachedValue{}, rebuildErr("cached parent value unset or wrong schema")
		}
		if cv.Value.Len() > p.profile.PassLimits().MaxPayloadBytes {
			return CachedValue{}, rebuildErr("cached parent value exceeds MaxPayloadBytes")
		}
		if !isValidPolicy(cv.ContentDigest) || cv.Value.Digest() != cv.ContentDigest {
			return CachedValue{}, rebuildErr("cached parent digest mismatch")
		}
		if err := p.profile.validateSchemaBytes(cv.Schema, cv.Value.bytes); err != nil {
			return CachedValue{}, rebuildErr("cached parent failed codec validation")
		}
		clonedVal = cv.Value
	} else {
		if cv.ContentDigest != "" || cv.Value.IsSet() || cv.Value.Schema() != "" {
			return CachedValue{}, rebuildErr("cached non-value parent malformed")
		}
	}

	return CachedValue{
		NodeID:         cv.NodeID,
		Schema:         cv.Schema,
		Outcome:        cv.Outcome,
		Reason:         cv.Reason,
		Value:          clonedVal,
		ContentDigest:  cv.ContentDigest,
		ProducerPolicy: cv.ProducerPolicy,
		PlanDigest:     cv.PlanDigest,
		ProfileDigest:  cv.ProfileDigest,
		Support:        clonedSupport,
	}, nil
}

func derivePreparedVersion(planDigest, profileDigest, triggerBindingDigest string, sortedSources []SourceEntry) string {
	fields := make([]string, 0, 3+5*len(sortedSources))
	fields = append(fields, planDigest, profileDigest, triggerBindingDigest)
	for _, src := range sortedSources {
		digest := src.ContentDigest
		if src.Status != SourceValid {
			digest = ""
		}
		fields = append(fields,
			src.ID,
			src.LineageDigest,
			strconv.FormatUint(src.Revision, 10),
			string(src.Status),
			digest,
		)
	}
	return mater.TupleDigest("mater.graph.guard/v1", fields...)
}

// Version returns the canonical deterministic version digest for Guard.Version,
// or "" if p is a zero-value Prepared.
func (p Prepared) Version() string { return p.version }

// IsZero reports whether p is uninitialized.
func (p Prepared) IsZero() bool { return p.program == nil || p.version == "" }

// Trigger returns the logical trigger identifier bound in p.
func (p Prepared) Trigger() string { return p.trigger }

// TriggerBindingDigest returns the original validated request binding digest
// (or host-pinned equivalent for projections) bound in p.
func (p Prepared) TriggerBindingDigest() string { return p.triggerBindingDigest }

// PlanDigest returns the bound graph plan SHA-256 digest.
func (p Prepared) PlanDigest() string { return p.planDigest }

// ProfileDigest returns the bound host-approved profile SHA-256 digest.
func (p Prepared) ProfileDigest() string { return p.profileDigest }

// IsReadOnlyRebuild reports whether p was prepared for a read-only rebuild
// with effects suppressed.
func (p Prepared) IsReadOnlyRebuild() bool { return p.readOnlyRebuild }

// RequestSource returns the host-identified intake request source ID (or ""
// for follow-up, projection, or read-only rebuild passes).
func (p Prepared) RequestSource() string { return p.requestSource }

// IsFollowUp reports whether p was prepared as an obligation follow-up pass.
func (p Prepared) IsFollowUp() bool { return p.followUp }

// Changed returns a caller-owned sorted copy of the changed input IDs.
func (p Prepared) Changed() []string { return slices.Clone(p.changed) }

// Dirty returns a caller-owned copy of the reachable computation node IDs in
// canonical plan Order().
func (p Prepared) Dirty() []string { return slices.Clone(p.dirty) }

// Sources returns a caller-owned deep copy of the immutable source vector
// ordered by ascending input ID.
func (p Prepared) Sources() []SourceEntry {
	out := make([]SourceEntry, len(p.sources))
	for i, s := range p.sources {
		s.Bytes = slices.Clone(s.Bytes)
		out[i] = s
	}
	return out
}

// Source returns a caller-owned deep copy of the SourceEntry for id.
func (p Prepared) Source(id string) (SourceEntry, bool) {
	idx, ok := p.sourceByID[id]
	if !ok {
		return SourceEntry{}, false
	}
	s := p.sources[idx]
	s.Bytes = slices.Clone(s.Bytes)
	return s, true
}

// CachedParent returns a caller-owned deep copy of the validated clean boundary
// parent CachedValue for nodeID.
func (p Prepared) CachedParent(nodeID string) (CachedValue, bool) {
	cv, ok := p.cachedParents[nodeID]
	if !ok {
		return CachedValue{}, false
	}
	cv.Support = slices.Clone(cv.Support)
	return cv, true
}

// ValidateCachedView checks a host-held view against this snapshot, including
// views outside the current dirty set. It uses the same binding, codec and
// transitive support checks as Prepare without running any reducers.
//
// Supply the expected view ID independently of the cache entry. A stale or
// absent entry returns ErrRebuildRequired. A current denial or abstention is
// a valid record, so require OutcomeValue before using the value.
//
// The host must authenticate the record and obtain a fresh snapshot at the
// read boundary. Validation neither proves provenance nor replaces the
// complete guard check at commit.
func (p Prepared) ValidateCachedView(nodeID string, cached CachedValue) error {
	if err := p.program.validatePrepared(p); err != nil {
		return err
	}
	idx, ok := p.program.nodeIndex[nodeID]
	if !ok || p.program.nodes[idx].node.Kind != graph.KindView {
		return newKernelError(ErrInvalidInput, ClassSnapshot, CodeInvalidInput, "expected a declared view node")
	}
	_, err := p.program.validateCachedParent(&p.program.nodes[idx], cached, p.sources, p.sourceByID)
	return err
}

// ByteSize returns the sum of verified payload byte lengths retained in p.
func (p Prepared) ByteSize() int { return p.byteSize }
