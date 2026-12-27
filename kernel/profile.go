package kernel

import (
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/mater"
	"github.com/WillBeebe/mater/graph"
)

var (
	// ErrInvalidProfile indicates an invalid or unverified Profile or ProfileSpec.
	ErrInvalidProfile = errors.New("kernel: invalid profile")
	// ErrBinding indicates an invalid, missing, duplicate, or mismatched reducer binding.
	ErrBinding = errors.New("kernel: invalid reducer binding")
	// ErrInvalidInput indicates a malformed snapshot Input or SourceEntry.
	ErrInvalidInput = errors.New("kernel: invalid prepared input")
	// ErrSourceConflict indicates a source lineage conflict, revision rollback, or omitted change.
	ErrSourceConflict = errors.New("kernel: source vector conflict")
	// ErrRebuildRequired indicates a missing, stale, or mismatched clean boundary parent
	// requiring a read-only rebuild with effects suppressed.
	ErrRebuildRequired = errors.New("kernel: read-only rebuild required")
	// ErrProgramMismatch indicates a zero-value Prepared or one originating from a different Program.
	ErrProgramMismatch = errors.New("kernel: prepared snapshot does not belong to program")
	// ErrReducer indicates a reducer returned an error, panicked, mutated its input slice,
	// or returned malformed output.
	ErrReducer = errors.New("kernel: reducer contract failure")
	// ErrProposal indicates a candidate proposal violated slot rules or pass ceilings.
	ErrProposal = errors.New("kernel: invalid proposal")
)

// ErrorClass identifies the validation phase in CONTRACT.md §1.4 order.
type ErrorClass string

const (
	ClassLimit    ErrorClass = "limit"
	ClassName     ErrorClass = "name"
	ClassType     ErrorClass = "type"
	ClassBinding  ErrorClass = "binding"
	ClassSnapshot ErrorClass = "snapshot"
	ClassReducer  ErrorClass = "reducer"
	ClassProposal ErrorClass = "proposal"
)

// ErrorCode is a stable machine-readable diagnostic code returned in *Error.
type ErrorCode string

const (
	CodeInvalidProfile         ErrorCode = "invalid_profile"
	CodeProfileDigest          ErrorCode = "profile_digest_mismatch"
	CodeInvalidPlan            ErrorCode = "invalid_plan"
	CodeProjectionSlots        ErrorCode = "projection_slots_forbidden"
	CodeCeilingExceeded        ErrorCode = "ceiling_exceeded"
	CodeCeilingOverflow        ErrorCode = "ceiling_overflow"
	CodeInvalidBinding         ErrorCode = "invalid_binding"
	CodeMissingBinding         ErrorCode = "missing_binding"
	CodeDuplicateBinding       ErrorCode = "duplicate_binding"
	CodeSignatureMismatch      ErrorCode = "signature_mismatch"
	CodeDisallowedRight        ErrorCode = "disallowed_right"
	CodeDisallowedPurpose      ErrorCode = "disallowed_purpose"
	CodeDisallowedSchema       ErrorCode = "disallowed_schema"
	CodeDisallowedPolicy       ErrorCode = "disallowed_policy"
	CodeInvalidInput           ErrorCode = "invalid_input"
	CodeMissingSource          ErrorCode = "missing_source"
	CodeMissingSourceBytes     ErrorCode = "missing_source_bytes"
	CodeDigestMismatch         ErrorCode = "digest_mismatch"
	CodeInvalidRevision        ErrorCode = "invalid_revision"
	CodeRevisionRollback       ErrorCode = "revision_rollback"
	CodeSameRevisionMutated    ErrorCode = "same_revision_conflict"
	CodeOmittedChange          ErrorCode = "omitted_changed_source"
	CodeSpuriousChange         ErrorCode = "spurious_changed_source"
	CodeIncompleteInitialSeed  ErrorCode = "incomplete_initial_seed"
	CodeMissingChangedInput    ErrorCode = "missing_changed_input"
	CodeMissingRequestBinding  ErrorCode = "missing_request_binding"
	CodeMissingPriorSources    ErrorCode = "missing_prior_sources"
	CodeBindingDigestCollision ErrorCode = "binding_digest_collision"
	CodeCodecPanic             ErrorCode = "codec_panic"
	CodeRebuildRequired        ErrorCode = "rebuild_required"
	CodeProgramMismatch        ErrorCode = "program_mismatch"
	CodeReducerError           ErrorCode = "reducer_error"
	CodeReducerPanic           ErrorCode = "reducer_panic"
	CodeInputAliased           ErrorCode = "input_slice_aliased"
	CodeInvalidOutcome         ErrorCode = "invalid_outcome"
	CodeInvalidReason          ErrorCode = "invalid_reason"
	CodeInvalidValue           ErrorCode = "invalid_value"
	CodeInvalidSlot            ErrorCode = "invalid_slot"
	CodeDuplicateSlot          ErrorCode = "duplicate_slot"
	CodeSlotOrder              ErrorCode = "slot_order_invalid"
	CodeSlotCostInvalid        ErrorCode = "slot_cost_invalid"
	CodeSlotForbidden          ErrorCode = "slot_forbidden"
	CodeEvaluationLimit        ErrorCode = "evaluation_limit_exceeded"
	CodeTransientLimit         ErrorCode = "transient_bytes_exceeded"
	CodeTraceLimit             ErrorCode = "trace_limit_exceeded"
	CodeSlotLimit              ErrorCode = "slot_limit_exceeded"
	CodeSlotCostLimit          ErrorCode = "slot_cost_limit_exceeded"
)

// Error is a typed, payload-free diagnostic returned by kernel validation and
// preparation boundaries. It never embeds raw source bytes or secret material.
type Error struct {
	Class  ErrorClass
	Code   ErrorCode
	Node   string
	Port   string
	Slot   int
	Source string
	Detail string
	cause  error
}

// Error formats a stable, payload-free diagnostic string.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	var b strings.Builder
	b.WriteString("kernel: ")
	if e.Class != "" {
		b.WriteString(string(e.Class))
		b.WriteByte('/')
	}
	b.WriteString(string(e.Code))
	if e.Node != "" {
		b.WriteString(" node=")
		b.WriteString(e.Node)
	}
	if e.Port != "" {
		b.WriteString(" port=")
		b.WriteString(e.Port)
	}
	if e.Slot >= 0 {
		fmt.Fprintf(&b, " slot=%d", e.Slot)
	}
	if e.Source != "" {
		b.WriteString(" source=")
		b.WriteString(e.Source)
	}
	if e.Detail != "" {
		b.WriteString(": ")
		b.WriteString(e.Detail)
	}
	return b.String()
}

// Unwrap returns the sentinel category error associated with e.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func newKernelError(cause error, class ErrorClass, code ErrorCode, detail string) *Error {
	return &Error{
		Class:  class,
		Code:   code,
		Slot:   -1,
		Detail: detail,
		cause:  cause,
	}
}

// PassLimits bounds a single pure kernel evaluation pass with finite ceilings.
type PassLimits struct {
	MaxEvaluations    int
	MaxPayloadBytes   int
	MaxTransientBytes int
	MaxTraceEntries   int
	MaxProposedSlots  int
	MaxSlotCost       int64
}

// CodecSpec describes an allowed schema codec and optional canonical byte validator.
type CodecSpec struct {
	Schema   string
	Version  string
	Digest   string
	Validate func([]byte) error
}

// PolicyApproval binds a named reducer to an approved 64-hex policy pin and
// optional host-reviewed implementation digest.
type PolicyApproval struct {
	Reducer              string
	Policy               string
	ImplementationDigest string
}

// CapabilityPurpose pairs an authorized slot capability with an authorized slot
// purpose. When ProfileSpec.AllowedSlotPairs is non-nil, Bind enforces explicit
// (Capability, Purpose) pair authorization rather than the Cartesian product of
// AllowedRights and AllowedPurposes: an explicitly empty non-nil slice denies
// all slots (clearing an explicit allowlist cannot silently widen permissions),
// whereas nil preserves legacy AllowedRights + AllowedPurposes semantics and
// exact legacy ProfileDigest compatibility.
type CapabilityPurpose struct {
	Capability string
	Purpose    string
}

// ProfileSpec specifies host-approved inputs to construct an immutable Profile.
// If ProfileDigest is non-empty, NewProfile verifies it equals the canonical
// digest recomputed from the remaining host-approved fields.
type ProfileSpec struct {
	Manifest         mater.ProfileManifest
	ProfileDigest    string
	GraphLimits      graph.Limits
	PassLimits       PassLimits
	CostUnit         string
	Codecs           []CodecSpec
	AllowedPurposes  []string
	AllowedSlotPairs []CapabilityPurpose
	ApprovedPolicies []PolicyApproval
}

// Profile is an immutable, validated execution profile with a verified
// host-approved ProfileDigest. Zero-value Profiles fail closed.
type Profile struct {
	valid             bool
	manifest          mater.ProfileManifest
	digest            string
	graphLimits       graph.Limits
	passLimits        PassLimits
	costUnit          string
	codecs            []CodecSpec
	codecBySchema     map[string]CodecSpec
	allowedRights     map[string]struct{}
	allowedPurposes   []string
	purposeSet        map[string]struct{}
	hasSlotPairPolicy bool
	allowedSlotPairs  []CapabilityPurpose
	slotPairSet       map[CapabilityPurpose]struct{}
	permittedOutputs  map[string]struct{}
	approvedPolicies  []PolicyApproval
	policyByReducer   map[string]PolicyApproval
}

// ComputeProfileDigest validates spec and returns its deterministic canonical
// SHA-256 hex digest computed strictly from host-approved fields (ignoring
// spec.ProfileDigest).
func ComputeProfileDigest(spec ProfileSpec) (string, error) {
	norm, err := normalizeProfileSpec(spec)
	if err != nil {
		return "", err
	}
	return norm.digest, nil
}

// NewProfile validates spec with mater.ValidateManifest and explicit bounds
// checks, verifies or recomputes the canonical ProfileDigest, and returns an
// immutable Profile isolated from caller slice mutations.
func NewProfile(spec ProfileSpec) (Profile, error) {
	norm, err := normalizeProfileSpec(spec)
	if err != nil {
		return Profile{}, err
	}
	if spec.ProfileDigest != "" && spec.ProfileDigest != norm.digest {
		return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeProfileDigest, "supplied profile digest does not match host-approved profile")
	}
	return norm, nil
}

func normalizeProfileSpec(spec ProfileSpec) (Profile, error) {
	if err := mater.ValidateManifest(spec.Manifest); err != nil {
		return Profile{}, newKernelError(errors.Join(ErrInvalidProfile, err), ClassBinding, CodeInvalidProfile, "manifest validation failed")
	}
	if err := validateGraphLimits(spec.GraphLimits); err != nil {
		return Profile{}, err
	}
	if err := validatePassLimits(spec.Manifest.Scope.Kind, spec.PassLimits); err != nil {
		return Profile{}, err
	}
	if spec.CostUnit == "" || strings.TrimSpace(spec.CostUnit) != spec.CostUnit {
		return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeInvalidProfile, "cost unit must be non-empty without surrounding whitespace")
	}
	if len(spec.Codecs) == 0 {
		return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeInvalidProfile, "at least one schema codec is required")
	}

	codecs := make([]CodecSpec, len(spec.Codecs))
	codecBySchema := make(map[string]CodecSpec, len(spec.Codecs))
	for i, c := range spec.Codecs {
		if !isValidName(c.Schema) {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "invalid codec schema name")
		}
		if _, dup := codecBySchema[c.Schema]; dup {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "duplicate schema codec")
		}
		if strings.TrimSpace(c.Version) != c.Version || strings.TrimSpace(c.Digest) != c.Digest {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeInvalidProfile, "codec version and digest cannot have surrounding whitespace")
		}
		codecs[i] = c
		codecBySchema[c.Schema] = c
	}
	slices.SortFunc(codecs, func(a, b CodecSpec) int {
		return strings.Compare(a.Schema, b.Schema)
	})

	purposeSet := make(map[string]struct{}, len(spec.AllowedPurposes))
	allowedPurposes := make([]string, 0, len(spec.AllowedPurposes))
	for _, p := range spec.AllowedPurposes {
		if !isValidName(p) {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "invalid allowed slot purpose")
		}
		if _, dup := purposeSet[p]; !dup {
			purposeSet[p] = struct{}{}
			allowedPurposes = append(allowedPurposes, p)
		}
	}
	slices.Sort(allowedPurposes)

	policyByReducer := make(map[string]PolicyApproval, len(spec.ApprovedPolicies))
	approvedPolicies := make([]PolicyApproval, len(spec.ApprovedPolicies))
	for i, ap := range spec.ApprovedPolicies {
		if !isValidName(ap.Reducer) {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "invalid approved policy reducer name")
		}
		if !isValidPolicy(ap.Policy) {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "approved policy pin must be 64 lowercase hex characters")
		}
		if strings.TrimSpace(ap.ImplementationDigest) != ap.ImplementationDigest {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeInvalidProfile, "approved implementation digest cannot have surrounding whitespace")
		}
		if _, dup := policyByReducer[ap.Reducer]; dup {
			return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "duplicate approved policy reducer")
		}
		policyByReducer[ap.Reducer] = ap
		approvedPolicies[i] = ap
	}
	slices.SortFunc(approvedPolicies, func(a, b PolicyApproval) int {
		return strings.Compare(a.Reducer, b.Reducer)
	})

	manifest := cloneManifest(spec.Manifest)
	allowedRights := make(map[string]struct{}, len(manifest.AllowedRights))
	for _, r := range manifest.AllowedRights {
		allowedRights[strings.TrimSpace(r)] = struct{}{}
	}

	hasSlotPairPolicy := spec.AllowedSlotPairs != nil
	hasExplicitPurposes := spec.AllowedPurposes != nil
	var allowedSlotPairs []CapabilityPurpose
	var slotPairSet map[CapabilityPurpose]struct{}
	if hasSlotPairPolicy {
		slotPairSet = make(map[CapabilityPurpose]struct{}, len(spec.AllowedSlotPairs))
		allowedSlotPairs = make([]CapabilityPurpose, 0, len(spec.AllowedSlotPairs))
		for _, pair := range spec.AllowedSlotPairs {
			if !isValidName(pair.Capability) || !isValidName(pair.Purpose) {
				return Profile{}, newKernelError(ErrInvalidProfile, ClassName, CodeInvalidProfile, "invalid capability or purpose in allowed slot pair")
			}
			if _, ok := allowedRights[pair.Capability]; !ok {
				return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeDisallowedRight, "allowed slot pair capability is not permitted by manifest AllowedRights")
			}
			if hasExplicitPurposes {
				if _, ok := purposeSet[pair.Purpose]; !ok {
					return Profile{}, newKernelError(ErrInvalidProfile, ClassBinding, CodeDisallowedPurpose, "allowed slot pair purpose is not in profile AllowedPurposes")
				}
			}
			if _, dup := slotPairSet[pair]; !dup {
				slotPairSet[pair] = struct{}{}
				allowedSlotPairs = append(allowedSlotPairs, pair)
			}
		}
		slices.SortFunc(allowedSlotPairs, func(a, b CapabilityPurpose) int {
			if c := strings.Compare(a.Capability, b.Capability); c != 0 {
				return c
			}
			return strings.Compare(a.Purpose, b.Purpose)
		})
	}

	permittedOutputs := make(map[string]struct{})
	if len(manifest.PermittedOutputs) > 0 {
		for _, o := range manifest.PermittedOutputs {
			permittedOutputs[strings.TrimSpace(o)] = struct{}{}
		}
	} else if out := strings.TrimSpace(manifest.OutputSchema); out != "" {
		permittedOutputs[out] = struct{}{}
	}

	digest := computeCanonicalProfileDigest(manifest, spec.GraphLimits, spec.PassLimits, spec.CostUnit, codecs, allowedPurposes, hasSlotPairPolicy, allowedSlotPairs, approvedPolicies)

	return Profile{
		valid:             true,
		manifest:          manifest,
		digest:            digest,
		graphLimits:       spec.GraphLimits,
		passLimits:        spec.PassLimits,
		costUnit:          spec.CostUnit,
		codecs:            codecs,
		codecBySchema:     codecBySchema,
		allowedRights:     allowedRights,
		allowedPurposes:   allowedPurposes,
		purposeSet:        purposeSet,
		hasSlotPairPolicy: hasSlotPairPolicy,
		allowedSlotPairs:  allowedSlotPairs,
		slotPairSet:       slotPairSet,
		permittedOutputs:  permittedOutputs,
		approvedPolicies:  approvedPolicies,
		policyByReducer:   policyByReducer,
	}, nil
}

func validateGraphLimits(l graph.Limits) error {
	if l.MaxSpecBytes <= 0 || l.MaxNodes <= 0 || l.MaxEdges <= 0 || l.MaxFanOut <= 0 || l.MaxSlots <= 0 {
		return newKernelError(ErrInvalidProfile, ClassLimit, CodeInvalidProfile, "all graph limits fields must be positive")
	}
	return nil
}

func validatePassLimits(kind mater.Kind, l PassLimits) error {
	if l.MaxEvaluations <= 0 || l.MaxPayloadBytes <= 0 || l.MaxTransientBytes <= 0 || l.MaxTraceEntries <= 0 {
		return newKernelError(ErrInvalidProfile, ClassLimit, CodeInvalidProfile, "pass evaluation, payload, transient, and trace ceilings must be positive")
	}
	if l.MaxTransientBytes < l.MaxPayloadBytes {
		return newKernelError(ErrInvalidProfile, ClassLimit, CodeInvalidProfile, "MaxTransientBytes must be at least MaxPayloadBytes")
	}
	if l.MaxProposedSlots < 0 || l.MaxSlotCost < 0 {
		return newKernelError(ErrInvalidProfile, ClassLimit, CodeInvalidProfile, "slot ceilings cannot be negative")
	}
	if kind == mater.Obligation && l.MaxProposedSlots > 0 && l.MaxSlotCost <= 0 {
		return newKernelError(ErrInvalidProfile, ClassLimit, CodeInvalidProfile, "MaxSlotCost must be positive when MaxProposedSlots is positive")
	}
	return nil
}

func computeCanonicalProfileDigest(
	m mater.ProfileManifest,
	gl graph.Limits,
	pl PassLimits,
	costUnit string,
	sortedCodecs []CodecSpec,
	sortedPurposes []string,
	hasSlotPairPolicy bool,
	sortedSlotPairs []CapabilityPurpose,
	sortedPolicies []PolicyApproval,
) string {
	ev := canonicalSortedStrings(m.PermittedEvidence)
	outs := canonicalSortedStrings(m.PermittedOutputs)
	rights := canonicalSortedStrings(m.AllowedRights)

	specs := slices.Clone(m.Specialists)
	slices.SortFunc(specs, func(a, b mater.SpecialistSpec) int {
		return strings.Compare(strings.TrimSpace(a.Name), strings.TrimSpace(b.Name))
	})
	specFields := make([]string, 0, len(specs)*5)
	for _, s := range specs {
		specFields = append(specFields,
			strings.TrimSpace(s.Name),
			strings.TrimSpace(s.Version),
			strings.TrimSpace(s.Purpose),
			strings.TrimSpace(s.OutputSchema),
			strconv.FormatInt(s.MaxCost, 10),
		)
	}

	codecFields := make([]string, 0, len(sortedCodecs)*3)
	for _, c := range sortedCodecs {
		codecFields = append(codecFields, c.Schema, c.Version, c.Digest)
	}

	policyFields := make([]string, 0, len(sortedPolicies)*3)
	for _, ap := range sortedPolicies {
		policyFields = append(policyFields, ap.Reducer, ap.Policy, ap.ImplementationDigest)
	}

	pairFields := make([]string, 0, len(sortedSlotPairs)*2)
	for _, pair := range sortedSlotPairs {
		pairFields = append(pairFields, pair.Capability, pair.Purpose)
	}

	manifestDigest := mater.TupleDigest(
		"mater.kernel.manifest/v1",
		m.Scope.Tenant,
		m.Scope.Application,
		m.Scope.Subject,
		m.Scope.Kind.String(),
		strings.TrimSpace(m.ProfileVersion),
		strings.TrimSpace(m.InputSchema),
		strings.TrimSpace(m.OutputSchema),
		strconv.Itoa(m.Limits.MaxItems),
		strconv.Itoa(m.Limits.MaxBytes),
		strconv.FormatInt(int64(m.Limits.PassTimeout), 10),
		strconv.FormatInt(int64(m.Limits.Reconcile), 10),
		strconv.FormatInt(int64(m.Limits.Yield), 10),
		strconv.Itoa(m.Limits.StaleRetries),
		mater.TupleDigest("mater.kernel.evidence/v1", ev...),
		mater.TupleDigest("mater.kernel.outputs/v1", outs...),
		mater.TupleDigest("mater.kernel.rights/v1", rights...),
		mater.TupleDigest("mater.kernel.specialists/v1", specFields...),
	)

	limitsDigest := mater.TupleDigest(
		"mater.kernel.limits/v1",
		strconv.Itoa(gl.MaxSpecBytes),
		strconv.Itoa(gl.MaxNodes),
		strconv.Itoa(gl.MaxEdges),
		strconv.Itoa(gl.MaxFanOut),
		strconv.Itoa(gl.MaxSlots),
		strconv.Itoa(pl.MaxEvaluations),
		strconv.Itoa(pl.MaxPayloadBytes),
		strconv.Itoa(pl.MaxTransientBytes),
		strconv.Itoa(pl.MaxTraceEntries),
		strconv.Itoa(pl.MaxProposedSlots),
		strconv.FormatInt(pl.MaxSlotCost, 10),
	)

	if !hasSlotPairPolicy {
		return mater.TupleDigest(
			"mater.kernel.profile/v1",
			manifestDigest,
			limitsDigest,
			costUnit,
			mater.TupleDigest("mater.kernel.purposes/v1", sortedPurposes...),
			mater.TupleDigest("mater.kernel.codecs/v1", codecFields...),
			mater.TupleDigest("mater.kernel.policies/v1", policyFields...),
		)
	}

	return mater.TupleDigest(
		"mater.kernel.profile/v1",
		manifestDigest,
		limitsDigest,
		costUnit,
		mater.TupleDigest("mater.kernel.purposes/v1", sortedPurposes...),
		mater.TupleDigest("mater.kernel.codecs/v1", codecFields...),
		mater.TupleDigest("mater.kernel.policies/v1", policyFields...),
		mater.TupleDigest("mater.kernel.slot_pairs/v1", pairFields...),
	)
}

func canonicalSortedStrings(in []string) []string {
	if len(in) == 0 {
		return []string{}
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		trimmed := strings.TrimSpace(s)
		if _, dup := seen[trimmed]; !dup {
			seen[trimmed] = struct{}{}
			out = append(out, trimmed)
		}
	}
	slices.Sort(out)
	return out
}

func cloneManifest(m mater.ProfileManifest) mater.ProfileManifest {
	m.PermittedEvidence = slices.Clone(m.PermittedEvidence)
	m.PermittedOutputs = slices.Clone(m.PermittedOutputs)
	m.AllowedRights = slices.Clone(m.AllowedRights)
	m.Specialists = slices.Clone(m.Specialists)
	return m
}

// Validate checks that p is a constructed, internally consistent Profile.
func (p Profile) Validate() error {
	if !p.valid || p.digest == "" {
		return newKernelError(ErrInvalidProfile, ClassBinding, CodeInvalidProfile, "profile is uninitialized")
	}
	return nil
}

// Digest returns the verified host-approved SHA-256 profile digest.
func (p Profile) Digest() string { return p.digest }

// Scope returns the bound mater.Scope.
func (p Profile) Scope() mater.Scope { return p.manifest.Scope }

// Manifest returns a defensive copy of the immutable mater.ProfileManifest.
func (p Profile) Manifest() mater.ProfileManifest {
	return cloneManifest(p.manifest)
}

// GraphLimits returns the configured graph.Limits.
func (p Profile) GraphLimits() graph.Limits { return p.graphLimits }

// PassLimits returns the configured PassLimits.
func (p Profile) PassLimits() PassLimits { return p.passLimits }

// CostUnit returns the host-defined slot cost unit label.
func (p Profile) CostUnit() string { return p.costUnit }

// Codecs returns a defensive copy of the sorted schema codecs.
func (p Profile) Codecs() []CodecSpec { return slices.Clone(p.codecs) }

// AllowedPurposes returns a defensive copy of the sorted allowed slot purposes.
func (p Profile) AllowedPurposes() []string { return slices.Clone(p.allowedPurposes) }

// AllowedSlotPairs returns a defensive copy of the sorted authorized slot
// capability/purpose pairs. A nil slice means pair restrictions were not set
// (legacy AllowedRights + AllowedPurposes mode); a non-nil empty slice means
// an explicit empty allowlist denying all slots.
func (p Profile) AllowedSlotPairs() []CapabilityPurpose { return slices.Clone(p.allowedSlotPairs) }

func (p Profile) allowsSlotCapabilityPurpose(capability, purpose string) (rightOK, purposeOK bool) {
	if _, ok := p.allowedRights[capability]; !ok {
		return false, false
	}
	if p.hasSlotPairPolicy {
		_, ok := p.slotPairSet[CapabilityPurpose{Capability: capability, Purpose: purpose}]
		return true, ok
	}
	_, ok := p.purposeSet[purpose]
	return true, ok
}

// ApprovedPolicies returns a defensive copy of the sorted policy approvals.
func (p Profile) ApprovedPolicies() []PolicyApproval { return slices.Clone(p.approvedPolicies) }

var (
	errCodecFailed   = errors.New("kernel: schema codec validation failed")
	errCodecPanicked = errors.New("kernel: schema codec panicked")
)

func (p Profile) validateSchemaBytes(schema string, payload []byte) error {
	codec, ok := p.codecBySchema[schema]
	if !ok {
		return newKernelError(ErrInvalidProfile, ClassType, CodeDisallowedSchema, "schema is not allowed by profile")
	}
	if codec.Validate == nil {
		return nil
	}
	panicked, err := invokeCodecValidator(codec.Validate, slices.Clone(payload))
	if panicked {
		return errCodecPanicked
	}
	if err != nil {
		return errCodecFailed
	}
	return nil
}

func invokeCodecValidator(fn func([]byte) error, payload []byte) (panicked bool, err error) {
	completed := false
	defer func() {
		if r := recover(); r != nil || !completed {
			panicked = true
			err = nil
		}
	}()
	err = fn(payload)
	completed = true
	return false, err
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

func checkedAddInt64(a, b int64) (int64, bool) {
	if a < 0 || b < 0 || a > math.MaxInt64-b {
		return 0, false
	}
	return a + b, true
}
