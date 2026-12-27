package graph

import (
	"fmt"
	"strings"
)

const (
	// SchemaV1 is the exact schema identifier required by mater graph declarations v1.
	SchemaV1 = "mater.graph/v1"

	// KindInput marks a source input node with no reducer, policy, ports, or slots.
	KindInput = "input"
	// KindView marks an intermediate computation node with no slots.
	KindView = "view"
	// KindDecision marks a terminal computation node that may declare ordered slots.
	KindDecision = "decision"
)

// Spec is the immutable wire declaration of a Mater execution graph.
type Spec struct {
	Schema string `json:"schema"`
	Nodes  []Node `json:"nodes"`
}

// Node declares a single input, view, or decision vertex in a Spec.
type Node struct {
	ID      string `json:"id"`
	Kind    string `json:"kind"`
	Output  string `json:"output"`
	Reducer string `json:"reducer"`
	Policy  string `json:"policy"`
	Inputs  []Port `json:"inputs"`
	Slots   []Slot `json:"slots"`
}

// Port declares one named, typed incoming edge on a computation node.
type Port struct {
	Name   string `json:"name"`
	From   string `json:"from"`
	Schema string `json:"schema"`
}

// Slot declares one ordered potential effect slot on a decision node.
// Ceiling is a positive maximum cost in host-defined integer units.
type Slot struct {
	Name       string `json:"name"`
	Capability string `json:"capability"`
	Purpose    string `json:"purpose"`
	Schema     string `json:"schema"`
	Ceiling    int64  `json:"ceiling"`
}

// Limits configures positive host ceilings enforced before allocating graph
// structures and on both raw and canonical byte representations.
type Limits struct {
	MaxSpecBytes int
	MaxNodes     int
	MaxEdges     int
	MaxFanOut    int
	MaxSlots     int
}

// DefaultLimits returns the synthetic default graph ceilings from CONTRACT.md §1.
func DefaultLimits() Limits {
	return Limits{
		MaxSpecBytes: 65536,
		MaxNodes:     64,
		MaxEdges:     128,
		MaxFanOut:    16,
		MaxSlots:     16,
	}
}

// ErrorClass identifies the validation phase in CONTRACT.md §1.4 precedence order:
// limit -> decode -> name -> node_shape -> unresolved_edge -> type -> cycle.
type ErrorClass string

const (
	ClassLimit      ErrorClass = "limit"
	ClassDecode     ErrorClass = "decode"
	ClassName       ErrorClass = "name"
	ClassNodeShape  ErrorClass = "node_shape"
	ClassUnresolved ErrorClass = "unresolved_edge"
	ClassType       ErrorClass = "type"
	ClassCycle      ErrorClass = "cycle"
)

// ErrorCode is a stable machine-readable diagnostic code.
type ErrorCode string

const (
	// Limit and configuration codes (ClassLimit).
	CodeInvalidLimits  ErrorCode = "invalid_limits"
	CodeInvalidPlan    ErrorCode = "invalid_plan"
	CodeSpecTooLarge   ErrorCode = "spec_too_large"
	CodeTooManyNodes   ErrorCode = "too_many_nodes"
	CodeTooManyEdges   ErrorCode = "too_many_edges"
	CodeFanOutExceeded ErrorCode = "fan_out_exceeded"
	CodeTooManySlots   ErrorCode = "too_many_slots"
	CodeLimitOverflow  ErrorCode = "limit_overflow"

	// Decode and schema codes (ClassDecode).
	CodeInvalidUTF8    ErrorCode = "invalid_utf8"
	CodeMalformedJSON  ErrorCode = "malformed_json"
	CodeUnknownField   ErrorCode = "unknown_field"
	CodeDuplicateField ErrorCode = "duplicate_field"
	CodeMissingField   ErrorCode = "missing_field"
	CodeNullValue      ErrorCode = "null_value"
	CodeWrongType      ErrorCode = "wrong_type"
	CodeInvalidNumber  ErrorCode = "invalid_number"
	CodeTrailingData   ErrorCode = "trailing_data"
	CodeInvalidSchema  ErrorCode = "invalid_schema"

	// Name and uniqueness codes (ClassName).
	CodeInvalidName   ErrorCode = "invalid_name"
	CodeInvalidPolicy ErrorCode = "invalid_policy"
	CodeDuplicateNode ErrorCode = "duplicate_node"
	CodeDuplicatePort ErrorCode = "duplicate_port"
	CodeDuplicateSlot ErrorCode = "duplicate_slot"

	// Node and graph shape codes (ClassNodeShape).
	CodeInvalidKind        ErrorCode = "invalid_kind"
	CodeInputHasReducer    ErrorCode = "input_has_reducer"
	CodeInputHasPolicy     ErrorCode = "input_has_policy"
	CodeInputHasPorts      ErrorCode = "input_has_ports"
	CodeInputHasSlots      ErrorCode = "input_has_slots"
	CodeMissingReducer     ErrorCode = "missing_reducer"
	CodeMissingPolicy      ErrorCode = "missing_policy"
	CodeMissingPorts       ErrorCode = "missing_ports"
	CodeViewHasSlots       ErrorCode = "view_has_slots"
	CodeInvalidCeiling     ErrorCode = "invalid_ceiling"
	CodeDecisionAsProducer ErrorCode = "decision_as_producer"
	CodeMissingInput       ErrorCode = "missing_input"
	CodeMissingCompute     ErrorCode = "missing_compute"
	CodeNonInputSeed       ErrorCode = "non_input_seed"

	// Unresolved reference codes (ClassUnresolved).
	CodeUnresolvedEdge ErrorCode = "unresolved_edge"
	CodeUnknownInput   ErrorCode = "unknown_input"

	// Type mismatch codes (ClassType).
	CodeSchemaMismatch ErrorCode = "schema_mismatch"

	// Cycle codes (ClassCycle).
	CodeSelfEdge ErrorCode = "self_edge"
	CodeCycle    ErrorCode = "cycle"
)

// Error is the typed diagnostic returned by Compile, Decode, DecodeReader, and
// (*Plan).Affected. It never includes raw input data values, payloads, or keys.
//
// Slot is the 0-based slot index when the error is slot-specific, and -1
// otherwise. Offset is the 0-based byte offset in raw JSON when applicable,
// and -1 otherwise.
type Error struct {
	Class  ErrorClass
	Code   ErrorCode
	Node   string
	Port   string
	Slot   int
	Offset int64
	Detail string
}

// Error formats a stable, payload-free diagnostic string.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	var b strings.Builder
	b.WriteString("graph: ")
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
	if e.Offset >= 0 {
		fmt.Fprintf(&b, " offset=%d", e.Offset)
	}
	if e.Detail != "" {
		b.WriteString(": ")
		b.WriteString(e.Detail)
	}
	return b.String()
}

func newError(class ErrorClass, code ErrorCode, detail string) *Error {
	return &Error{
		Class:  class,
		Code:   code,
		Slot:   -1,
		Offset: -1,
		Detail: detail,
	}
}

func newDecodeError(code ErrorCode, offset int64, detail string) *Error {
	return &Error{
		Class:  ClassDecode,
		Code:   code,
		Slot:   -1,
		Offset: offset,
		Detail: detail,
	}
}
