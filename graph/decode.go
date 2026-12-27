package graph

import (
	"io"
	"strconv"
	"unicode/utf16"
	"unicode/utf8"
)

// Decode strictly decodes a single UTF-8 JSON graph declaration within limits
// and compiles it into an immutable Plan.
//
// Decode enforces limits.MaxSpecBytes on raw bytes before scanning, validates
// UTF-8, rejects unknown/missing/case-aliased/duplicate keys at every depth,
// rejects null values, wrong primitive types, fractional or exponent numbers,
// out-of-range int64 integers, and trailing values, and enforces node, edge,
// and slot limits while streaming arrays before allocating adjacency lists.
func Decode(raw []byte, limits Limits) (*Plan, error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	if len(raw) > limits.MaxSpecBytes {
		return nil, newError(ClassLimit, CodeSpecTooLarge, "raw spec exceeds MaxSpecBytes")
	}
	if off := firstInvalidUTF8(raw); off >= 0 {
		return nil, newDecodeError(CodeInvalidUTF8, off, "invalid UTF-8 byte sequence")
	}
	p := jsonParser{
		src:    raw,
		limits: limits,
	}
	spec, err := p.parseSpec()
	if err != nil {
		return nil, err
	}
	return compile(spec, limits)
}

// DecodeReader reads at most limits.MaxSpecBytes plus a checked one-byte
// oversize probe from r, then delegates to Decode. It never overflows int or
// int64 arithmetic even when limits.MaxSpecBytes equals math.MaxInt.
func DecodeReader(r io.Reader, limits Limits) (*Plan, error) {
	if err := validateLimits(limits); err != nil {
		return nil, err
	}
	if r == nil {
		return nil, newDecodeError(CodeMalformedJSON, 0, "nil reader")
	}
	limited := io.LimitReader(r, int64(limits.MaxSpecBytes))
	raw, err := io.ReadAll(limited)
	if err != nil {
		return nil, newDecodeError(CodeMalformedJSON, int64(len(raw)), "read failed")
	}
	if len(raw) == limits.MaxSpecBytes {
		var probe [1]byte
		n, probeErr := io.ReadFull(r, probe[:])
		if n > 0 {
			return nil, newError(ClassLimit, CodeSpecTooLarge, "raw spec exceeds MaxSpecBytes")
		}
		if probeErr != nil && probeErr != io.EOF && probeErr != io.ErrUnexpectedEOF {
			return nil, newDecodeError(CodeMalformedJSON, int64(len(raw)), "read probe failed")
		}
	}
	return Decode(raw, limits)
}

func firstInvalidUTF8(b []byte) int64 {
	i := 0
	for i < len(b) {
		if b[i] < utf8.RuneSelf {
			i++
			continue
		}
		r, size := utf8.DecodeRune(b[i:])
		if r == utf8.RuneError && size == 1 {
			return int64(i)
		}
		i += size
	}
	return -1
}

type jsonParser struct {
	src        []byte
	pos        int
	limits     Limits
	totalEdges int
	totalSlots int
}

func (p *jsonParser) skipWS() {
	for p.pos < len(p.src) {
		switch p.src[p.pos] {
		case ' ', '\t', '\n', '\r':
			p.pos++
		default:
			return
		}
	}
}

func (p *jsonParser) peek() (byte, bool) {
	p.skipWS()
	if p.pos >= len(p.src) {
		return 0, false
	}
	return p.src[p.pos], true
}

func (p *jsonParser) checkNull(offset int64) *Error {
	if p.pos+4 <= len(p.src) && string(p.src[p.pos:p.pos+4]) == "null" {
		end := p.pos + 4
		if end == len(p.src) || isJSONDelimiter(p.src[end]) {
			return newDecodeError(CodeNullValue, offset, "null value is not allowed")
		}
	}
	return nil
}

func isJSONDelimiter(c byte) bool {
	switch c {
	case ' ', '\t', '\n', '\r', ',', ']', '}':
		return true
	default:
		return false
	}
}

func (p *jsonParser) expectByte(want byte, detail string) *Error {
	c, ok := p.peek()
	if !ok {
		return newDecodeError(CodeMalformedJSON, int64(p.pos), "unexpected end of JSON input")
	}
	if c != want {
		if err := p.checkNull(int64(p.pos)); err != nil {
			return err
		}
		if want == '{' || want == '[' {
			if isJSONValueStart(c) {
				return newDecodeError(CodeWrongType, int64(p.pos), detail)
			}
		}
		return newDecodeError(CodeMalformedJSON, int64(p.pos), detail)
	}
	p.pos++
	return nil
}

func isJSONValueStart(c byte) bool {
	switch c {
	case '{', '[', '"', 't', 'f', 'n', '-':
		return true
	default:
		return c >= '0' && c <= '9'
	}
}

func (p *jsonParser) parseSpec() (Spec, error) {
	const (
		fieldSchema uint8 = 1 << iota
		fieldNodes
		allSpecFields = fieldSchema | fieldNodes
	)
	var spec Spec
	if err := p.expectByte('{', "expected top-level JSON object"); err != nil {
		return Spec{}, err
	}
	var seen uint8
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return Spec{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated spec object")
		}
		if c == '}' {
			closeOff := int64(p.pos)
			p.pos++
			if seen != allSpecFields {
				return Spec{}, newDecodeError(CodeMissingField, closeOff, "missing required spec field")
			}
			break
		}
		if !first {
			if c != ',' {
				return Spec{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or '}' in spec object")
			}
			p.pos++
		}
		first = false

		keyOff := int64(p.pos)
		p.skipWS()
		keyOff = int64(p.pos)
		key, err := p.parseKey()
		if err != nil {
			return Spec{}, err
		}
		if err := p.expectByte(':', "expected ':' after field name"); err != nil {
			return Spec{}, err
		}
		switch key {
		case "schema":
			if seen&fieldSchema != 0 {
				return Spec{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in spec")
			}
			seen |= fieldSchema
			val, err := p.parseString()
			if err != nil {
				return Spec{}, err
			}
			spec.Schema = val
		case "nodes":
			if seen&fieldNodes != 0 {
				return Spec{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in spec")
			}
			seen |= fieldNodes
			nodes, err := p.parseNodes()
			if err != nil {
				return Spec{}, err
			}
			spec.Nodes = nodes
		default:
			return Spec{}, newDecodeError(CodeUnknownField, keyOff, "unknown field in spec")
		}
	}

	p.skipWS()
	if p.pos != len(p.src) {
		return Spec{}, newDecodeError(CodeTrailingData, int64(p.pos), "trailing data after JSON object")
	}
	return spec, nil
}

func (p *jsonParser) parseNodes() ([]Node, error) {
	if err := p.expectByte('[', "expected array for nodes"); err != nil {
		return nil, err
	}
	nodes := []Node{}
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated nodes array")
		}
		if c == ']' {
			p.pos++
			return nodes, nil
		}
		if !first {
			if c != ',' {
				return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or ']' in nodes array")
			}
			p.pos++
			if next, okNext := p.peek(); okNext && next == ']' {
				return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "trailing comma in nodes array")
			}
		}
		first = false

		if len(nodes) >= p.limits.MaxNodes {
			return nil, newError(ClassLimit, CodeTooManyNodes, "node count exceeds MaxNodes")
		}
		n, err := p.parseNode()
		if err != nil {
			return nil, err
		}
		nodes = append(nodes, n)
	}
}

func (p *jsonParser) parseNode() (Node, error) {
	const (
		fieldID uint8 = 1 << iota
		fieldKind
		fieldOutput
		fieldReducer
		fieldPolicy
		fieldInputs
		fieldSlots
		allNodeFields = fieldID | fieldKind | fieldOutput | fieldReducer | fieldPolicy | fieldInputs | fieldSlots
	)
	var node Node
	if err := p.expectByte('{', "expected object for node"); err != nil {
		return Node{}, err
	}
	var seen uint8
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return Node{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated node object")
		}
		if c == '}' {
			closeOff := int64(p.pos)
			p.pos++
			if seen != allNodeFields {
				return Node{}, newDecodeError(CodeMissingField, closeOff, "missing required node field")
			}
			return node, nil
		}
		if !first {
			if c != ',' {
				return Node{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or '}' in node object")
			}
			p.pos++
		}
		first = false

		p.skipWS()
		keyOff := int64(p.pos)
		key, err := p.parseKey()
		if err != nil {
			return Node{}, err
		}
		if err := p.expectByte(':', "expected ':' after field name"); err != nil {
			return Node{}, err
		}
		switch key {
		case "id":
			if seen&fieldID != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldID
			val, err := p.parseString()
			if err != nil {
				return Node{}, err
			}
			node.ID = val
		case "kind":
			if seen&fieldKind != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldKind
			val, err := p.parseString()
			if err != nil {
				return Node{}, err
			}
			node.Kind = val
		case "output":
			if seen&fieldOutput != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldOutput
			val, err := p.parseString()
			if err != nil {
				return Node{}, err
			}
			node.Output = val
		case "reducer":
			if seen&fieldReducer != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldReducer
			val, err := p.parseString()
			if err != nil {
				return Node{}, err
			}
			node.Reducer = val
		case "policy":
			if seen&fieldPolicy != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldPolicy
			val, err := p.parseString()
			if err != nil {
				return Node{}, err
			}
			node.Policy = val
		case "inputs":
			if seen&fieldInputs != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldInputs
			ports, err := p.parsePorts()
			if err != nil {
				return Node{}, err
			}
			node.Inputs = ports
		case "slots":
			if seen&fieldSlots != 0 {
				return Node{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in node")
			}
			seen |= fieldSlots
			slots, err := p.parseSlots()
			if err != nil {
				return Node{}, err
			}
			node.Slots = slots
		default:
			return Node{}, newDecodeError(CodeUnknownField, keyOff, "unknown field in node")
		}
	}
}

func (p *jsonParser) parsePorts() ([]Port, error) {
	if err := p.expectByte('[', "expected array for inputs"); err != nil {
		return nil, err
	}
	ports := []Port{}
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated inputs array")
		}
		if c == ']' {
			p.pos++
			return ports, nil
		}
		if !first {
			if c != ',' {
				return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or ']' in inputs array")
			}
			p.pos++
			if next, okNext := p.peek(); okNext && next == ']' {
				return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "trailing comma in inputs array")
			}
		}
		first = false

		nextEdges, okAdd := checkedAddInt(p.totalEdges, 1)
		if !okAdd || nextEdges > p.limits.MaxEdges {
			return nil, newError(ClassLimit, CodeTooManyEdges, "edge count exceeds MaxEdges")
		}
		port, err := p.parsePort()
		if err != nil {
			return nil, err
		}
		p.totalEdges = nextEdges
		ports = append(ports, port)
	}
}

func (p *jsonParser) parsePort() (Port, error) {
	const (
		fieldName uint8 = 1 << iota
		fieldFrom
		fieldSchema
		allPortFields = fieldName | fieldFrom | fieldSchema
	)
	var port Port
	if err := p.expectByte('{', "expected object for port"); err != nil {
		return Port{}, err
	}
	var seen uint8
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return Port{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated port object")
		}
		if c == '}' {
			closeOff := int64(p.pos)
			p.pos++
			if seen != allPortFields {
				return Port{}, newDecodeError(CodeMissingField, closeOff, "missing required port field")
			}
			return port, nil
		}
		if !first {
			if c != ',' {
				return Port{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or '}' in port object")
			}
			p.pos++
		}
		first = false

		p.skipWS()
		keyOff := int64(p.pos)
		key, err := p.parseKey()
		if err != nil {
			return Port{}, err
		}
		if err := p.expectByte(':', "expected ':' after field name"); err != nil {
			return Port{}, err
		}
		switch key {
		case "name":
			if seen&fieldName != 0 {
				return Port{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in port")
			}
			seen |= fieldName
			val, err := p.parseString()
			if err != nil {
				return Port{}, err
			}
			port.Name = val
		case "from":
			if seen&fieldFrom != 0 {
				return Port{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in port")
			}
			seen |= fieldFrom
			val, err := p.parseString()
			if err != nil {
				return Port{}, err
			}
			port.From = val
		case "schema":
			if seen&fieldSchema != 0 {
				return Port{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in port")
			}
			seen |= fieldSchema
			val, err := p.parseString()
			if err != nil {
				return Port{}, err
			}
			port.Schema = val
		default:
			return Port{}, newDecodeError(CodeUnknownField, keyOff, "unknown field in port")
		}
	}
}

func (p *jsonParser) parseSlots() ([]Slot, error) {
	if err := p.expectByte('[', "expected array for slots"); err != nil {
		return nil, err
	}
	slots := []Slot{}
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated slots array")
		}
		if c == ']' {
			p.pos++
			return slots, nil
		}
		if !first {
			if c != ',' {
				return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or ']' in slots array")
			}
			p.pos++
			if next, okNext := p.peek(); okNext && next == ']' {
				return nil, newDecodeError(CodeMalformedJSON, int64(p.pos), "trailing comma in slots array")
			}
		}
		first = false

		nextSlots, okAdd := checkedAddInt(p.totalSlots, 1)
		if !okAdd || nextSlots > p.limits.MaxSlots {
			return nil, newError(ClassLimit, CodeTooManySlots, "slot count exceeds MaxSlots")
		}
		slot, err := p.parseSlot()
		if err != nil {
			return nil, err
		}
		p.totalSlots = nextSlots
		slots = append(slots, slot)
	}
}

func (p *jsonParser) parseSlot() (Slot, error) {
	const (
		fieldName uint8 = 1 << iota
		fieldCapability
		fieldPurpose
		fieldSchema
		fieldCeiling
		allSlotFields = fieldName | fieldCapability | fieldPurpose | fieldSchema | fieldCeiling
	)
	var slot Slot
	if err := p.expectByte('{', "expected object for slot"); err != nil {
		return Slot{}, err
	}
	var seen uint8
	first := true
	for {
		c, ok := p.peek()
		if !ok {
			return Slot{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated slot object")
		}
		if c == '}' {
			closeOff := int64(p.pos)
			p.pos++
			if seen != allSlotFields {
				return Slot{}, newDecodeError(CodeMissingField, closeOff, "missing required slot field")
			}
			return slot, nil
		}
		if !first {
			if c != ',' {
				return Slot{}, newDecodeError(CodeMalformedJSON, int64(p.pos), "expected ',' or '}' in slot object")
			}
			p.pos++
		}
		first = false

		p.skipWS()
		keyOff := int64(p.pos)
		key, err := p.parseKey()
		if err != nil {
			return Slot{}, err
		}
		if err := p.expectByte(':', "expected ':' after field name"); err != nil {
			return Slot{}, err
		}
		switch key {
		case "name":
			if seen&fieldName != 0 {
				return Slot{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in slot")
			}
			seen |= fieldName
			val, err := p.parseString()
			if err != nil {
				return Slot{}, err
			}
			slot.Name = val
		case "capability":
			if seen&fieldCapability != 0 {
				return Slot{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in slot")
			}
			seen |= fieldCapability
			val, err := p.parseString()
			if err != nil {
				return Slot{}, err
			}
			slot.Capability = val
		case "purpose":
			if seen&fieldPurpose != 0 {
				return Slot{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in slot")
			}
			seen |= fieldPurpose
			val, err := p.parseString()
			if err != nil {
				return Slot{}, err
			}
			slot.Purpose = val
		case "schema":
			if seen&fieldSchema != 0 {
				return Slot{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in slot")
			}
			seen |= fieldSchema
			val, err := p.parseString()
			if err != nil {
				return Slot{}, err
			}
			slot.Schema = val
		case "ceiling":
			if seen&fieldCeiling != 0 {
				return Slot{}, newDecodeError(CodeDuplicateField, keyOff, "duplicate field in slot")
			}
			seen |= fieldCeiling
			val, err := p.parseInt64()
			if err != nil {
				return Slot{}, err
			}
			slot.Ceiling = val
		default:
			return Slot{}, newDecodeError(CodeUnknownField, keyOff, "unknown field in slot")
		}
	}
}

func (p *jsonParser) parseKey() (string, error) {
	c, ok := p.peek()
	if !ok {
		return "", newDecodeError(CodeMalformedJSON, int64(p.pos), "unexpected end of JSON input")
	}
	if c != '"' {
		return "", newDecodeError(CodeMalformedJSON, int64(p.pos), "expected quoted object field name")
	}
	return p.scanString()
}

func (p *jsonParser) parseString() (string, error) {
	c, ok := p.peek()
	if !ok {
		return "", newDecodeError(CodeMalformedJSON, int64(p.pos), "unexpected end of JSON input")
	}
	if c != '"' {
		if err := p.checkNull(int64(p.pos)); err != nil {
			return "", err
		}
		if isJSONValueStart(c) {
			return "", newDecodeError(CodeWrongType, int64(p.pos), "expected string value")
		}
		return "", newDecodeError(CodeMalformedJSON, int64(p.pos), "expected string value")
	}
	return p.scanString()
}

func (p *jsonParser) scanString() (string, error) {
	// Caller verified p.src[p.pos] == '"'.
	p.pos++
	start := p.pos
	var buf []byte
	for p.pos < len(p.src) {
		c := p.src[p.pos]
		if c == '"' {
			if buf == nil {
				s := string(p.src[start:p.pos])
				p.pos++
				return s, nil
			}
			buf = append(buf, p.src[start:p.pos]...)
			p.pos++
			return string(buf), nil
		}
		if c < 0x20 {
			return "", newDecodeError(CodeMalformedJSON, int64(p.pos), "unescaped control character in string")
		}
		if c != '\\' {
			p.pos++
			continue
		}
		buf = append(buf, p.src[start:p.pos]...)
		escOff := int64(p.pos)
		p.pos++
		if p.pos >= len(p.src) {
			return "", newDecodeError(CodeMalformedJSON, escOff, "unterminated string escape")
		}
		switch p.src[p.pos] {
		case '"', '\\', '/':
			buf = append(buf, p.src[p.pos])
			p.pos++
		case 'b':
			buf = append(buf, '\b')
			p.pos++
		case 'f':
			buf = append(buf, '\f')
			p.pos++
		case 'n':
			buf = append(buf, '\n')
			p.pos++
		case 'r':
			buf = append(buf, '\r')
			p.pos++
		case 't':
			buf = append(buf, '\t')
			p.pos++
		case 'u':
			p.pos++
			u1, ok := p.parseHex4()
			if !ok {
				return "", newDecodeError(CodeMalformedJSON, escOff, "invalid unicode escape")
			}
			if utf16.IsSurrogate(u1) {
				if u1 >= 0xDC00 {
					return "", newDecodeError(CodeInvalidUTF8, escOff, "unpaired low UTF-16 surrogate")
				}
				if p.pos+6 > len(p.src) || p.src[p.pos] != '\\' || p.src[p.pos+1] != 'u' {
					return "", newDecodeError(CodeInvalidUTF8, escOff, "unpaired high UTF-16 surrogate")
				}
				p.pos += 2
				u2, ok2 := p.parseHex4()
				if !ok2 {
					return "", newDecodeError(CodeMalformedJSON, escOff, "invalid unicode escape in surrogate pair")
				}
				if u2 < 0xDC00 || u2 > 0xDFFF {
					return "", newDecodeError(CodeInvalidUTF8, escOff, "invalid low UTF-16 surrogate")
				}
				buf = utf8.AppendRune(buf, utf16.DecodeRune(u1, u2))
			} else {
				buf = utf8.AppendRune(buf, u1)
			}
		default:
			return "", newDecodeError(CodeMalformedJSON, escOff, "invalid escape sequence")
		}
		start = p.pos
	}
	return "", newDecodeError(CodeMalformedJSON, int64(p.pos), "unterminated string literal")
}

func (p *jsonParser) parseHex4() (rune, bool) {
	if p.pos+4 > len(p.src) {
		return 0, false
	}
	var v rune
	for i := 0; i < 4; i++ {
		c := p.src[p.pos+i]
		var d rune
		switch {
		case c >= '0' && c <= '9':
			d = rune(c - '0')
		case c >= 'a' && c <= 'f':
			d = rune(c-'a') + 10
		case c >= 'A' && c <= 'F':
			d = rune(c-'A') + 10
		default:
			return 0, false
		}
		v = (v << 4) | d
	}
	p.pos += 4
	return v, true
}

func (p *jsonParser) parseInt64() (int64, error) {
	c, ok := p.peek()
	if !ok {
		return 0, newDecodeError(CodeMalformedJSON, int64(p.pos), "unexpected end of JSON input")
	}
	start := p.pos
	if c != '-' && (c < '0' || c > '9') {
		if err := p.checkNull(int64(start)); err != nil {
			return 0, err
		}
		if c == '+' {
			return 0, newDecodeError(CodeInvalidNumber, int64(start), "leading '+' is not valid JSON integer syntax")
		}
		if isJSONValueStart(c) {
			return 0, newDecodeError(CodeWrongType, int64(start), "expected integer value")
		}
		return 0, newDecodeError(CodeMalformedJSON, int64(start), "expected integer value")
	}
	if p.src[p.pos] == '-' {
		p.pos++
		if p.pos >= len(p.src) || p.src[p.pos] < '0' || p.src[p.pos] > '9' {
			return 0, newDecodeError(CodeInvalidNumber, int64(start), "invalid integer syntax")
		}
	}
	if p.src[p.pos] == '0' {
		p.pos++
		if p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			return 0, newDecodeError(CodeInvalidNumber, int64(start), "leading zero in integer")
		}
	} else {
		for p.pos < len(p.src) && p.src[p.pos] >= '0' && p.src[p.pos] <= '9' {
			p.pos++
		}
	}
	if p.pos < len(p.src) {
		switch p.src[p.pos] {
		case '.', 'e', 'E':
			return 0, newDecodeError(CodeInvalidNumber, int64(start), "fractional or exponent number not allowed")
		}
		if !isJSONDelimiter(p.src[p.pos]) {
			return 0, newDecodeError(CodeInvalidNumber, int64(start), "invalid character in integer")
		}
	}
	v, err := strconv.ParseInt(string(p.src[start:p.pos]), 10, 64)
	if err != nil {
		return 0, newDecodeError(CodeInvalidNumber, int64(start), "integer out of int64 range")
	}
	return v, nil
}
