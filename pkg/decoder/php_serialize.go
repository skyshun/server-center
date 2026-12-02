package decoder

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
)

const (
	defaultPHPMaxDepth = 64
	defaultPHPMaxNodes = 50000
)

// PHPSerializeDecoder is a pure-Go, zero-execution parser for PHP serialize() payloads.
// It converts PHP values/objects into formatted JSON safely (immune to __wakeup/__destruct RCE),
// and also automatically unwraps nested PHP serialized `data.command` strings inside Laravel JSON envelopes.
type PHPSerializeDecoder struct {
	MaxDepth int
	MaxNodes int
}

// NewPHPSerializeDecoder constructs a safe PHPSerializeDecoder with default recursion/node caps.
func NewPHPSerializeDecoder() *PHPSerializeDecoder {
	return &PHPSerializeDecoder{
		MaxDepth: defaultPHPMaxDepth,
		MaxNodes: defaultPHPMaxNodes,
	}
}

func (d *PHPSerializeDecoder) Name() string {
	return "php_serialize"
}

func (d *PHPSerializeDecoder) readOnly() bool {
	return true
}

func (d *PHPSerializeDecoder) Decode(ctx context.Context, input []byte) ([]byte, map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	trimmed := bytes.TrimSpace(input)
	if len(trimmed) == 0 {
		return nil, nil, errors.New("empty php_serialize payload")
	}

	// Support Laravel / Symfony JSON envelopes that embed a PHP serialized string in data.command or command.
	if bytes.HasPrefix(trimmed, []byte("{")) && json.Valid(trimmed) {
		var envelope map[string]any
		if err := json.Unmarshal(trimmed, &envelope); err == nil {
			meta := map[string]string{"php_envelope": "json"}
			unwrapped, firstClass, err := d.unwrapJSONEnvelope(envelope)
			if err != nil {
				return nil, nil, err
			}
			if unwrapped {
				meta["laravel_command_decoded"] = "true"
				if firstClass != "" {
					meta["php_class"] = firstClass
				}
				out, err := marshalPrettyJSON(envelope)
				if err != nil {
					return nil, nil, err
				}
				return out, meta, nil
			}
		}
	}

	// Otherwise parse directly as raw PHP serialize() syntax.
	val, firstClass, err := d.parseRaw(trimmed)
	if err != nil {
		return nil, nil, err
	}
	out, err := marshalPrettyJSON(val)
	if err != nil {
		return nil, nil, err
	}
	meta := map[string]string{"php_envelope": "raw"}
	if firstClass != "" {
		meta["php_class"] = firstClass
	}
	return out, meta, nil
}

func (d *PHPSerializeDecoder) Encode(_ context.Context, _ []byte) ([]byte, error) {
	return nil, ErrReadOnlyCodec
}

func (d *PHPSerializeDecoder) unwrapJSONEnvelope(envelope map[string]any) (bool, string, error) {
	unwrapped := false
	var firstClass string

	tryDecodeField := func(parent map[string]any, key string) error {
		rawStr, ok := parent[key].(string)
		if !ok {
			return nil
		}
		candidate := strings.TrimSpace(rawStr)
		if !looksLikePHPSerialized(candidate) {
			return nil
		}
		parsed, cls, err := d.parseRaw([]byte(candidate))
		if err != nil {
			return fmt.Errorf("decode embedded php %q field: %w", key, err)
		}
		parent[key] = parsed
		unwrapped = true
		if firstClass == "" && cls != "" {
			firstClass = cls
		}
		return nil
	}

	if dataObj, ok := envelope["data"].(map[string]any); ok {
		if err := tryDecodeField(dataObj, "command"); err != nil {
			return false, "", err
		}
		if err := tryDecodeField(dataObj, "payload"); err != nil {
			return false, "", err
		}
	}
	if err := tryDecodeField(envelope, "command"); err != nil {
		return false, "", err
	}
	return unwrapped, firstClass, nil
}

func looksLikePHPSerialized(s string) bool {
	if len(s) < 2 {
		return false
	}
	if s == "N;" {
		return true
	}
	switch s[0] {
	case 'O', 'a', 's', 'i', 'd', 'b', 'C', 'E':
		return s[1] == ':'
	default:
		return false
	}
}

func (d *PHPSerializeDecoder) parseRaw(data []byte) (any, string, error) {
	maxDepth := d.MaxDepth
	if maxDepth <= 0 {
		maxDepth = defaultPHPMaxDepth
	}
	maxNodes := d.MaxNodes
	if maxNodes <= 0 {
		maxNodes = defaultPHPMaxNodes
	}

	p := &phpParser{
		data:     data,
		maxDepth: maxDepth,
		maxNodes: maxNodes,
	}
	val, err := p.parseValue(0)
	if err != nil {
		return nil, "", err
	}
	// Skip optional trailing whitespace.
	for p.pos < len(p.data) && (p.data[p.pos] == ' ' || p.data[p.pos] == '\n' || p.data[p.pos] == '\r' || p.data[p.pos] == '\t') {
		p.pos++
	}
	if p.pos != len(p.data) {
		return nil, "", fmt.Errorf("php_serialize: unexpected trailing bytes at offset %d", p.pos)
	}
	return val, p.firstClass, nil
}

type phpParser struct {
	data       []byte
	pos        int
	nodes      int
	maxDepth   int
	maxNodes   int
	firstClass string
}

func (p *phpParser) parseValue(depth int) (any, error) {
	if depth > p.maxDepth {
		return nil, fmt.Errorf("php_serialize: nesting depth exceeds limit (%d)", p.maxDepth)
	}
	p.nodes++
	if p.nodes > p.maxNodes {
		return nil, fmt.Errorf("php_serialize: element count exceeds limit (%d)", p.maxNodes)
	}
	if p.pos >= len(p.data) {
		return nil, fmt.Errorf("php_serialize: unexpected EOF at offset %d", p.pos)
	}

	tag := p.data[p.pos]
	p.pos++

	switch tag {
	case 'N':
		if err := p.expectByte(';'); err != nil {
			return nil, err
		}
		return nil, nil

	case 'b':
		if err := p.expectByte(':'); err != nil {
			return nil, err
		}
		tok, err := p.readUntil(';')
		if err != nil {
			return nil, err
		}
		switch tok {
		case "0":
			return false, nil
		case "1":
			return true, nil
		default:
			return nil, fmt.Errorf("php_serialize: invalid bool %q at offset %d", tok, p.pos)
		}

	case 'i':
		if err := p.expectByte(':'); err != nil {
			return nil, err
		}
		tok, err := p.readUntil(';')
		if err != nil {
			return nil, err
		}
		v, err := strconv.ParseInt(tok, 10, 64)
		if err != nil {
			return nil, fmt.Errorf("php_serialize: invalid int %q: %w", tok, err)
		}
		return v, nil

	case 'd':
		if err := p.expectByte(':'); err != nil {
			return nil, err
		}
		tok, err := p.readUntil(';')
		if err != nil {
			return nil, err
		}
		switch strings.ToUpper(tok) {
		case "INF":
			return "INF", nil
		case "-INF":
			return "-INF", nil
		case "NAN":
			return "NaN", nil
		}
		v, err := strconv.ParseFloat(tok, 64)
		if err != nil {
			return nil, fmt.Errorf("php_serialize: invalid float %q: %w", tok, err)
		}
		if math.IsNaN(v) {
			return "NaN", nil
		}
		if math.IsInf(v, 1) {
			return "INF", nil
		}
		if math.IsInf(v, -1) {
			return "-INF", nil
		}
		return v, nil

	case 's':
		if err := p.expectByte(':'); err != nil {
			return nil, err
		}
		str, err := p.readPHPString()
		if err != nil {
			return nil, err
		}
		if err := p.expectByte(';'); err != nil {
			return nil, err
		}
		return str, nil

	case 'a':
		return p.parseArray(depth)

	case 'O':
		return p.parseObject(depth)

	case 'C':
		return p.parseCustomObject()

	case 'E':
		if err := p.expectByte(':'); err != nil {
			return nil, err
		}
		enumVal, err := p.readPHPString()
		if err != nil {
			return nil, err
		}
		if err := p.expectByte(';'); err != nil {
			return nil, err
		}
		return map[string]any{"__php_enum": enumVal}, nil

	case 'r', 'R':
		if err := p.expectByte(':'); err != nil {
			return nil, err
		}
		tok, err := p.readUntil(';')
		if err != nil {
			return nil, err
		}
		idx, err := strconv.Atoi(tok)
		if err != nil {
			return nil, fmt.Errorf("php_serialize: invalid ref %q: %w", tok, err)
		}
		refType := "object_ref"
		if tag == 'R' {
			refType = "value_ref"
		}
		return map[string]any{
			"__php_ref":      idx,
			"__php_ref_type": refType,
		}, nil

	default:
		return nil, fmt.Errorf("php_serialize: unsupported type tag %q at offset %d", string(tag), p.pos-1)
	}
}

func (p *phpParser) parseArray(depth int) (any, error) {
	if err := p.expectByte(':'); err != nil {
		return nil, err
	}
	count, err := p.readNonNegativeInt(':')
	if err != nil {
		return nil, err
	}
	if err := p.expectByte('{'); err != nil {
		return nil, err
	}

	type kv struct {
		keyIsInt bool
		intKey   int64
		strKey   string
		val      any
	}
	entries := make([]kv, 0, min(count, 1024))
	isSequential := true

	for i := 0; i < count; i++ {
		rawKey, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		val, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		var item kv
		item.val = val
		switch k := rawKey.(type) {
		case int64:
			item.keyIsInt = true
			item.intKey = k
			item.strKey = strconv.FormatInt(k, 10)
			if k != int64(i) {
				isSequential = false
			}
		case string:
			item.strKey = k
			isSequential = false
		default:
			item.strKey = fmt.Sprintf("%v", k)
			isSequential = false
		}
		entries = append(entries, item)
	}
	if err := p.expectByte('}'); err != nil {
		return nil, err
	}

	if count == 0 {
		return []any{}, nil
	}
	if isSequential {
		list := make([]any, count)
		for i, e := range entries {
			list[i] = e.val
		}
		return list, nil
	}

	obj := make(map[string]any, count)
	for _, e := range entries {
		obj[e.strKey] = e.val
	}
	return obj, nil
}

func (p *phpParser) parseObject(depth int) (any, error) {
	if err := p.expectByte(':'); err != nil {
		return nil, err
	}
	className, err := p.readPHPString()
	if err != nil {
		return nil, err
	}
	if p.firstClass == "" {
		p.firstClass = className
	}
	if err := p.expectByte(':'); err != nil {
		return nil, err
	}
	propCount, err := p.readNonNegativeInt(':')
	if err != nil {
		return nil, err
	}
	if err := p.expectByte('{'); err != nil {
		return nil, err
	}

	obj := make(map[string]any, propCount+1)
	obj["__php_class"] = className

	for i := 0; i < propCount; i++ {
		rawKey, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		val, err := p.parseValue(depth + 1)
		if err != nil {
			return nil, err
		}
		keyStr := normalizePHPPropertyKey(fmt.Sprintf("%v", rawKey))
		obj[keyStr] = val
	}
	if err := p.expectByte('}'); err != nil {
		return nil, err
	}
	return obj, nil
}

func (p *phpParser) parseCustomObject() (any, error) {
	if err := p.expectByte(':'); err != nil {
		return nil, err
	}
	className, err := p.readPHPString()
	if err != nil {
		return nil, err
	}
	if p.firstClass == "" {
		p.firstClass = className
	}
	if err := p.expectByte(':'); err != nil {
		return nil, err
	}
	dataLen, err := p.readNonNegativeInt(':')
	if err != nil {
		return nil, err
	}
	if err := p.expectByte('{'); err != nil {
		return nil, err
	}
	if p.pos+dataLen > len(p.data) {
		return nil, fmt.Errorf("php_serialize: custom object payload length %d exceeds input", dataLen)
	}
	rawBody := string(p.data[p.pos : p.pos+dataLen])
	p.pos += dataLen
	if err := p.expectByte('}'); err != nil {
		return nil, err
	}
	return map[string]any{
		"__php_class":  className,
		"__serialized": rawBody,
	}, nil
}

// normalizePHPPropertyKey cleans PHP's NUL-byte visibility mangling:
// - "\x00*\x00prop"           -> "protected:prop"
// - "\x00ClassName\x00prop"   -> "private(ClassName):prop"
// - "prop"                    -> "prop"
func normalizePHPPropertyKey(raw string) string {
	if len(raw) == 0 || raw[0] != 0 {
		return raw
	}
	rest := raw[1:]
	nulIdx := strings.IndexByte(rest, 0)
	if nulIdx < 0 {
		return strings.ReplaceAll(raw, "\x00", "")
	}
	scope := rest[:nulIdx]
	prop := rest[nulIdx+1:]
	if scope == "*" {
		return "protected:" + prop
	}
	return fmt.Sprintf("private(%s):%s", scope, prop)
}

func (p *phpParser) readPHPString() (string, error) {
	byteLen, err := p.readNonNegativeInt(':')
	if err != nil {
		return "", err
	}
	if err := p.expectByte('"'); err != nil {
		return "", err
	}
	if p.pos+byteLen > len(p.data) {
		return "", fmt.Errorf("php_serialize: string length %d exceeds remaining input at offset %d", byteLen, p.pos)
	}
	s := string(p.data[p.pos : p.pos+byteLen])
	p.pos += byteLen
	if err := p.expectByte('"'); err != nil {
		return "", err
	}
	return s, nil
}

func (p *phpParser) readNonNegativeInt(delim byte) (int, error) {
	tok, err := p.readUntil(delim)
	if err != nil {
		return 0, err
	}
	v, err := strconv.Atoi(tok)
	if err != nil || v < 0 {
		return 0, fmt.Errorf("php_serialize: invalid length/count %q at offset %d", tok, p.pos)
	}
	return v, nil
}

func (p *phpParser) readUntil(delim byte) (string, error) {
	idx := bytes.IndexByte(p.data[p.pos:], delim)
	if idx < 0 {
		return "", fmt.Errorf("php_serialize: expected %q after offset %d", string(delim), p.pos)
	}
	tok := string(p.data[p.pos : p.pos+idx])
	p.pos += idx + 1
	return tok, nil
}

func (p *phpParser) expectByte(want byte) error {
	if p.pos >= len(p.data) {
		return fmt.Errorf("php_serialize: expected %q at EOF", string(want))
	}
	if p.data[p.pos] != want {
		return fmt.Errorf("php_serialize: expected %q at offset %d, got %q", string(want), p.pos, string(p.data[p.pos]))
	}
	p.pos++
	return nil
}

func marshalPrettyJSON(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, fmt.Errorf("marshal decoded php json: %w", err)
	}
	return bytes.TrimRight(buf.Bytes(), "\n"), nil
}

var _ PayloadDecoder = (*PHPSerializeDecoder)(nil)
