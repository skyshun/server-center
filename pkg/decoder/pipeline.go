package decoder

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"unicode/utf8"
)

var (
	// ErrReadOnlyCodec indicates the codec only supports Decode (inspection) and cannot losslessly Encode.
	ErrReadOnlyCodec = errors.New("decoder: codec is read-only")
	// ErrDecompressLimitExceeded indicates a compressed payload expanded beyond the configured safety cap.
	ErrDecompressLimitExceeded = errors.New("decoder: decompressed payload exceeds safety limit")
	// ErrUnknownDecoder indicates a requested decoder name is not registered.
	ErrUnknownDecoder = errors.New("decoder: unknown decoder")
)

// DecodedView is the structured, safe human-readable result of running a PayloadDecoder Pipeline.
type DecodedView struct {
	DecoderChain []string          `json:"decoder_chain"` // Actual decoder names executed in order.
	ContentType  string            `json:"content_type"`  // "application/json" | "text/plain" | "hex"
	Formatted    string            `json:"formatted"`     // Human-readable formatted string for UI display.
	Metadata     map[string]string `json:"metadata,omitempty"`
	Lossless     bool              `json:"lossless"` // True if edited payload can be losslessly re-encoded.
}

// PayloadDecoder represents a single pluggable decode/encode operator in a pipeline.
type PayloadDecoder interface {
	Name() string
	Decode(ctx context.Context, input []byte) (output []byte, meta map[string]string, err error)
	// Encode reverses Decode when supported; read-only parsers return ErrReadOnlyCodec.
	Encode(ctx context.Context, edited []byte) ([]byte, error)
}

// Factory creates a PayloadDecoder instance.
type Factory func() PayloadDecoder

var (
	registryMu sync.RWMutex
	registry   = map[string]Factory{}
	aliases    = map[string]string{}
)

func init() {
	Register("base64", func() PayloadDecoder { return NewBase64Decoder() })
	Register("gzip", func() PayloadDecoder { return NewGzipDecoder(DefaultMaxDecompressBytes) })
	Register("zlib", func() PayloadDecoder { return NewZlibDecoder(DefaultMaxDecompressBytes) })
	Register("php_serialize", func() PayloadDecoder { return NewPHPSerializeDecoder() })
	Register("json_pretty", func() PayloadDecoder { return NewJSONPrettyDecoder() })

	// Convenient aliases used in configuration / UI presets.
	RegisterAlias("json", "json_pretty")
	RegisterAlias("php", "php_serialize")
	RegisterAlias("b64", "base64")
	RegisterAlias("gz", "gzip")
}

// Register registers a named PayloadDecoder factory.
func Register(name string, factory Factory) {
	canonical := normalizeName(name)
	if canonical == "" || factory == nil {
		return
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[canonical] = factory
}

// RegisterAlias maps an alternate name to an already-registered canonical decoder name.
func RegisterAlias(alias, target string) {
	a := normalizeName(alias)
	t := normalizeName(target)
	if a == "" || t == "" {
		return
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	aliases[a] = t
}

// AvailableDecoders returns the sorted list of canonical registered decoder names.
func AvailableDecoders() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// Lookup creates a PayloadDecoder instance by name (supporting registered aliases).
func Lookup(name string) (PayloadDecoder, error) {
	key := normalizeName(name)
	if key == "" {
		return nil, fmt.Errorf("%w: empty name", ErrUnknownDecoder)
	}
	registryMu.RLock()
	if canonical, ok := aliases[key]; ok {
		key = canonical
	}
	factory, ok := registry[key]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("%w: %q", ErrUnknownDecoder, name)
	}
	return factory(), nil
}

// Pipeline chains zero or more PayloadDecoders in sequence (e.g. base64 -> gzip -> php_serialize -> json_pretty).
type Pipeline struct {
	steps []PayloadDecoder
}

// NewPipeline constructs a Pipeline from concrete PayloadDecoder steps.
func NewPipeline(steps ...PayloadDecoder) *Pipeline {
	clean := make([]PayloadDecoder, 0, len(steps))
	for _, s := range steps {
		if s != nil {
			clean = append(clean, s)
		}
	}
	return &Pipeline{steps: clean}
}

// BuildPipeline builds a Pipeline from an ordered list of decoder names.
// Names like "raw" or blank strings are skipped cleanly.
func BuildPipeline(names []string) (*Pipeline, error) {
	steps := make([]PayloadDecoder, 0, len(names))
	for _, rawName := range names {
		n := normalizeName(rawName)
		if n == "" || n == "raw" || n == "none" {
			continue
		}
		d, err := Lookup(n)
		if err != nil {
			return nil, err
		}
		steps = append(steps, d)
	}
	return &Pipeline{steps: steps}, nil
}

// Steps returns a copy of the configured decoder names in execution order.
func (p *Pipeline) Steps() []string {
	if p == nil || len(p.steps) == 0 {
		return []string{}
	}
	out := make([]string, len(p.steps))
	for i, s := range p.steps {
		out[i] = s.Name()
	}
	return out
}

// Inspect executes each decoder step sequentially and formats the final output safely for UI rendering.
func (p *Pipeline) Inspect(ctx context.Context, raw []byte) (*DecodedView, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	cur := raw
	chain := make([]string, 0, len(p.steps))
	meta := make(map[string]string)
	lossless := true

	for _, step := range p.steps {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		out, stepMeta, err := step.Decode(ctx, cur)
		if err != nil {
			return nil, fmt.Errorf("decoder step %q failed: %w", step.Name(), err)
		}
		cur = out
		chain = append(chain, step.Name())
		for k, v := range stepMeta {
			if k != "" && v != "" {
				meta[k] = v
			}
		}
		if isReadOnly(step) {
			lossless = false
		}
	}

	contentType, formatted := classifyAndFormat(cur)
	if contentType == "hex" && len(p.steps) == 0 {
		lossless = false
	}

	if len(meta) == 0 {
		meta = nil
	}
	return &DecodedView{
		DecoderChain: chain,
		ContentType:  contentType,
		Formatted:    formatted,
		Metadata:     meta,
		Lossless:     lossless,
	}, nil
}

// Reencode runs Encode in reverse order across all pipeline steps to convert an edited payload back to wire bytes.
func (p *Pipeline) Reencode(ctx context.Context, edited []byte) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	cur := edited
	for i := len(p.steps) - 1; i >= 0; i-- {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		step := p.steps[i]
		out, err := step.Encode(ctx, cur)
		if err != nil {
			return nil, fmt.Errorf("encoder step %q failed: %w", step.Name(), err)
		}
		cur = out
	}
	return cur, nil
}

type readOnlyMarker interface {
	readOnly() bool
}

func isReadOnly(d PayloadDecoder) bool {
	if m, ok := d.(readOnlyMarker); ok {
		return m.readOnly()
	}
	return false
}

func classifyAndFormat(data []byte) (string, string) {
	if len(data) == 0 {
		return "text/plain", ""
	}
	trimmed := strings.TrimSpace(string(data))
	if utf8.Valid(data) && (strings.HasPrefix(trimmed, "{") || strings.HasPrefix(trimmed, "[")) && json.Valid([]byte(trimmed)) {
		return "application/json", string(data)
	}
	if isPrintableUTF8(data) {
		return "text/plain", string(data)
	}
	return "hex", hex.Dump(data)
}

func isPrintableUTF8(data []byte) bool {
	if !utf8.Valid(data) {
		return false
	}
	for _, r := range string(data) {
		if r == '\n' || r == '\r' || r == '\t' {
			continue
		}
		if r < 0x20 || r == 0x7f {
			return false
		}
	}
	return true
}

func normalizeName(name string) string {
	return strings.ToLower(strings.TrimSpace(name))
}
