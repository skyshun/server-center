package decoder

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// JSONPrettyDecoder validates JSON, indents it for human readability, extracts common business tracking keys,
// and compacts JSON on Encode for lossless re-push.
type JSONPrettyDecoder struct{}

// NewJSONPrettyDecoder constructs a JSONPrettyDecoder.
func NewJSONPrettyDecoder() *JSONPrettyDecoder {
	return &JSONPrettyDecoder{}
}

func (d *JSONPrettyDecoder) Name() string {
	return "json_pretty"
}

func (d *JSONPrettyDecoder) Decode(ctx context.Context, input []byte) ([]byte, map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	trimmed := bytes.TrimSpace(input)
	if len(trimmed) == 0 {
		return nil, nil, fmt.Errorf("empty json payload")
	}
	var indented bytes.Buffer
	if err := json.Indent(&indented, trimmed, "", "  "); err != nil {
		return nil, nil, fmt.Errorf("invalid json payload: %w", err)
	}

	meta := extractJSONMetadata(trimmed)
	return indented.Bytes(), meta, nil
}

func (d *JSONPrettyDecoder) Encode(ctx context.Context, edited []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	trimmed := bytes.TrimSpace(edited)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("empty json payload")
	}
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, trimmed); err != nil {
		return nil, fmt.Errorf("invalid json payload: %w", err)
	}
	return compacted.Bytes(), nil
}

var trackedJSONKeys = []struct {
	jsonKey string
	metaKey string
}{
	{"job", "job"},
	{"displayName", "job"},
	{"uuid", "uuid"},
	{"id", "id"},
	{"trace_id", "trace_id"},
	{"traceId", "trace_id"},
	{"request_id", "request_id"},
	{"queue", "queue"},
	{"attempts", "attempts"},
	{"type", "type"},
}

func extractJSONMetadata(raw []byte) map[string]string {
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil || len(obj) == 0 {
		return nil
	}
	meta := make(map[string]string)
	for _, spec := range trackedJSONKeys {
		if _, exists := meta[spec.metaKey]; exists {
			continue
		}
		if val, ok := obj[spec.jsonKey]; ok {
			if s := stringifyScalar(val); s != "" {
				meta[spec.metaKey] = s
			}
		}
	}
	// Extract Laravel nested data.commandName if present.
	if dataMap, ok := obj["data"].(map[string]any); ok {
		if cmdName, ok := dataMap["commandName"]; ok {
			if s := stringifyScalar(cmdName); s != "" {
				meta["command_name"] = s
				if _, hasJob := meta["job"]; !hasJob {
					meta["job"] = s
				}
			}
		}
	}
	if len(meta) == 0 {
		return nil
	}
	return meta
}

func stringifyScalar(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case float64:
		return strconv.FormatFloat(x, 'f', -1, 64)
	case bool:
		return strconv.FormatBool(x)
	default:
		return ""
	}
}

var _ PayloadDecoder = (*JSONPrettyDecoder)(nil)
