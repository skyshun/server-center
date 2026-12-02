package decoder

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// Base64Decoder decodes standard and URL-safe Base64 (padded or unpadded) and re-encodes using standard Base64.
type Base64Decoder struct{}

// NewBase64Decoder constructs a Base64Decoder.
func NewBase64Decoder() *Base64Decoder {
	return &Base64Decoder{}
}

func (d *Base64Decoder) Name() string {
	return "base64"
}

func (d *Base64Decoder) Decode(ctx context.Context, input []byte) ([]byte, map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	cleaned := stripWhitespace(input)
	if len(cleaned) == 0 {
		return []byte{}, map[string]string{"base64_variant": "empty"}, nil
	}

	// Detect URL-safe alphabet (- or _) vs standard (+ or /).
	isURLSafe := bytes.ContainsAny(cleaned, "-_")
	hasPadding := bytes.HasSuffix(cleaned, []byte("="))

	type candidate struct {
		name string
		enc  *base64.Encoding
	}
	var candidates []candidate
	if isURLSafe {
		if hasPadding {
			candidates = []candidate{
				{"url", base64.URLEncoding},
				{"raw_url", base64.RawURLEncoding},
			}
		} else {
			candidates = []candidate{
				{"raw_url", base64.RawURLEncoding},
				{"url", base64.URLEncoding},
			}
		}
	} else {
		if hasPadding {
			candidates = []candidate{
				{"std", base64.StdEncoding},
				{"raw_std", base64.RawStdEncoding},
				{"url", base64.URLEncoding},
			}
		} else {
			candidates = []candidate{
				{"raw_std", base64.RawStdEncoding},
				{"std", base64.StdEncoding},
				{"raw_url", base64.RawURLEncoding},
			}
		}
	}

	var lastErr error
	for _, c := range candidates {
		out := make([]byte, c.enc.DecodedLen(len(cleaned)))
		n, err := c.enc.Decode(out, cleaned)
		if err == nil {
			return out[:n], map[string]string{
				"base64_variant":       c.name,
				"base64_decoded_bytes": strconv.Itoa(n),
			}, nil
		}
		lastErr = err
	}
	return nil, nil, fmt.Errorf("invalid base64 payload: %w", lastErr)
}

func (d *Base64Decoder) Encode(ctx context.Context, edited []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]byte, base64.StdEncoding.EncodedLen(len(edited)))
	base64.StdEncoding.Encode(out, edited)
	return out, nil
}

func stripWhitespace(in []byte) []byte {
	// Fast-path if no whitespace.
	if !bytes.ContainsAny(in, " \t\r\n") {
		return in
	}
	var b strings.Builder
	b.Grow(len(in))
	for _, ch := range in {
		switch ch {
		case ' ', '\t', '\r', '\n':
			continue
		default:
			b.WriteByte(ch)
		}
	}
	return []byte(b.String())
}

// Verify interface compliance.
var _ PayloadDecoder = (*Base64Decoder)(nil)

var _ = errors.New
