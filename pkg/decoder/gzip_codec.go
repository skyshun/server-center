package decoder

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"fmt"
	"io"
	"strconv"
)

// DefaultMaxDecompressBytes caps decompressed output at 2 MiB to prevent zip/gzip bomb OOMs.
const DefaultMaxDecompressBytes int64 = 2 * 1024 * 1024

// GzipDecoder decompresses gzip payloads with strict output size limits and supports re-compression.
type GzipDecoder struct {
	MaxBytes int64
}

// NewGzipDecoder constructs a GzipDecoder with a maximum decompressed byte cap (defaults to 2 MiB).
func NewGzipDecoder(maxBytes int64) *GzipDecoder {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxDecompressBytes
	}
	return &GzipDecoder{MaxBytes: maxBytes}
}

func (d *GzipDecoder) Name() string {
	return "gzip"
}

func (d *GzipDecoder) Decode(ctx context.Context, input []byte) ([]byte, map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	gr, err := gzip.NewReader(bytes.NewReader(input))
	if err != nil {
		return nil, nil, fmt.Errorf("open gzip stream: %w", err)
	}
	defer gr.Close()

	out, err := readLimited(gr, d.maxBytes())
	if err != nil {
		return nil, nil, err
	}
	meta := map[string]string{
		"gzip_compressed_bytes":   strconv.Itoa(len(input)),
		"gzip_decompressed_bytes": strconv.Itoa(len(out)),
	}
	return out, meta, nil
}

func (d *GzipDecoder) Encode(ctx context.Context, edited []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	gw := gzip.NewWriter(&buf)
	if _, err := gw.Write(edited); err != nil {
		_ = gw.Close()
		return nil, fmt.Errorf("write gzip payload: %w", err)
	}
	if err := gw.Close(); err != nil {
		return nil, fmt.Errorf("finalize gzip payload: %w", err)
	}
	return buf.Bytes(), nil
}

func (d *GzipDecoder) maxBytes() int64 {
	if d == nil || d.MaxBytes <= 0 {
		return DefaultMaxDecompressBytes
	}
	return d.MaxBytes
}

// ZlibDecoder decompresses zlib payloads with strict output size limits and supports re-compression.
type ZlibDecoder struct {
	MaxBytes int64
}

// NewZlibDecoder constructs a ZlibDecoder with a maximum decompressed byte cap (defaults to 2 MiB).
func NewZlibDecoder(maxBytes int64) *ZlibDecoder {
	if maxBytes <= 0 {
		maxBytes = DefaultMaxDecompressBytes
	}
	return &ZlibDecoder{MaxBytes: maxBytes}
}

func (d *ZlibDecoder) Name() string {
	return "zlib"
}

func (d *ZlibDecoder) Decode(ctx context.Context, input []byte) ([]byte, map[string]string, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	zr, err := zlib.NewReader(bytes.NewReader(input))
	if err != nil {
		return nil, nil, fmt.Errorf("open zlib stream: %w", err)
	}
	defer zr.Close()

	out, err := readLimited(zr, d.maxBytes())
	if err != nil {
		return nil, nil, err
	}
	meta := map[string]string{
		"zlib_compressed_bytes":   strconv.Itoa(len(input)),
		"zlib_decompressed_bytes": strconv.Itoa(len(out)),
	}
	return out, meta, nil
}

func (d *ZlibDecoder) Encode(ctx context.Context, edited []byte) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var buf bytes.Buffer
	zw := zlib.NewWriter(&buf)
	if _, err := zw.Write(edited); err != nil {
		_ = zw.Close()
		return nil, fmt.Errorf("write zlib payload: %w", err)
	}
	if err := zw.Close(); err != nil {
		return nil, fmt.Errorf("finalize zlib payload: %w", err)
	}
	return buf.Bytes(), nil
}

func (d *ZlibDecoder) maxBytes() int64 {
	if d == nil || d.MaxBytes <= 0 {
		return DefaultMaxDecompressBytes
	}
	return d.MaxBytes
}

func readLimited(r io.Reader, maxBytes int64) ([]byte, error) {
	lr := io.LimitReader(r, maxBytes+1)
	out, err := io.ReadAll(lr)
	if err != nil {
		return nil, fmt.Errorf("decompress stream: %w", err)
	}
	if int64(len(out)) > maxBytes {
		return nil, fmt.Errorf("%w: limit is %d bytes", ErrDecompressLimitExceeded, maxBytes)
	}
	return out, nil
}

var (
	_ PayloadDecoder = (*GzipDecoder)(nil)
	_ PayloadDecoder = (*ZlibDecoder)(nil)
)
