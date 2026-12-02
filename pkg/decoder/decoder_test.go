package decoder

import (
	"bytes"
	"compress/gzip"
	"compress/zlib"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

func TestBase64DecoderVariantsAndRoundtrip(t *testing.T) {
	ctx := context.Background()
	d := NewBase64Decoder()

	orig := []byte("hello?world/foo+bar==\xff\xfe")
	cases := []struct {
		name string
		raw  string
	}{
		{"std", base64.StdEncoding.EncodeToString(orig)},
		{"raw_std", base64.RawStdEncoding.EncodeToString(orig)},
		{"url", base64.URLEncoding.EncodeToString(orig)},
		{"raw_url", base64.RawURLEncoding.EncodeToString(orig)},
		{"with_newlines", "  " + base64.StdEncoding.EncodeToString(orig) + "\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			out, meta, err := d.Decode(ctx, []byte(tc.raw))
			if err != nil {
				t.Fatalf("Decode(%s) error: %v", tc.name, err)
			}
			if !bytes.Equal(out, orig) {
				t.Fatalf("Decode(%s) mismatch: got %x want %x", tc.name, out, orig)
			}
			if meta["base64_variant"] == "" {
				t.Fatalf("expected base64_variant metadata")
			}
		})
	}

	enc, err := d.Encode(ctx, orig)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	dec, _, err := d.Decode(ctx, enc)
	if err != nil || !bytes.Equal(dec, orig) {
		t.Fatalf("roundtrip failed: err=%v out=%x", err, dec)
	}
}

func TestGzipAndZlibBombProtection(t *testing.T) {
	ctx := context.Background()

	// Normal gzip roundtrip.
	gz := NewGzipDecoder(1024)
	payload := []byte(`{"job":"sync","trace_id":"tr-100"}`)
	compressed, err := gz.Encode(ctx, payload)
	if err != nil {
		t.Fatalf("gzip Encode failed: %v", err)
	}
	decompressed, meta, err := gz.Decode(ctx, compressed)
	if err != nil {
		t.Fatalf("gzip Decode failed: %v", err)
	}
	if !bytes.Equal(decompressed, payload) {
		t.Fatalf("gzip mismatch: got %q", decompressed)
	}
	if meta["gzip_decompressed_bytes"] == "" {
		t.Fatalf("expected gzip metadata")
	}

	// Gzip bomb exceeding cap (256 bytes limit vs 4096 bytes of zeroes).
	var bombBuf bytes.Buffer
	gw := gzip.NewWriter(&bombBuf)
	_, _ = gw.Write(bytes.Repeat([]byte("A"), 4096))
	_ = gw.Close()

	strictGZ := NewGzipDecoder(256)
	_, _, err = strictGZ.Decode(ctx, bombBuf.Bytes())
	if !errors.Is(err, ErrDecompressLimitExceeded) {
		t.Fatalf("expected ErrDecompressLimitExceeded for gzip bomb, got: %v", err)
	}

	// Zlib bomb exceeding cap.
	var zBomb bytes.Buffer
	zw := zlib.NewWriter(&zBomb)
	_, _ = zw.Write(bytes.Repeat([]byte("Z"), 4096))
	_ = zw.Close()

	strictZlib := NewZlibDecoder(256)
	_, _, err = strictZlib.Decode(ctx, zBomb.Bytes())
	if !errors.Is(err, ErrDecompressLimitExceeded) {
		t.Fatalf("expected ErrDecompressLimitExceeded for zlib bomb, got: %v", err)
	}
}

func TestJSONPrettyDecoderAndMetadata(t *testing.T) {
	ctx := context.Background()
	d := NewJSONPrettyDecoder()

	raw := []byte(`{"uuid":"u-99","job":"App\\Jobs\\Invoice","trace_id":"tr-42","amount":120}`)
	out, meta, err := d.Decode(ctx, raw)
	if err != nil {
		t.Fatalf("Decode error: %v", err)
	}
	if !strings.Contains(string(out), "\n  \"uuid\": \"u-99\"") {
		t.Fatalf("expected indented JSON, got:\n%s", string(out))
	}
	if meta["uuid"] != "u-99" || meta["job"] != `App\Jobs\Invoice` || meta["trace_id"] != "tr-42" {
		t.Fatalf("unexpected metadata: %+v", meta)
	}

	compacted, err := d.Encode(ctx, out)
	if err != nil {
		t.Fatalf("Encode error: %v", err)
	}
	if strings.Contains(string(compacted), "\n") {
		t.Fatalf("expected compact JSON, got %q", string(compacted))
	}
}

func TestPHPSerializeDecoderComplexAndLaravel(t *testing.T) {
	ctx := context.Background()
	d := NewPHPSerializeDecoder()

	// 1. Complex PHP Object with public, protected (\x00*\x00), private (\x00Class\x00), UTF-8 Chinese string,
	// indexed array, associative array, bool, int, float, INF, null, custom C:, PHP 8.1 enum E:, and reference r:.
	protectedKey := "\x00*\x00secretToken"
	privateKey := "\x00App\\Jobs\\SendEmail\x00retryCount"
	utf8Val := "订单通知" // 12 UTF-8 bytes
	phpObj := fmt.Sprintf(
		`O:18:"App\Jobs\SendEmail":9:`+
			`{s:2:"id";i:1001;`+
			`s:%d:"%s";s:6:"tok123";`+
			`s:%d:"%s";i:3;`+
			`s:5:"title";s:%d:"%s";`+
			`s:4:"tags";a:2:{i:0;s:3:"vip";i:1;s:5:"email";}`+
			`s:4:"meta";a:2:{s:2:"ok";b:1;s:5:"ratio";d:INF;}`+
			`s:5:"empty";N;`+
			`s:4:"enum";E:23:"App\Enums\Priority:High";`+
			`s:4:"self";r:1;}`,
		len(protectedKey), protectedKey,
		len(privateKey), privateKey,
		len(utf8Val), utf8Val,
	)

	out, meta, err := d.Decode(ctx, []byte(phpObj))
	if err != nil {
		t.Fatalf("Decode raw PHP object failed: %v", err)
	}
	if meta["php_class"] != `App\Jobs\SendEmail` {
		t.Fatalf("expected php_class metadata, got %+v", meta)
	}

	var parsed map[string]any
	if err := json.Unmarshal(out, &parsed); err != nil {
		t.Fatalf("decoded output is not valid JSON: %v\n%s", err, string(out))
	}
	if parsed["__php_class"] != `App\Jobs\SendEmail` {
		t.Fatalf("unexpected __php_class: %v", parsed["__php_class"])
	}
	if parsed["protected:secretToken"] != "tok123" {
		t.Fatalf("expected protected property decoded, got %+v", parsed)
	}
	if parsed[`private(App\Jobs\SendEmail):retryCount`] != float64(3) {
		t.Fatalf("expected private property decoded, got %+v", parsed)
	}
	if parsed["title"] != utf8Val {
		t.Fatalf("expected UTF-8 string %q, got %v", utf8Val, parsed["title"])
	}
	tags, ok := parsed["tags"].([]any)
	if !ok || len(tags) != 2 || tags[0] != "vip" || tags[1] != "email" {
		t.Fatalf("expected sequential array for tags, got %#v", parsed["tags"])
	}

	// 2. Laravel CallQueuedHandler JSON envelope containing nested PHP serialize() command.
	laravelEnvelope := map[string]any{
		"uuid":        "laravel-uuid-123",
		"displayName": `App\Jobs\SendEmail`,
		"job":         `Illuminate\Queue\CallQueuedHandler@call`,
		"data": map[string]any{
			"commandName": `App\Jobs\SendEmail`,
			"command":     phpObj,
		},
	}
	envBytes, _ := json.Marshal(laravelEnvelope)
	envOut, envMeta, err := d.Decode(ctx, envBytes)
	if err != nil {
		t.Fatalf("Decode Laravel envelope failed: %v", err)
	}
	if envMeta["laravel_command_decoded"] != "true" {
		t.Fatalf("expected laravel_command_decoded=true, got %+v", envMeta)
	}
	var decodedEnv map[string]any
	if err := json.Unmarshal(envOut, &decodedEnv); err != nil {
		t.Fatalf("decoded Laravel envelope invalid JSON: %v", err)
	}
	dataMap := decodedEnv["data"].(map[string]any)
	cmdObj, ok := dataMap["command"].(map[string]any)
	if !ok || cmdObj["__php_class"] != `App\Jobs\SendEmail` {
		t.Fatalf("expected data.command to be unwrapped PHP object, got %#v", dataMap["command"])
	}

	// 3. Read-only check.
	if _, err := d.Encode(ctx, out); !errors.Is(err, ErrReadOnlyCodec) {
		t.Fatalf("expected ErrReadOnlyCodec, got %v", err)
	}

	// 4. Depth bomb rejection.
	deep := strings.Repeat("a:1:{i:0;", 80) + "i:1;" + strings.Repeat("}", 80)
	if _, _, err := d.Decode(ctx, []byte(deep)); err == nil {
		t.Fatalf("expected nesting depth error on deeply nested PHP array")
	}
}

func TestMultiStagePipelineChaining(t *testing.T) {
	ctx := context.Background()

	// Chain 1: base64 -> gzip -> php_serialize -> json_pretty (read-only due to php_serialize).
	phpRaw := `O:15:"App\Jobs\Export":2:{s:7:"orderId";i:8848;s:6:"format";s:3:"csv";}`
	gzBytes, err := NewGzipDecoder(0).Encode(ctx, []byte(phpRaw))
	if err != nil {
		t.Fatalf("gzip encode failed: %v", err)
	}
	b64Bytes, err := NewBase64Decoder().Encode(ctx, gzBytes)
	if err != nil {
		t.Fatalf("base64 encode failed: %v", err)
	}

	pipe, err := BuildPipeline([]string{"base64", "gzip", "php_serialize", "json_pretty"})
	if err != nil {
		t.Fatalf("BuildPipeline failed: %v", err)
	}
	view, err := pipe.Inspect(ctx, b64Bytes)
	if err != nil {
		t.Fatalf("Inspect failed: %v", err)
	}
	if view.ContentType != "application/json" {
		t.Fatalf("expected application/json, got %q", view.ContentType)
	}
	if view.Lossless {
		t.Fatalf("expected Lossless=false when php_serialize is in chain")
	}
	if len(view.DecoderChain) != 4 {
		t.Fatalf("expected 4 steps in DecoderChain, got %v", view.DecoderChain)
	}
	if view.Metadata["php_class"] != `App\Jobs\Export` {
		t.Fatalf("expected php_class metadata, got %+v", view.Metadata)
	}
	if !strings.Contains(view.Formatted, `"orderId": 8848`) {
		t.Fatalf("unexpected formatted output:\n%s", view.Formatted)
	}

	// Chain 2: base64 -> gzip -> json (lossless round-trip Inspect + Reencode).
	origJSON := []byte(`{"job":"mail","trace_id":"t-77","retry":1}`)
	gzJSON, _ := NewGzipDecoder(0).Encode(ctx, origJSON)
	wire, _ := NewBase64Decoder().Encode(ctx, gzJSON)

	losslessPipe, err := BuildPipeline([]string{"base64", "gzip", "json"})
	if err != nil {
		t.Fatalf("BuildPipeline lossless failed: %v", err)
	}
	v2, err := losslessPipe.Inspect(ctx, wire)
	if err != nil {
		t.Fatalf("Inspect lossless failed: %v", err)
	}
	if !v2.Lossless || v2.ContentType != "application/json" || v2.Metadata["trace_id"] != "t-77" {
		t.Fatalf("unexpected lossless view: %+v", v2)
	}
	edited := strings.Replace(v2.Formatted, `"retry": 1`, `"retry": 2`, 1)
	reencoded, err := losslessPipe.Reencode(ctx, []byte(edited))
	if err != nil {
		t.Fatalf("Reencode failed: %v", err)
	}
	v3, err := losslessPipe.Inspect(ctx, reencoded)
	if err != nil {
		t.Fatalf("re-Inspect failed: %v", err)
	}
	if !strings.Contains(v3.Formatted, `"retry": 2`) {
		t.Fatalf("re-encoded payload lost edits:\n%s", v3.Formatted)
	}

	// Chain 3: empty pipeline on binary bytes falls back to hex dump.
	rawPipe, _ := BuildPipeline(nil)
	hexView, err := rawPipe.Inspect(ctx, []byte{0x00, 0x01, 0xfe, 0xff})
	if err != nil {
		t.Fatalf("hex Inspect failed: %v", err)
	}
	if hexView.ContentType != "hex" || hexView.Lossless {
		t.Fatalf("expected hex non-lossless view, got %+v", hexView)
	}
}
