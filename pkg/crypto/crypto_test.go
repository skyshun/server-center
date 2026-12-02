package crypto

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestEncryptDecryptRoundTrip(t *testing.T) {
	key := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"
	plain := "redis://:super-secret@10.0.0.12:6379/0"

	enc, err := EncryptString(key, plain)
	if err != nil {
		t.Fatalf("EncryptString failed: %v", err)
	}
	if enc == plain {
		t.Fatalf("ciphertext should not equal plaintext")
	}

	got, err := DecryptString(key, enc)
	if err != nil {
		t.Fatalf("DecryptString failed: %v", err)
	}
	if got != plain {
		t.Fatalf("DecryptString mismatch: got %q, want %q", got, plain)
	}

	if _, err := DecryptString("wrong-key", enc); err == nil {
		t.Fatalf("expected error with wrong key")
	}
}

func TestTokenAndSecretHash(t *testing.T) {
	tok, err := GenerateRandomToken("bt_", 16)
	if err != nil {
		t.Fatalf("GenerateRandomToken failed: %v", err)
	}
	if !strings.HasPrefix(tok, "bt_") || len(tok) != 3+32 {
		t.Fatalf("unexpected token format: %q", tok)
	}
	hash := HashSecret(tok)
	if !VerifySecretHash(tok, hash) {
		t.Fatalf("VerifySecretHash returned false for valid token")
	}
	if VerifySecretHash(tok+"x", hash) {
		t.Fatalf("VerifySecretHash returned true for invalid token")
	}
}

func TestSHA256File(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "sample.bin")
	if err := os.WriteFile(p, []byte("server-center-upgrade-test"), 0o600); err != nil {
		t.Fatalf("write temp file: %v", err)
	}
	digest, size, err := SHA256File(p)
	if err != nil {
		t.Fatalf("SHA256File failed: %v", err)
	}
	if size != int64(len("server-center-upgrade-test")) {
		t.Fatalf("unexpected size: %d", size)
	}
	if len(digest) != 64 {
		t.Fatalf("unexpected sha256 digest length: %d (%s)", len(digest), digest)
	}
}
