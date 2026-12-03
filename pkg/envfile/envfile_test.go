package envfile

import (
	"os"
	"path/filepath"
	"testing"
)

func TestLoadFilePrecedenceAndParsing(t *testing.T) {
	dir := t.TempDir()
	envPath := filepath.Join(dir, ".env")
	content := `
# comment line
SC_TEST_KEY_A=hello_world # inline comment
export SC_TEST_KEY_B="quoted value"
SC_TEST_KEY_C='single#quoted'
SC_TEST_EXISTING=from_file
`
	if err := os.WriteFile(envPath, []byte(content), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}

	t.Setenv("SC_TEST_EXISTING", "from_os")
	os.Unsetenv("SC_TEST_KEY_A")
	os.Unsetenv("SC_TEST_KEY_B")
	os.Unsetenv("SC_TEST_KEY_C")
	t.Cleanup(func() {
		os.Unsetenv("SC_TEST_KEY_A")
		os.Unsetenv("SC_TEST_KEY_B")
		os.Unsetenv("SC_TEST_KEY_C")
	})

	if err := LoadFile(envPath); err != nil {
		t.Fatalf("LoadFile failed: %v", err)
	}
	if got := os.Getenv("SC_TEST_KEY_A"); got != "hello_world" {
		t.Fatalf("SC_TEST_KEY_A mismatch: got %q", got)
	}
	if got := os.Getenv("SC_TEST_KEY_B"); got != "quoted value" {
		t.Fatalf("SC_TEST_KEY_B mismatch: got %q", got)
	}
	if got := os.Getenv("SC_TEST_KEY_C"); got != "single#quoted" {
		t.Fatalf("SC_TEST_KEY_C mismatch: got %q", got)
	}
	if got := os.Getenv("SC_TEST_EXISTING"); got != "from_os" {
		t.Fatalf("OS env must take precedence over .env, got %q", got)
	}
}
