package processdriver_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"server-center/pkg/processdriver"
)

func TestWriteConfigAtomicAndSandbox(t *testing.T) {
	confDir := t.TempDir()

	// Valid .conf and .ini writes (including atomic overwrite)
	p1, err := processdriver.WriteConfigAtomic(confDir, "worker.conf", []byte("[program:worker]\ncommand=/bin/worker\n"))
	if err != nil {
		t.Fatalf("WriteConfigAtomic(.conf) failed: %v", err)
	}
	got, err := os.ReadFile(p1)
	if err != nil || string(got) != "[program:worker]\ncommand=/bin/worker\n" {
		t.Fatalf("unexpected file content: %q err=%v", string(got), err)
	}

	// Overwrite atomically
	p1Again, err := processdriver.WriteConfigAtomic(confDir, "worker.conf", []byte("[program:worker]\ncommand=/bin/worker2\n"))
	if err != nil || p1Again != p1 {
		t.Fatalf("atomic overwrite failed: path=%s err=%v", p1Again, err)
	}
	got2, _ := os.ReadFile(p1)
	if string(got2) != "[program:worker]\ncommand=/bin/worker2\n" {
		t.Fatalf("unexpected overwritten content: %q", string(got2))
	}

	// Valid .ini extension
	if _, err := processdriver.WriteConfigAtomic(confDir, "queue.INI", []byte("[program:q]\n")); err != nil {
		t.Fatalf("WriteConfigAtomic(.INI) failed: %v", err)
	}

	// Reject traversal, absolute paths, disallowed extensions
	badPaths := []string{
		"",
		"../escape.conf",
		`..\escape.conf`,
		"sub/../../escape.conf",
		"/etc/passwd.conf",
		"evil.sh",
		"worker.txt",
		"worker.conf\x00.txt",
	}
	for _, bad := range badPaths {
		if _, err := processdriver.WriteConfigAtomic(confDir, bad, []byte("x")); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
			t.Errorf("expected ErrInvalidConfigPath for %q, got %v", bad, err)
		}
	}

	// Reject symlink escape if the OS/user allows creating symlinks
	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "outside.conf")
	_ = os.WriteFile(outsideFile, []byte("orig"), 0o644)

	linkFile := filepath.Join(confDir, "sym.conf")
	if err := os.Symlink(outsideFile, linkFile); err == nil {
		if _, err := processdriver.WriteConfigAtomic(confDir, "sym.conf", []byte("hacked")); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
			t.Errorf("expected ErrInvalidConfigPath for symlink target, got %v", err)
		}
	}

	linkDir := filepath.Join(confDir, "symdir")
	if err := os.Symlink(outsideDir, linkDir); err == nil {
		if _, err := processdriver.WriteConfigAtomic(confDir, filepath.Join("symdir", "escape.conf"), []byte("hacked")); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
			t.Errorf("expected ErrInvalidConfigPath for symlink dir escape, got %v", err)
		}
	}
}
