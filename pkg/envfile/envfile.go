package envfile

import (
	"bufio"
	"os"
	"path/filepath"
	"strings"
)

// LoadFile parses a KEY=VALUE .env file and sets environment variables that are NOT already set in the OS environment.
// Missing files are ignored silently so .env is always optional.
func LoadFile(path string) error {
	path = strings.TrimSpace(path)
	if path == "" {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	defer f.Close()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if strings.HasPrefix(line, "export ") {
			line = strings.TrimSpace(strings.TrimPrefix(line, "export "))
		}
		eq := strings.IndexByte(line, '=')
		if eq <= 0 {
			continue
		}
		key := strings.TrimSpace(line[:eq])
		val := strings.TrimSpace(line[eq+1:])
		if key == "" {
			continue
		}
		val = unquoteEnvValue(val)
		if _, exists := os.LookupEnv(key); !exists {
			_ = os.Setenv(key, val)
		}
	}
	return sc.Err()
}

// LoadDefault searches standard .env locations in priority order without overriding existing OS env vars:
// 1. $SC_ENV_FILE (if set)
// 2. .env next to configPath (if configPath is non-empty)
// 3. .env in current working directory
func LoadDefault(configPath string) {
	if custom := strings.TrimSpace(os.Getenv("SC_ENV_FILE")); custom != "" {
		_ = LoadFile(custom)
	}
	if cp := strings.TrimSpace(configPath); cp != "" {
		_ = LoadFile(filepath.Join(filepath.Dir(cp), ".env"))
	}
	_ = LoadFile(".env")
}

func unquoteEnvValue(raw string) string {
	if len(raw) >= 2 {
		if (raw[0] == '"' && raw[len(raw)-1] == '"') || (raw[0] == '\'' && raw[len(raw)-1] == '\'') {
			inner := raw[1 : len(raw)-1]
			if raw[0] == '"' {
				inner = strings.ReplaceAll(inner, `\n`, "\n")
				inner = strings.ReplaceAll(inner, `\r`, "\r")
				inner = strings.ReplaceAll(inner, `\t`, "\t")
				inner = strings.ReplaceAll(inner, `\"`, `"`)
			}
			return inner
		}
	}
	// Strip trailing inline comment preceded by whitespace (e.g. "foo # comment").
	if idx := strings.Index(raw, " #"); idx >= 0 {
		return strings.TrimSpace(raw[:idx])
	}
	return raw
}
