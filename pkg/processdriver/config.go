package processdriver

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// ValidateConfigPath validates that fileName resolves strictly inside confDir,
// rejects path traversal (".."), symlink escapes, and enforces a .conf or .ini suffix.
func ValidateConfigPath(confDir, fileName string) (string, error) {
	confDir = strings.TrimSpace(confDir)
	if confDir == "" {
		return "", fmt.Errorf("%w: config directory is empty", ErrInvalidConfigPath)
	}

	rawName := strings.TrimSpace(fileName)
	if rawName == "" {
		return "", fmt.Errorf("%w: file name is empty", ErrInvalidConfigPath)
	}
	if strings.ContainsRune(rawName, '\x00') {
		return "", fmt.Errorf("%w: file name contains NUL byte", ErrInvalidConfigPath)
	}

	// Reject absolute paths, drive prefixes, and any explicit traversal segment.
	normalizedSlashes := strings.ReplaceAll(rawName, "\\", "/")
	if filepath.IsAbs(rawName) || filepath.VolumeName(rawName) != "" || strings.HasPrefix(normalizedSlashes, "/") {
		return "", fmt.Errorf("%w: absolute path not allowed: %q", ErrInvalidConfigPath, fileName)
	}
	for _, seg := range strings.Split(normalizedSlashes, "/") {
		if seg == ".." {
			return "", fmt.Errorf("%w: path traversal not allowed: %q", ErrInvalidConfigPath, fileName)
		}
	}

	cleanRel := filepath.Clean(filepath.FromSlash(normalizedSlashes))
	if cleanRel == "." || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(os.PathSeparator)) {
		return "", fmt.Errorf("%w: invalid relative path: %q", ErrInvalidConfigPath, fileName)
	}

	ext := strings.ToLower(filepath.Ext(cleanRel))
	if ext != ".conf" && ext != ".ini" {
		return "", fmt.Errorf("%w: extension %q not allowed (must be .conf or .ini)", ErrInvalidConfigPath, ext)
	}

	absConfDir, err := filepath.Abs(confDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve config dir: %v", ErrInvalidConfigPath, err)
	}
	absConfDir = filepath.Clean(absConfDir)

	realConfDir, err := filepath.EvalSymlinks(absConfDir)
	if err != nil {
		return "", fmt.Errorf("%w: config dir unavailable: %v", ErrInvalidConfigPath, err)
	}
	confInfo, err := os.Stat(realConfDir)
	if err != nil || !confInfo.IsDir() {
		return "", fmt.Errorf("%w: config dir is not a directory: %q", ErrInvalidConfigPath, confDir)
	}

	targetPath := filepath.Clean(filepath.Join(realConfDir, cleanRel))
	if !isSubPath(realConfDir, targetPath) {
		return "", fmt.Errorf("%w: resolved path escapes config dir", ErrInvalidConfigPath)
	}

	// Walk parent components inside realConfDir to reject symlinked intermediate directories.
	targetDir := filepath.Dir(targetPath)
	if targetDir != realConfDir {
		if err := ensureNoSymlinkEscape(realConfDir, targetDir); err != nil {
			return "", err
		}
	}

	// Reject overwriting a symlink or directory at the target path.
	if info, err := os.Lstat(targetPath); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fmt.Errorf("%w: target path is a symlink", ErrInvalidConfigPath)
		}
		if info.IsDir() {
			return "", fmt.Errorf("%w: target path is a directory", ErrInvalidConfigPath)
		}
	} else if !os.IsNotExist(err) {
		return "", fmt.Errorf("%w: stat target path: %v", ErrInvalidConfigPath, err)
	}

	return targetPath, nil
}

// DeleteConfigAtomic validates that fileName stays strictly inside confDir (no traversal or symlink escape)
// and deletes it if present. Returns existed=false, err=nil if the file was already absent (idempotent).
func DeleteConfigAtomic(confDir, fileName string) (bool, error) {
	targetPath, err := ValidateConfigPath(confDir, fileName)
	if err != nil {
		return false, err
	}
	if err := os.Remove(targetPath); err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("remove config file: %w", err)
	}
	return true, nil
}

// WriteConfigAtomic validates the target path inside confDir and atomically writes content
// via temp-file + fsync + rename.
func WriteConfigAtomic(confDir, fileName string, content []byte) (string, error) {
	targetPath, err := ValidateConfigPath(confDir, fileName)
	if err != nil {
		return "", err
	}

	targetDir := filepath.Dir(targetPath)
	if err := os.MkdirAll(targetDir, 0o755); err != nil {
		return "", fmt.Errorf("create config directory: %w", err)
	}

	// Re-verify parent directory after MkdirAll to guard against symlink race.
	realConfDir, err := filepath.EvalSymlinks(confDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve config dir: %v", ErrInvalidConfigPath, err)
	}
	realTargetDir, err := filepath.EvalSymlinks(targetDir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve target dir: %v", ErrInvalidConfigPath, err)
	}
	if realTargetDir != realConfDir && !isSubPath(realConfDir, realTargetDir) {
		return "", fmt.Errorf("%w: target directory escapes config dir", ErrInvalidConfigPath)
	}

	tmpFile, err := os.CreateTemp(realTargetDir, ".sc-cfg-*.tmp")
	if err != nil {
		return "", fmt.Errorf("create temp config file: %w", err)
	}
	tmpPath := tmpFile.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()

	if _, err := tmpFile.Write(content); err != nil {
		_ = tmpFile.Close()
		return "", fmt.Errorf("write temp config file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		_ = tmpFile.Close()
		return "", fmt.Errorf("sync temp config file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		return "", fmt.Errorf("close temp config file: %w", err)
	}
	_ = os.Chmod(tmpPath, 0o644)

	finalPath := filepath.Join(realTargetDir, filepath.Base(targetPath))
	if err := os.Rename(tmpPath, finalPath); err != nil {
		return "", fmt.Errorf("atomic rename config file: %w", err)
	}
	cleanup = false
	return finalPath, nil
}

func isSubPath(baseDir, candidate string) bool {
	rel, err := filepath.Rel(baseDir, candidate)
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." {
		return false
	}
	if strings.HasPrefix(rel, ".."+string(os.PathSeparator)) {
		return false
	}
	return !filepath.IsAbs(rel)
}

func ensureNoSymlinkEscape(realConfDir, targetDir string) error {
	rel, err := filepath.Rel(realConfDir, targetDir)
	if err != nil || strings.HasPrefix(rel, "..") {
		return fmt.Errorf("%w: target directory escapes config dir", ErrInvalidConfigPath)
	}

	cur := realConfDir
	for _, part := range strings.Split(rel, string(os.PathSeparator)) {
		if part == "" || part == "." {
			continue
		}
		cur = filepath.Join(cur, part)
		info, err := os.Lstat(cur)
		if err != nil {
			if os.IsNotExist(err) {
				// Remaining nested directories do not exist yet; safe to create.
				return nil
			}
			return fmt.Errorf("%w: stat directory component: %v", ErrInvalidConfigPath, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("%w: symlink directory not allowed inside config dir", ErrInvalidConfigPath)
		}
		if !info.IsDir() {
			return fmt.Errorf("%w: parent path component is not a directory", ErrInvalidConfigPath)
		}
	}
	return nil
}
