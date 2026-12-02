//go:build !windows

package procgroup

import (
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"strconv"
	"strings"
	"syscall"
	"time"
	"unicode/utf8"
)

func normalizeOutputUTF8(s string) string {
	if s == "" || utf8.ValidString(s) {
		return s
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

func configureProcGroup(cmd *exec.Cmd, _, runAsUser string) error {
	attr := &syscall.SysProcAttr{
		Setpgid: true,
	}
	if u := strings.TrimSpace(runAsUser); u != "" {
		acc, err := user.Lookup(u)
		if err != nil {
			return fmt.Errorf("lookup run_as_user %q: %w", u, err)
		}
		uid, err := strconv.ParseUint(acc.Uid, 10, 32)
		if err != nil {
			return fmt.Errorf("parse uid %q: %w", acc.Uid, err)
		}
		gid, err := strconv.ParseUint(acc.Gid, 10, 32)
		if err != nil {
			return fmt.Errorf("parse gid %q: %w", acc.Gid, err)
		}
		if int(uid) != os.Geteuid() || int(gid) != os.Getegid() {
			attr.Credential = &syscall.Credential{
				Uid: uint32(uid),
				Gid: uint32(gid),
			}
		}
	}
	cmd.SysProcAttr = attr
	return nil
}

type procGroupHandle struct{}

func attachProcGroup(_ *exec.Cmd) *procGroupHandle {
	return &procGroupHandle{}
}

func (h *procGroupHandle) Close() {}

// Terminate sends SIGTERM to the entire process group (-pgid), waits for grace,
// and escalates to SIGKILL (-pgid) to prevent any orphan child/grandchild processes.
func (h *procGroupHandle) Terminate(cmd *exec.Cmd, grace time.Duration, exited <-chan struct{}) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pgid := cmd.Process.Pid
	_ = syscall.Kill(-pgid, syscall.SIGTERM)

	timer := time.NewTimer(grace)
	defer timer.Stop()

	select {
	case <-exited:
		return
	case <-timer.C:
		_ = syscall.Kill(-pgid, syscall.SIGKILL)
	}
}
