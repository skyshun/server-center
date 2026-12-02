//go:build windows

package procgroup

import (
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"
	"unsafe"

	"golang.org/x/sys/windows"
	"golang.org/x/text/encoding/simplifiedchinese"
)

// normalizeOutputUTF8 ensures subprocess output is valid UTF-8 (required by Protobuf string fields).
// On Chinese Windows hosts where cmd.exe writes GBK/CP936 bytes, non-UTF8 output is decoded via GB18030.
func normalizeOutputUTF8(s string) string {
	if s == "" || utf8.ValidString(s) {
		return s
	}
	if decoded, err := simplifiedchinese.GB18030.NewDecoder().String(s); err == nil && utf8.ValidString(decoded) {
		return decoded
	}
	return strings.ToValidUTF8(s, "\uFFFD")
}

func configureProcGroup(cmd *exec.Cmd, rawShellCmd, _ string) error {
	attr := &syscall.SysProcAttr{
		CreationFlags: syscall.CREATE_NEW_PROCESS_GROUP,
	}
	if rawShellCmd != "" {
		attr.CmdLine = `cmd /C ` + rawShellCmd
	}
	cmd.SysProcAttr = attr
	return nil
}

type procGroupHandle struct {
	mu  sync.Mutex
	job windows.Handle
}

// attachProcGroup creates a Windows Job Object with JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
// and assigns the started process to it so the entire descendant tree is guaranteed to exit.
func attachProcGroup(cmd *exec.Cmd) *procGroupHandle {
	h := &procGroupHandle{}
	if cmd == nil || cmd.Process == nil {
		return h
	}

	job, err := windows.CreateJobObject(nil, nil)
	if err != nil {
		return h
	}

	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{
		BasicLimitInformation: windows.JOBOBJECT_BASIC_LIMIT_INFORMATION{
			LimitFlags: windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
		},
	}
	if _, err := windows.SetInformationJobObject(
		job,
		windows.JobObjectExtendedLimitInformation,
		uintptr(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
	); err != nil {
		_ = windows.CloseHandle(job)
		return h
	}

	procHandle, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(cmd.Process.Pid))
	if err != nil {
		_ = windows.CloseHandle(job)
		return h
	}
	defer func() { _ = windows.CloseHandle(procHandle) }()

	if err := windows.AssignProcessToJobObject(job, procHandle); err != nil {
		_ = windows.CloseHandle(job)
		return h
	}

	h.job = job
	return h
}

func (h *procGroupHandle) Close() {
	if h == nil {
		return
	}
	h.mu.Lock()
	job := h.job
	h.job = 0
	h.mu.Unlock()
	if job != 0 {
		_ = windows.CloseHandle(job)
	}
}

// Terminate terminates the entire Windows child process tree via taskkill /T followed by
// Windows Job Object hard termination (TerminateJobObject) and taskkill /T /F fallback.
func (h *procGroupHandle) Terminate(cmd *exec.Cmd, grace time.Duration, exited <-chan struct{}) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	pidStr := strconv.Itoa(cmd.Process.Pid)

	// Phase 1: gentle tree termination attempt
	_ = exec.Command("taskkill", "/T", "/PID", pidStr).Run()

	if grace > 0 {
		if grace > 500*time.Millisecond {
			grace = 500 * time.Millisecond
		}
		timer := time.NewTimer(grace)
		defer timer.Stop()
		select {
		case <-exited:
			return
		case <-timer.C:
		}
	}

	// Phase 2: force-kill entire process tree via Job Object (atomic kernel-level tree kill)
	h.mu.Lock()
	job := h.job
	h.job = 0
	h.mu.Unlock()
	if job != 0 {
		_ = windows.TerminateJobObject(job, 1)
		_ = windows.CloseHandle(job)
	}

	// Fallback force-kill if Job Object attachment was unavailable
	_ = exec.Command("taskkill", "/T", "/F", "/PID", pidStr).Run()
	_ = cmd.Process.Kill()
}
