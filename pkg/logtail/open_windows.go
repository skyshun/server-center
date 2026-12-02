//go:build windows

package logtail

import (
	"os"
	"syscall"
)

// openForTail opens a log file on Windows with FILE_SHARE_DELETE in addition to
// FILE_SHARE_READ|FILE_SHARE_WRITE so external log rotation (rename/unlink) succeeds
// while the tailer still holds the old handle.
func openForTail(path string) (*os.File, error) {
	pathPtr, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, err
	}
	shareMode := uint32(syscall.FILE_SHARE_READ | syscall.FILE_SHARE_WRITE | syscall.FILE_SHARE_DELETE)
	handle, err := syscall.CreateFile(
		pathPtr,
		syscall.GENERIC_READ,
		shareMode,
		nil,
		syscall.OPEN_EXISTING,
		syscall.FILE_ATTRIBUTE_NORMAL,
		0,
	)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(handle), path), nil
}
