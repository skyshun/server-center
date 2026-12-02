//go:build !windows

package logtail

import "os"

func openForTail(path string) (*os.File, error) {
	return os.Open(path)
}
