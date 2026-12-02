package version

import (
	"fmt"
	"runtime"
)

// Build-time metadata injected via -ldflags "-X server-center/pkg/version.Version=..."
var (
	Version   = "v1.0.0"
	GitCommit = "unknown"
	BuildTime = "unknown"
)

// Info describes runtime and build version metadata.
type Info struct {
	Version   string `json:"version"`
	GitCommit string `json:"git_commit"`
	BuildTime string `json:"build_time"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
}

// Get returns structured build and runtime version information.
func Get() Info {
	return Info{
		Version:   Version,
		GitCommit: GitCommit,
		BuildTime: BuildTime,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}
}

// String returns a concise human-readable version banner.
func String() string {
	return fmt.Sprintf("%s (commit=%s, built=%s, %s %s/%s)",
		Version, GitCommit, BuildTime, runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
