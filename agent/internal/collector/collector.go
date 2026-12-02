package collector

import (
	"context"
	"net"
	"os"
	"runtime"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
	"github.com/shirou/gopsutil/v4/host"
	"github.com/shirou/gopsutil/v4/load"
	"github.com/shirou/gopsutil/v4/mem"
	gnet "github.com/shirou/gopsutil/v4/net"
	"github.com/shirou/gopsutil/v4/process"

	"server-center/pkg/version"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

// Collector gathers host static profile, live system telemetry, and Agent self RSS metrics via gopsutil/v4.
type Collector struct {
	diskPath         string
	hostnameOverride string

	mu        sync.Mutex
	lastNetAt time.Time
	lastNetRx uint64
	lastNetTx uint64
	selfProc  *process.Process
}

// New creates a host metrics Collector targeting diskPath (defaults to "/" on Unix and "C:\\" on Windows).
func New(diskPath, hostnameOverride string) *Collector {
	diskPath = strings.TrimSpace(diskPath)
	if diskPath == "" {
		if runtime.GOOS == "windows" {
			diskPath = `C:\`
		} else {
			diskPath = "/"
		}
	}
	selfProc, _ := process.NewProcess(int32(os.Getpid()))
	return &Collector{
		diskPath:         diskPath,
		hostnameOverride: strings.TrimSpace(hostnameOverride),
		selfProc:         selfProc,
	}
}

// HostInfo collects static host identification and hardware specs for RegisterNode.
func (c *Collector) HostInfo(ctx context.Context, drivers []string) *scv1.HostInfo {
	info := &scv1.HostInfo{
		Os:           runtime.GOOS,
		Arch:         runtime.GOARCH,
		CpuCores:     int32(runtime.NumCPU()),
		AgentVersion: version.Version,
		IpAddrs:      collectIPAddrs(),
		Drivers:      append([]string(nil), drivers...),
	}

	if h, err := os.Hostname(); err == nil {
		info.Hostname = h
	}
	if c.hostnameOverride != "" {
		info.Hostname = c.hostnameOverride
	}

	if hi, err := host.InfoWithContext(ctx); err == nil && hi != nil {
		if info.Hostname == "" {
			info.Hostname = hi.Hostname
		}
		info.Platform = hi.Platform
		info.PlatformVersion = hi.PlatformVersion
		info.KernelVersion = hi.KernelVersion
	}

	if vm, err := mem.VirtualMemoryWithContext(ctx); err == nil && vm != nil {
		info.MemTotalBytes = vm.Total
	}
	if du, err := disk.UsageWithContext(ctx, c.diskPath); err == nil && du != nil {
		info.DiskTotalBytes = du.Total
	}
	return info
}

// CollectMetrics samples CPU, memory, disk, load average, network RX/TX rates, and attaches process snapshots.
func (c *Collector) CollectMetrics(ctx context.Context, nodeID string, procs []*scv1.ProcessInfo) (*scv1.MetricsReport, error) {
	now := time.Now()
	report := &scv1.MetricsReport{
		NodeId:        nodeID,
		CollectedAtMs: now.UnixMilli(),
		Processes:     procs,
	}

	if pcts, err := cpu.PercentWithContext(ctx, 0, false); err == nil && len(pcts) > 0 {
		report.CpuUsagePct = clampPct(pcts[0])
	}

	if vm, err := mem.VirtualMemoryWithContext(ctx); err == nil && vm != nil {
		report.MemUsagePct = clampPct(vm.UsedPercent)
		report.MemUsedBytes = vm.Used
	}

	if du, err := disk.UsageWithContext(ctx, c.diskPath); err == nil && du != nil {
		report.DiskUsagePct = clampPct(du.UsedPercent)
		report.DiskUsedBytes = du.Used
	}

	if avg, err := load.AvgWithContext(ctx); err == nil && avg != nil {
		report.Load1 = avg.Load1
		report.Load5 = avg.Load5
		report.Load15 = avg.Load15
	}

	rxRate, txRate := c.sampleNetRates(ctx, now)
	report.NetRxBytesSec = rxRate
	report.NetTxBytesSec = txRate

	return report, nil
}

// Load1 returns the host 1-minute load average (or 0 if unsupported on the current OS).
func (c *Collector) Load1(ctx context.Context) float64 {
	avg, err := load.AvgWithContext(ctx)
	if err != nil || avg == nil {
		return 0
	}
	return avg.Load1
}

// AgentRSSBytes returns the current server-agent process resident memory size in bytes.
func (c *Collector) AgentRSSBytes(ctx context.Context) uint64 {
	c.mu.Lock()
	p := c.selfProc
	c.mu.Unlock()

	if p != nil {
		if mi, err := p.MemoryInfoWithContext(ctx); err == nil && mi != nil && mi.RSS > 0 {
			return mi.RSS
		}
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	return ms.Sys
}

func (c *Collector) sampleNetRates(ctx context.Context, now time.Time) (rxRate, txRate uint64) {
	counters, err := gnet.IOCountersWithContext(ctx, false)
	if err != nil || len(counters) == 0 {
		return 0, 0
	}
	curRx := counters[0].BytesRecv
	curTx := counters[0].BytesSent

	c.mu.Lock()
	defer c.mu.Unlock()

	if !c.lastNetAt.IsZero() {
		elapsed := now.Sub(c.lastNetAt).Seconds()
		if elapsed > 0.05 {
			if curRx >= c.lastNetRx {
				rxRate = uint64(float64(curRx-c.lastNetRx) / elapsed)
			}
			if curTx >= c.lastNetTx {
				txRate = uint64(float64(curTx-c.lastNetTx) / elapsed)
			}
		}
	}
	c.lastNetAt = now
	c.lastNetRx = curRx
	c.lastNetTx = curTx
	return rxRate, txRate
}

func collectIPAddrs() []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	seen := make(map[string]struct{})
	var ips []string
	for _, iface := range ifaces {
		if iface.Flags&net.FlagUp == 0 || iface.Flags&net.FlagLoopback != 0 {
			continue
		}
		addrs, err := iface.Addrs()
		if err != nil {
			continue
		}
		for _, a := range addrs {
			var ip net.IP
			switch v := a.(type) {
			case *net.IPNet:
				ip = v.IP
			case *net.IPAddr:
				ip = v.IP
			}
			if ip == nil || ip.IsLoopback() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() {
				continue
			}
			s := ip.String()
			if _, ok := seen[s]; !ok {
				seen[s] = struct{}{}
				ips = append(ips, s)
			}
		}
	}
	sort.Strings(ips)
	return ips
}

func clampPct(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 100 {
		return 100
	}
	return v
}
