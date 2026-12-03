package procmgr

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"server-center/pkg/processdriver"
	scv1 "server-center/proto/gen/go/servercenter/v1"
)

const defaultCommandTimeout = 30 * time.Second

// Manager manages registered ProcessDriver instances and executes PROC_* commands.
type Manager struct {
	mu      sync.RWMutex
	drivers map[string]processdriver.ProcessDriver
	order   []string
}

// New creates a Manager pre-registered with the provided ProcessDriver instances.
func New(drivers ...processdriver.ProcessDriver) *Manager {
	m := &Manager{
		drivers: make(map[string]processdriver.ProcessDriver),
	}
	for _, d := range drivers {
		m.Register(d)
	}
	return m
}

// Register adds or replaces a ProcessDriver by its Name().
func (m *Manager) Register(d processdriver.ProcessDriver) {
	if d == nil {
		return
	}
	name := strings.ToLower(strings.TrimSpace(d.Name()))
	if name == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, exists := m.drivers[name]; !exists {
		m.order = append(m.order, name)
	}
	m.drivers[name] = d
}

// AvailableDrivers returns the sorted names of currently available drivers on this host.
func (m *Manager) AvailableDrivers(ctx context.Context) []string {
	m.mu.RLock()
	drivers := make([]processdriver.ProcessDriver, 0, len(m.order))
	for _, name := range m.order {
		drivers = append(drivers, m.drivers[name])
	}
	m.mu.RUnlock()

	var avail []string
	for _, d := range drivers {
		if d.Available(ctx) {
			avail = append(avail, d.Name())
		}
	}
	sort.Strings(avail)
	return avail
}

// ListAllProto aggregates managed processes across all available drivers as protobuf ProcessInfo entries.
func (m *Manager) ListAllProto(ctx context.Context) []*scv1.ProcessInfo {
	m.mu.RLock()
	drivers := make([]processdriver.ProcessDriver, 0, len(m.order))
	for _, name := range m.order {
		drivers = append(drivers, m.drivers[name])
	}
	m.mu.RUnlock()

	var out []*scv1.ProcessInfo
	for _, d := range drivers {
		if !d.Available(ctx) {
			continue
		}
		procs, err := d.List(ctx)
		if err != nil {
			continue
		}
		for _, p := range procs {
			out = append(out, ToProto(p))
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Driver != out[j].Driver {
			return out[i].Driver < out[j].Driver
		}
		if out[i].Group != out[j].Group {
			return out[i].Group < out[j].Group
		}
		return out[i].Name < out[j].Name
	})
	return out
}

// RunningCount returns the number of currently RUNNING managed processes across available drivers.
func (m *Manager) RunningCount(ctx context.Context) int32 {
	procs := m.ListAllProto(ctx)
	var count int32
	for _, p := range procs {
		if p.State == scv1.ProcessState_PROCESS_STATE_RUNNING {
			count++
		}
	}
	return count
}

// ResolveLogPath resolves a host stdout/stderr logfile path via the selected (or default) ProcessDriver.
func (m *Manager) ResolveLogPath(ctx context.Context, driverName, programName, stream string) (string, error) {
	drv, err := m.selectDriver(ctx, driverName)
	if err != nil {
		return "", err
	}
	return drv.ResolveLogPath(ctx, programName, stream)
}

// DeleteConfigSentinel is passed in ProcessActionTarget.ProgramName with COMMAND_ACTION_PROC_WRITE_CONF
// to safely remove a managed remote config file and immediately trigger driver Reload.
const DeleteConfigSentinel = "__DELETE_CONF__"

// ExecuteCommand executes a PROC_* CommandRequest and returns a CommandResult with an updated process snapshot.
func (m *Manager) ExecuteCommand(ctx context.Context, req *scv1.CommandRequest) *scv1.CommandResult {
	res := &scv1.CommandResult{
		CommandId: req.GetCommandId(),
		TaskId:    req.GetTaskId(),
	}

	timeout := defaultCommandTimeout
	if req.GetTimeoutSec() > 0 {
		timeout = time.Duration(req.GetTimeoutSec()) * time.Second
	}
	execCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	target := req.GetProcTarget()
	if req.GetAction() == scv1.CommandAction_COMMAND_ACTION_PROC_LIST {
		res.Status = scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED
		res.Message = "process list refreshed"
		res.Processes = m.ListAllProto(execCtx)
		return res
	}

	if target == nil {
		res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
		res.ExitCode = 1
		res.Message = "missing proc_target payload"
		return res
	}

	drv, err := m.selectDriver(execCtx, target.GetDriver())
	if err != nil {
		res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
		res.ExitCode = 1
		res.Message = err.Error()
		return res
	}

	var output string
	switch req.GetAction() {
	case scv1.CommandAction_COMMAND_ACTION_PROC_START:
		err = drv.Start(execCtx, target.GetProgramName(), true)
		output = fmt.Sprintf("started %s via %s", target.GetProgramName(), drv.Name())
	case scv1.CommandAction_COMMAND_ACTION_PROC_STOP:
		err = drv.Stop(execCtx, target.GetProgramName(), true)
		output = fmt.Sprintf("stopped %s via %s", target.GetProgramName(), drv.Name())
	case scv1.CommandAction_COMMAND_ACTION_PROC_RESTART:
		err = drv.Restart(execCtx, target.GetProgramName())
		output = fmt.Sprintf("restarted %s via %s", target.GetProgramName(), drv.Name())
	case scv1.CommandAction_COMMAND_ACTION_PROC_RELOAD:
		var added, changed, removed []string
		added, changed, removed, err = drv.Reload(execCtx)
		output = fmt.Sprintf("reloaded via %s (added=%v changed=%v removed=%v)", drv.Name(), added, changed, removed)
	case scv1.CommandAction_COMMAND_ACTION_PROC_WRITE_CONF:
		if target.GetProgramName() == DeleteConfigSentinel {
			err = drv.DeleteConfig(execCtx, target.GetConfigName(), true)
			output = fmt.Sprintf("deleted config %s and reloaded via %s", target.GetConfigName(), drv.Name())
		} else {
			err = drv.WriteConfig(execCtx, target.GetConfigName(), []byte(target.GetConfigContent()), true)
			output = fmt.Sprintf("wrote config %s and reloaded via %s", target.GetConfigName(), drv.Name())
		}
	default:
		res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
		res.ExitCode = 1
		res.Message = fmt.Sprintf("unsupported process action: %s", req.GetAction().String())
		return res
	}

	// Always attach latest process snapshot for immediate UI reconciliation.
	res.Processes = m.ListAllProto(ctx)

	if err != nil {
		res.ExitCode = 1
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(execCtx.Err(), context.DeadlineExceeded) {
			res.Status = scv1.CommandStatus_COMMAND_STATUS_TIMEOUT
		} else {
			res.Status = scv1.CommandStatus_COMMAND_STATUS_FAILED
		}
		res.Message = err.Error()
		return res
	}

	res.Status = scv1.CommandStatus_COMMAND_STATUS_SUCCEEDED
	res.Message = "ok"
	res.Output = output
	return res
}

func (m *Manager) selectDriver(ctx context.Context, name string) (processdriver.ProcessDriver, error) {
	name = strings.ToLower(strings.TrimSpace(name))
	m.mu.RLock()
	defer m.mu.RUnlock()

	if name != "" {
		drv, ok := m.drivers[name]
		if !ok {
			return nil, fmt.Errorf("%w: driver %q not registered", processdriver.ErrUnavailable, name)
		}
		if !drv.Available(ctx) {
			return nil, fmt.Errorf("%w: driver %q unavailable", processdriver.ErrUnavailable, name)
		}
		return drv, nil
	}

	for _, key := range m.order {
		drv := m.drivers[key]
		if drv.Available(ctx) {
			return drv, nil
		}
	}
	return nil, fmt.Errorf("%w: no available process driver", processdriver.ErrUnavailable)
}

// ToProto converts processdriver.Process to protobuf scv1.ProcessInfo.
func ToProto(p processdriver.Process) *scv1.ProcessInfo {
	return &scv1.ProcessInfo{
		Driver:        p.Driver,
		Name:          p.Name,
		Group:         p.Group,
		State:         stateToProto(p.State),
		Pid:           p.PID,
		UptimeSec:     p.UptimeSec,
		CpuPercent:    p.CPUPercent,
		RssBytes:      p.RSSBytes,
		StdoutLogfile: p.StdoutLogfile,
		StderrLogfile: p.StderrLogfile,
		Description:   p.Description,
	}
}

func stateToProto(s processdriver.State) scv1.ProcessState {
	switch s {
	case processdriver.StateStopped:
		return scv1.ProcessState_PROCESS_STATE_STOPPED
	case processdriver.StateStarting:
		return scv1.ProcessState_PROCESS_STATE_STARTING
	case processdriver.StateRunning:
		return scv1.ProcessState_PROCESS_STATE_RUNNING
	case processdriver.StateBackoff:
		return scv1.ProcessState_PROCESS_STATE_BACKOFF
	case processdriver.StateStopping:
		return scv1.ProcessState_PROCESS_STATE_STOPPING
	case processdriver.StateExited:
		return scv1.ProcessState_PROCESS_STATE_EXITED
	case processdriver.StateFatal:
		return scv1.ProcessState_PROCESS_STATE_FATAL
	default:
		return scv1.ProcessState_PROCESS_STATE_UNKNOWN
	}
}
