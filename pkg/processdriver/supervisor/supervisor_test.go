package supervisor_test

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"server-center/pkg/processdriver"
	"server-center/pkg/processdriver/supervisor"
)

type fakeSupervisorServer struct {
	mu          sync.Mutex
	procs       map[string]map[string]any
	calls       []string
	reloadAdded []string
	reloadChg   []string
	reloadRem   []string
}

func newFakeSupervisorServer() *fakeSupervisorServer {
	return &fakeSupervisorServer{
		procs: map[string]map[string]any{
			"order-worker:order-worker_00": {
				"name":           "order-worker_00",
				"group":          "order-worker",
				"state":          20,
				"statename":      "RUNNING",
				"pid":            4321,
				"start":          1700000000,
				"now":            1700000300,
				"stdout_logfile": "/var/log/supervisor/order-worker_00.out.log",
				"stderr_logfile": "/var/log/supervisor/order-worker_00.err.log",
				"description":    "pid 4321, uptime 0:05:00",
			},
			"order-worker:order-worker_01": {
				"name":           "order-worker_01",
				"group":          "order-worker",
				"state":          0,
				"statename":      "STOPPED",
				"pid":            0,
				"start":          0,
				"now":            1700000300,
				"stdout_logfile": "/var/log/supervisor/order-worker_01.out.log",
				"stderr_logfile": "NONE",
				"description":    "Not started",
			},
		},
		reloadAdded: []string{"new-worker"},
		reloadChg:   []string{"order-worker"},
		reloadRem:   []string{"legacy-worker"},
	}
}

type xmlMethodCall struct {
	MethodName string `xml:"methodName"`
	Params     []struct {
		Value struct {
			String  string `xml:"string"`
			Boolean string `xml:"boolean"`
			Int     string `xml:"int"`
		} `xml:"value"`
	} `xml:"params>param"`
}

func (s *fakeSupervisorServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/RPC2" {
		http.NotFound(w, r)
		return
	}
	raw, _ := io.ReadAll(r.Body)
	var call xmlMethodCall
	if err := xml.Unmarshal(raw, &call); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	paramStr := func(idx int) string {
		if idx < len(call.Params) {
			return call.Params[idx].Value.String
		}
		return ""
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls = append(s.calls, call.MethodName+":"+paramStr(0))

	w.Header().Set("Content-Type", "text/xml")
	switch call.MethodName {
	case "supervisor.getState":
		writeXML(w, `<methodResponse><params><param><value><struct>
			<member><name>statecode</name><value><int>1</int></value></member>
			<member><name>statename</name><value><string>RUNNING</string></value></member>
		</struct></value></param></params></methodResponse>`)

	case "supervisor.getAllProcessInfo":
		var sb strings.Builder
		sb.WriteString(`<methodResponse><params><param><value><array><data>`)
		for _, p := range s.procs {
			sb.WriteString(renderProcStruct(p))
		}
		sb.WriteString(`</data></array></value></param></params></methodResponse>`)
		writeXML(w, sb.String())

	case "supervisor.getProcessInfo":
		name := paramStr(0)
		p, ok := s.procs[name]
		if !ok {
			writeFault(w, supervisor.FaultBadName, "BAD_NAME: "+name)
			return
		}
		writeXML(w, `<methodResponse><params><param>`+renderProcStruct(p)+`</param></params></methodResponse>`)

	case "supervisor.startProcess":
		name := paramStr(0)
		p, ok := s.procs[name]
		if !ok {
			writeFault(w, supervisor.FaultBadName, "BAD_NAME: "+name)
			return
		}
		if p["state"].(int) == 20 {
			writeFault(w, supervisor.FaultAlreadyStarted, "ALREADY_STARTED: "+name)
			return
		}
		p["state"] = 20
		p["statename"] = "RUNNING"
		p["pid"] = 5555
		p["start"] = 1700000250
		writeXML(w, `<methodResponse><params><param><value><boolean>1</boolean></value></param></params></methodResponse>`)

	case "supervisor.stopProcess":
		name := paramStr(0)
		p, ok := s.procs[name]
		if !ok {
			writeFault(w, supervisor.FaultBadName, "BAD_NAME: "+name)
			return
		}
		if p["state"].(int) != 20 {
			writeFault(w, supervisor.FaultNotRunning, "NOT_RUNNING: "+name)
			return
		}
		p["state"] = 0
		p["statename"] = "STOPPED"
		p["pid"] = 0
		writeXML(w, `<methodResponse><params><param><value><boolean>1</boolean></value></param></params></methodResponse>`)

	case "supervisor.startProcessGroup":
		group := paramStr(0)
		var sb strings.Builder
		sb.WriteString(`<methodResponse><params><param><value><array><data>`)
		matched := false
		for _, p := range s.procs {
			if p["group"] == group {
				matched = true
				p["state"] = 20
				p["statename"] = "RUNNING"
				p["pid"] = 6000
				sb.WriteString(fmt.Sprintf(`<value><struct>
					<member><name>name</name><value><string>%s</string></value></member>
					<member><name>group</name><value><string>%s</string></value></member>
					<member><name>status</name><value><int>80</int></value></member>
					<member><name>description</name><value><string>OK</string></value></member>
				</struct></value>`, p["name"], p["group"]))
			}
		}
		sb.WriteString(`</data></array></value></param></params></methodResponse>`)
		if !matched {
			writeFault(w, supervisor.FaultBadName, "BAD_NAME: "+group)
			return
		}
		writeXML(w, sb.String())

	case "supervisor.stopProcessGroup":
		group := paramStr(0)
		var sb strings.Builder
		sb.WriteString(`<methodResponse><params><param><value><array><data>`)
		matched := false
		for _, p := range s.procs {
			if p["group"] == group {
				matched = true
				status := supervisor.FaultSuccess
				desc := "OK"
				if p["state"].(int) != 20 {
					status = supervisor.FaultNotRunning
					desc = "NOT_RUNNING"
				} else {
					p["state"] = 0
					p["statename"] = "STOPPED"
					p["pid"] = 0
				}
				sb.WriteString(fmt.Sprintf(`<value><struct>
					<member><name>name</name><value><string>%s</string></value></member>
					<member><name>group</name><value><string>%s</string></value></member>
					<member><name>status</name><value><int>%d</int></value></member>
					<member><name>description</name><value><string>%s</string></value></member>
				</struct></value>`, p["name"], p["group"], status, desc))
			}
		}
		sb.WriteString(`</data></array></value></param></params></methodResponse>`)
		if !matched {
			writeFault(w, supervisor.FaultBadName, "BAD_NAME: "+group)
			return
		}
		writeXML(w, sb.String())

	case "supervisor.reloadConfig":
		renderList := func(items []string) string {
			var b strings.Builder
			b.WriteString(`<value><array><data>`)
			for _, it := range items {
				b.WriteString(`<value><string>` + it + `</string></value>`)
			}
			b.WriteString(`</data></array></value>`)
			return b.String()
		}
		writeXML(w, `<methodResponse><params><param><value><array><data><value><array><data>`+
			renderList(s.reloadAdded)+renderList(s.reloadChg)+renderList(s.reloadRem)+
			`</data></array></value></data></array></value></param></params></methodResponse>`)

	case "supervisor.addProcessGroup", "supervisor.removeProcessGroup":
		writeXML(w, `<methodResponse><params><param><value><boolean>1</boolean></value></param></params></methodResponse>`)

	default:
		writeFault(w, supervisor.FaultUnknownMethod, "UNKNOWN_METHOD: "+call.MethodName)
	}
}

func renderProcStruct(p map[string]any) string {
	return fmt.Sprintf(`<value><struct>
		<member><name>name</name><value><string>%s</string></value></member>
		<member><name>group</name><value><string>%s</string></value></member>
		<member><name>state</name><value><int>%d</int></value></member>
		<member><name>statename</name><value><string>%s</string></value></member>
		<member><name>pid</name><value><int>%d</int></value></member>
		<member><name>start</name><value><int>%d</int></value></member>
		<member><name>now</name><value><int>%d</int></value></member>
		<member><name>stdout_logfile</name><value><string>%s</string></value></member>
		<member><name>stderr_logfile</name><value><string>%s</string></value></member>
		<member><name>description</name><value><string>%s</string></value></member>
	</struct></value>`,
		p["name"], p["group"], p["state"], p["statename"], p["pid"],
		p["start"], p["now"], p["stdout_logfile"], p["stderr_logfile"], p["description"],
	)
}

func writeXML(w http.ResponseWriter, body string) {
	_, _ = io.WriteString(w, `<?xml version="1.0"?>`+body)
}

func writeFault(w http.ResponseWriter, code int, msg string) {
	writeXML(w, fmt.Sprintf(`<methodResponse><fault><value><struct>
		<member><name>faultCode</name><value><int>%d</int></value></member>
		<member><name>faultString</name><value><string>%s</string></value></member>
	</struct></value></fault></methodResponse>`, code, msg))
}

type pipeListener struct {
	ch      chan net.Conn
	closeCh chan struct{}
	once    sync.Once
}

func newPipeListener() *pipeListener {
	return &pipeListener{
		ch:      make(chan net.Conn, 8),
		closeCh: make(chan struct{}),
	}
}

func (l *pipeListener) DialContext(_ context.Context, _, _ string) (net.Conn, error) {
	c1, c2 := net.Pipe()
	select {
	case l.ch <- c1:
		return c2, nil
	case <-l.closeCh:
		_ = c1.Close()
		_ = c2.Close()
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Accept() (net.Conn, error) {
	select {
	case c := <-l.ch:
		return c, nil
	case <-l.closeCh:
		return nil, net.ErrClosed
	}
}

func (l *pipeListener) Close() error {
	l.once.Do(func() { close(l.closeCh) })
	return nil
}

type pipeAddr string

func (a pipeAddr) Network() string { return "unix" }
func (a pipeAddr) String() string  { return string(a) }

func (l *pipeListener) Addr() net.Addr { return pipeAddr("pipe-unix") }

func TestSupervisorDriverXMLRPCWorkflow(t *testing.T) {
	confDir := t.TempDir()

	ln := newPipeListener()
	defer ln.Close()

	fake := newFakeSupervisorServer()
	srv := &http.Server{Handler: fake}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer srv.Close()

	httpClient := &http.Client{
		Transport: &http.Transport{
			DialContext: ln.DialContext,
		},
	}

	ctx := context.Background()
	drv := supervisor.New(supervisor.Config{
		SocketPath: "/var/run/supervisor.sock",
		ConfDir:    confDir,
		HTTPClient: httpClient,
	})

	if drv.Name() != "supervisor" {
		t.Fatalf("unexpected driver name: %s", drv.Name())
	}
	if !drv.Available(ctx) {
		t.Fatalf("expected driver to be Available")
	}

	// List
	procs, err := drv.List(ctx)
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(procs) != 2 {
		t.Fatalf("expected 2 processes, got %d", len(procs))
	}
	if procs[0].FullName() != "order-worker:order-worker_00" || procs[0].State != processdriver.StateRunning || procs[0].UptimeSec != 300 {
		t.Fatalf("unexpected first process: %+v", procs[0])
	}
	if procs[1].FullName() != "order-worker:order-worker_01" || procs[1].State != processdriver.StateStopped {
		t.Fatalf("unexpected second process: %+v", procs[1])
	}

	// Start stopped process
	if err := drv.Start(ctx, "order-worker:order-worker_01", true); err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	// Starting an already-running process surfaces ALREADY_STARTED fault
	if err := drv.Start(ctx, "order-worker:order-worker_01", true); !supervisor.IsFault(err, supervisor.FaultAlreadyStarted) {
		t.Fatalf("expected FaultAlreadyStarted, got %v", err)
	}
	// Stop running process
	if err := drv.Stop(ctx, "order-worker:order-worker_01", true); err != nil {
		t.Fatalf("Stop failed: %v", err)
	}
	// Restart an already-stopped process should ignore NOT_RUNNING and succeed
	if err := drv.Restart(ctx, "order-worker:order-worker_01"); err != nil {
		t.Fatalf("Restart on stopped process failed: %v", err)
	}
	// Group restart wildcard
	if err := drv.Restart(ctx, "order-worker:*"); err != nil {
		t.Fatalf("Group Restart failed: %v", err)
	}

	// ResolveLogPath (direct full name, fallback short name, NONE stderr, nonexistent)
	stdoutPath, err := drv.ResolveLogPath(ctx, "order-worker:order-worker_00", "stdout")
	if err != nil || stdoutPath != "/var/log/supervisor/order-worker_00.out.log" {
		t.Fatalf("ResolveLogPath stdout failed: path=%q err=%v", stdoutPath, err)
	}
	stderrPath, err := drv.ResolveLogPath(ctx, "order-worker_00", "stderr")
	if err != nil || stderrPath != "/var/log/supervisor/order-worker_00.err.log" {
		t.Fatalf("ResolveLogPath fallback short name stderr failed: path=%q err=%v", stderrPath, err)
	}
	if _, err := drv.ResolveLogPath(ctx, "order-worker:order-worker_01", "stderr"); !errors.Is(err, processdriver.ErrLogNotConfigured) {
		t.Fatalf("expected ErrLogNotConfigured for NONE stderr, got %v", err)
	}
	if _, err := drv.ResolveLogPath(ctx, "nonexistent", "stdout"); !errors.Is(err, processdriver.ErrNotFound) {
		t.Fatalf("expected ErrNotFound for nonexistent process, got %v", err)
	}

	// WriteConfig + autoReload
	if err := drv.WriteConfig(ctx, "new-worker.conf", []byte("[program:new-worker]\ncommand=/bin/true\n"), true); err != nil {
		t.Fatalf("WriteConfig(autoReload=true) failed: %v", err)
	}
	written, err := os.ReadFile(filepath.Join(confDir, "new-worker.conf"))
	if err != nil || !strings.Contains(string(written), "[program:new-worker]") {
		t.Fatalf("expected written config file, err=%v", err)
	}

	// Verify Reload sequence
	added, changed, removed, err := drv.Reload(ctx)
	if err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if len(added) != 1 || added[0] != "new-worker" || len(changed) != 1 || changed[0] != "order-worker" || len(removed) != 1 || removed[0] != "legacy-worker" {
		t.Fatalf("unexpected reload diff: added=%v changed=%v removed=%v", added, changed, removed)
	}

	// Path traversal rejected before touching disk
	if err := drv.WriteConfig(ctx, "../evil.conf", []byte("x"), false); !errors.Is(err, processdriver.ErrInvalidConfigPath) {
		t.Fatalf("expected ErrInvalidConfigPath, got %v", err)
	}

	// Unavailable socket returns false
	deadDrv := supervisor.New(supervisor.Config{SocketPath: filepath.Join(confDir, "missing.sock")})
	if deadDrv.Available(ctx) {
		t.Fatalf("expected missing socket to report Available=false")
	}
}

func TestSupervisorDriverRealUnixSocket(t *testing.T) {
	sockDir, err := os.MkdirTemp("", "sc-sup-")
	if err != nil {
		t.Fatalf("MkdirTemp failed: %v", err)
	}
	defer os.RemoveAll(sockDir)

	sockPath := filepath.Join(sockDir, "s.sock")
	ln, err := net.Listen("unix", sockPath)
	if err != nil {
		t.Skipf("unix socket bind not permitted in current environment: %v", err)
	}
	defer ln.Close()

	srv := &http.Server{Handler: newFakeSupervisorServer()}
	go func() {
		_ = srv.Serve(ln)
	}()
	defer srv.Close()

	drv := supervisor.New(supervisor.Config{
		SocketPath: sockPath,
		ConfDir:    sockDir,
	})
	if !drv.Available(context.Background()) {
		t.Fatalf("expected real unix socket supervisor driver to be available")
	}
	procs, err := drv.List(context.Background())
	if err != nil || len(procs) != 2 {
		t.Fatalf("List over real unix socket failed: len=%d err=%v", len(procs), err)
	}
}
