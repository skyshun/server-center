package httpapi

import "testing"

func TestNormalizeSystemdProgramNameAndSafetyGuards(t *testing.T) {
	cases := []struct {
		driver string
		in     string
		want   string
	}{
		{"systemd", "server:server-center.service", "server-center.service"},
		{"systemd", "server-center.service", "server-center.service"},
		{"systemd", "app:*", "app:*"},
		{"supervisor", "workers:order-worker", "workers:order-worker"},
		{"mock", "demo:api", "demo:api"},
	}
	for _, tc := range cases {
		if got := normalizeSystemdProgramName(tc.driver, tc.in); got != tc.want {
			t.Fatalf("normalizeSystemdProgramName(%q, %q) = %q, want %q", tc.driver, tc.in, got, tc.want)
		}
	}

	// Critical OS units: block stop and restart.
	if err := validateProcessActionSafety("systemd", "stop", "sshd.service"); err == nil {
		t.Fatalf("expected stop sshd.service blocked")
	}
	if err := validateProcessActionSafety("systemd", "restart", "sshd.service"); err == nil {
		t.Fatalf("expected restart sshd.service blocked")
	}
	if err := validateProcessActionSafety("systemd", "stop", "systemd:systemd-journald.service"); err == nil {
		t.Fatalf("expected stop systemd-journald.service blocked")
	}

	// Platform core units: block stop, allow restart.
	if err := validateProcessActionSafety("systemd", "stop", "server:server-center.service"); err == nil {
		t.Fatalf("expected stop server-center.service blocked")
	}
	if err := validateProcessActionSafety("systemd", "stop", "server-agent.service"); err == nil {
		t.Fatalf("expected stop server-agent.service blocked")
	}
	if err := validateProcessActionSafety("systemd", "restart", "server:server-center.service"); err != nil {
		t.Fatalf("expected restart server-center.service allowed, got %v", err)
	}
	if err := validateProcessActionSafety("systemd", "restart", "server-agent.service"); err != nil {
		t.Fatalf("expected restart server-agent.service allowed, got %v", err)
	}

	// Normal application systemd units: allow stop and restart.
	if err := validateProcessActionSafety("systemd", "stop", "nginx.service"); err != nil {
		t.Fatalf("expected stop nginx.service allowed, got %v", err)
	}
	if err := validateProcessActionSafety("systemd", "restart", "my-app.service"); err != nil {
		t.Fatalf("expected restart my-app.service allowed, got %v", err)
	}

	// Config guards: block protected OS & platform units, allow normal units.
	if err := validateProcessConfigSafety("systemd", "sshd.service"); err == nil {
		t.Fatalf("expected sshd.service config overwrite blocked")
	}
	if err := validateProcessConfigSafety("systemd", "server-agent.service"); err == nil {
		t.Fatalf("expected server-agent.service config overwrite blocked")
	}
	if err := validateProcessConfigSafety("systemd", "my-app.service"); err != nil {
		t.Fatalf("expected my-app.service config allowed, got %v", err)
	}
}
