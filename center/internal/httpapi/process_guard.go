package httpapi

import (
	"fmt"
	"strings"
)

// protectedSystemdOSUnits mirrors the Agent-side SystemdDriver critical OS unit guard so
// Center rejects dangerous actions immediately at the HTTP API boundary (even before old Agents upgrade).
var protectedSystemdOSUnits = map[string]struct{}{
	"sshd.service":           {},
	"ssh.service":            {},
	"dbus.service":           {},
	"dbus-broker.service":    {},
	"network.service":        {},
	"networkmanager.service": {},
	"networking.service":     {},
	"firewalld.service":      {},
	"iptables.service":       {},
	"ip6tables.service":      {},
	"nftables.service":       {},
	"ufw.service":            {},
	"polkit.service":         {},
	"auditd.service":         {},
	"rsyslog.service":        {},
	"syslog.service":         {},
	"crond.service":          {},
	"cron.service":           {},
	"lvm2-lvmetad.service":   {},
	"multipathd.service":     {},
	"rpcbind.service":        {},
}

// normalizeSystemdProgramName strips legacy Supervisor-style "group:" prefixes from systemd unit
// targets (e.g. "server:server-center.service" -> "server-center.service") while keeping wildcard
// group selectors ("app:*") intact.
func normalizeSystemdProgramName(driver, raw string) string {
	trimmed := strings.TrimSpace(raw)
	if !strings.EqualFold(strings.TrimSpace(driver), "systemd") || trimmed == "" {
		return trimmed
	}
	if strings.HasSuffix(trimmed, ":*") {
		return trimmed
	}
	if idx := strings.IndexByte(trimmed, ':'); idx > 0 {
		return strings.TrimSpace(trimmed[idx+1:])
	}
	return trimmed
}

func canonicalSystemdUnit(raw string) string {
	u := strings.ToLower(normalizeSystemdProgramName("systemd", raw))
	if u != "" && !strings.HasSuffix(u, ":*") && !strings.Contains(u, ".") {
		u += ".service"
	}
	return u
}

func isProtectedSystemdOSUnit(unit string) bool {
	u := canonicalSystemdUnit(unit)
	if _, ok := protectedSystemdOSUnits[u]; ok {
		return true
	}
	return strings.HasPrefix(u, "systemd-") ||
		strings.HasPrefix(u, "getty@") ||
		strings.HasPrefix(u, "serial-getty@") ||
		strings.HasPrefix(u, "user@")
}

func isPlatformSystemdUnit(unit string) bool {
	u := canonicalSystemdUnit(unit)
	return u == "server-agent.service" || u == "server-center.service"
}

// validateProcessActionSafety blocks destructive actions on critical OS and platform control units
// at the Control Center API layer to prevent accidental host lockout or node loss.
func validateProcessActionSafety(driver, action, programName string) error {
	if !strings.EqualFold(strings.TrimSpace(driver), "systemd") {
		return nil
	}
	act := strings.ToLower(strings.TrimSpace(action))
	unit := canonicalSystemdUnit(programName)
	if unit == "" || strings.HasSuffix(unit, ":*") {
		return nil
	}
	if isProtectedSystemdOSUnit(unit) && (act == "stop" || act == "restart") {
		return fmt.Errorf("受保护的系统核心服务 %s 禁止远程执行 %s 操作，请在宿主机终端谨慎处理", unit, strings.ToUpper(act))
	}
	if isPlatformSystemdUnit(unit) && act == "stop" {
		return fmt.Errorf("平台核心服务 %s 禁止远程停止（避免失联或中断控制面），如需刷新请使用重启或在宿主机操作", unit)
	}
	return nil
}

// validateProcessConfigSafety blocks overwriting or deleting critical OS or platform systemd unit files.
func validateProcessConfigSafety(driver, fileName string) error {
	if !strings.EqualFold(strings.TrimSpace(driver), "systemd") {
		return nil
	}
	unit := canonicalSystemdUnit(fileName)
	if isProtectedSystemdOSUnit(unit) || isPlatformSystemdUnit(unit) {
		return fmt.Errorf("受保护的系统/平台核心服务 %s 禁止通过远程托管配置覆盖或删除", unit)
	}
	return nil
}
