#!/usr/bin/env bash
set -euo pipefail

# Server Center Node Agent production installer for CentOS 7/8/Rocky/Alma & Ubuntu 20.04/22.04/24.04.
# Target nodes require ZERO inbound firewall ports (reverse gRPC / WSS tunnel).
#
# Usage:
#   sudo ./install-agent.sh \
#     --binary ./dist/server-agent-linux-amd64 \
#     --grpc-addr ops.example.com:9090 \
#     --token bt_xxxxxxxxxxxxxxxx \
#     [--ws-url wss://ops.example.com/grpc-ws] \
#     [--env prod]

BINARY_PATH=""
GRPC_ADDR=""
WS_URL=""
BOOTSTRAP_TOKEN=""
ENV_LABEL="prod"
TLS_ENABLED="false"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary) BINARY_PATH="$2"; shift 2 ;;
    --grpc-addr) GRPC_ADDR="$2"; shift 2 ;;
    --ws-url) WS_URL="$2"; shift 2 ;;
    --token) BOOTSTRAP_TOKEN="$2"; shift 2 ;;
    --env) ENV_LABEL="$2"; shift 2 ;;
    --tls) TLS_ENABLED="true"; shift ;;
    -h|--help)
      echo "Usage: sudo $0 --binary <server-agent> --grpc-addr <host:9090> --token <bt_xxx> [--ws-url wss://.../grpc-ws] [--env prod] [--tls]"
      exit 0
      ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done

if [[ "${EUID}" -ne 0 ]]; then
  echo "ERROR: Please run as root (sudo)." >&2
  exit 1
fi

if [[ -z "${BINARY_PATH}" || ! -f "${BINARY_PATH}" ]]; then
  echo "ERROR: --binary path is required and must exist." >&2
  exit 1
fi

if [[ -z "${GRPC_ADDR}" || -z "${BOOTSTRAP_TOKEN}" ]]; then
  echo "ERROR: --grpc-addr and --token are required." >&2
  exit 1
fi

# Auto-detect Supervisor socket & conf.d conventions across CentOS/Rocky vs Ubuntu/Debian.
SUP_CONF_DIR="/etc/supervisor/conf.d"
SUP_CONF_EXT=".conf"
SUP_SOCK="/var/run/supervisor.sock"
if [[ -d /etc/supervisord.d ]]; then
  SUP_CONF_DIR="/etc/supervisord.d"
  SUP_CONF_EXT=".ini"
  if [[ -S /var/run/supervisor/supervisor.sock ]]; then
    SUP_SOCK="/var/run/supervisor/supervisor.sock"
  fi
fi

echo "==> [1/4] Creating Agent directories..."
mkdir -p /etc/server-agent /var/lib/server-agent
chmod 0700 /var/lib/server-agent

echo "==> [2/4] Installing /usr/local/bin/server-agent..."
install -m 0755 "${BINARY_PATH}" /usr/local/bin/server-agent

echo "==> [3/4] Writing /etc/server-agent/agent.yaml (supervisor conf_dir=${SUP_CONF_DIR})..."
cat >/etc/server-agent/agent.yaml <<EOF
center:
  grpc_addr: "${GRPC_ADDR}"
  tls_enabled: ${TLS_ENABLED}
  ws_fallback_url: "${WS_URL}"
  bootstrap_token: "${BOOTSTRAP_TOKEN}"
  dial_timeout_sec: 10
node:
  disk_path: "/"
  labels:
    env: "${ENV_LABEL}"
    os_family: "linux"
storage:
  bolt_path: "/var/lib/server-agent/agent.db"
supervisor:
  enabled: true
  socket_path: "${SUP_SOCK}"
  conf_dir: "${SUP_CONF_DIR}"
  conf_ext: "${SUP_CONF_EXT}"
systemd:
  enabled: true
  unit_dir: "/etc/systemd/system"
mock:
  enabled: false
log_tail:
  max_streams: 8
  idle_ttl_sec: 1800
EOF
chmod 0600 /etc/server-agent/agent.yaml

echo "==> [4/4] Installing systemd unit (KillMode=process, Restart=always)..."
if [[ -f "${DEPLOY_DIR}/systemd/server-agent.service" ]]; then
  cp "${DEPLOY_DIR}/systemd/server-agent.service" /etc/systemd/system/server-agent.service
else
  cat >/etc/systemd/system/server-agent.service <<'EOF'
[Unit]
Description=Server Center Node Agent
After=network-online.target supervisord.service supervisor.service
Wants=network-online.target

[Service]
Type=simple
User=root
WorkingDirectory=/var/lib/server-agent
ExecStart=/usr/local/bin/server-agent -config /etc/server-agent/agent.yaml
Restart=always
RestartSec=2s
KillMode=process
LimitNOFILE=65535
MemoryHigh=40M
MemoryMax=80M
StandardOutput=journal
StandardError=journal

[Install]
WantedBy=multi-user.target
EOF
fi

# CentOS 7 (systemd < 231, cgroup v1) does not support MemoryHigh/MemoryMax; map cleanly to MemoryLimit.
SYSTEMD_VER="$(systemctl --version 2>/dev/null | head -n 1 | awk '{print $2}' || echo 0)"
if [[ "${SYSTEMD_VER}" =~ ^[0-9]+$ ]] && (( SYSTEMD_VER > 0 && SYSTEMD_VER < 231 )); then
  sed -i '/^MemoryHigh=/d; s/^MemoryMax=/MemoryLimit=/' /etc/systemd/system/server-agent.service
fi

systemctl daemon-reload
systemctl enable --now server-agent
systemctl --no-pager --full status server-agent || true

echo ""
echo "Agent installed! Verify live logs & memory footprint:"
echo "  journalctl -u server-agent -f"
echo "  ps -o pid,rss,vsz,comm -C server-agent"
