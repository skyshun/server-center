#!/usr/bin/env bash
set -euo pipefail

# Server Center (Control Plane) production installer for CentOS 7/8/Rocky/Alma & Ubuntu 20.04/22.04/24.04.
# Usage:
#   sudo ./install-center.sh --binary ./dist/server-center-linux-amd64 [--public-url https://ops.example.com]

BINARY_PATH=""
PUBLIC_URL="http://127.0.0.1:8080"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEPLOY_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --binary) BINARY_PATH="$2"; shift 2 ;;
    --public-url) PUBLIC_URL="$2"; shift 2 ;;
    -h|--help)
      echo "Usage: sudo $0 --binary <path-to-server-center-linux-amd64> [--public-url https://ops.example.com]"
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

echo "==> [1/5] Creating system user & directories..."
id -u servercenter &>/dev/null || useradd -r -s /sbin/nologin servercenter
mkdir -p /opt/server-center/bin /opt/server-center/data /opt/server-center/releases /etc/server-center

echo "==> [2/5] Installing server-center binary..."
install -m 0755 "${BINARY_PATH}" /opt/server-center/bin/server-center

echo "==> [3/5] Initializing configuration & secrets..."
if [[ ! -f /etc/server-center/center.env ]]; then
  MASTER_KEY="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  JWT_SECRET="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
  cat >/etc/server-center/center.env <<EOF
SC_MASTER_KEY=${MASTER_KEY}
SC_JWT_SECRET=${JWT_SECRET}
SC_PUBLIC_BASE_URL=${PUBLIC_URL}
EOF
  chmod 0600 /etc/server-center/center.env
fi

if [[ ! -f /etc/server-center/center.yaml ]]; then
  if [[ -f "${DEPLOY_DIR}/config/center.example.yaml" ]]; then
    cp "${DEPLOY_DIR}/config/center.example.yaml" /etc/server-center/center.yaml
  else
    cat >/etc/server-center/center.yaml <<EOF
server:
  http_addr: "127.0.0.1:8080"
  grpc_addr: "0.0.0.0:9090"
  public_base_url: "${PUBLIC_URL}"
  releases_dir: "/opt/server-center/releases"
database:
  driver: "sqlite"
  dsn: "/opt/server-center/data/center.db"
EOF
  fi
  chmod 0640 /etc/server-center/center.yaml
fi

chown -R servercenter:servercenter /opt/server-center /etc/server-center

echo "==> [4/5] Installing systemd service..."
if [[ -f "${DEPLOY_DIR}/systemd/server-center.service" ]]; then
  cp "${DEPLOY_DIR}/systemd/server-center.service" /etc/systemd/system/server-center.service
else
  echo "ERROR: Missing deploy/systemd/server-center.service" >&2
  exit 1
fi

systemctl daemon-reload
systemctl enable --now server-center

echo "==> [5/5] Done! Checking service status..."
systemctl --no-pager --full status server-center || true

echo ""
echo "Next steps:"
echo "  1. Configure Nginx TLS gateway using deploy/nginx/server-center.conf"
echo "  2. Firewall (CentOS): firewall-cmd --permanent --add-service=https --add-port=9090/tcp && firewall-cmd --reload"
echo "     Firewall (Ubuntu): ufw allow 443/tcp && ufw allow 9090/tcp"
echo "  3. Logs: journalctl -u server-center -f"
