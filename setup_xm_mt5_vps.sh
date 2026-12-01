#!/usr/bin/env bash
# ==============================================================================
# PORT 5059 - ISOLATED 24/7 XM MT5 WEB-VNC SETUP FOR HOSTINGER KVM2 VPS
# - Leaves Ports 5050..5059 & CyberPanel 8090 100% untouched
# - Runs MetaTrader 5 inside an isolated Docker container on Web-VNC port 6081
# - Auto-installs SyndicateBridgeEA.mq5 into MQL5/Experts/
# ==============================================================================
set -euo pipefail

CONTAINER_NAME="xm_mt5_5059"
VNC_PORT="6081"
MT5_ROOT="/var/www/xm_mt5_5059"
CONFIG_DIR="${MT5_ROOT}/config"
CRED_FILE="${MT5_ROOT}/vnc_credentials.txt"
EA_SRC="/var/www/agents_team_5059/SyndicateBridgeEA.mq5"
VNC_USER="${VNC_USER:-admin}"

echo "=================================================================="
echo " Setting up Isolated 24/7 XM MT5 Terminal for Port 5059 (Port ${VNC_PORT})"
echo "=================================================================="

mkdir -p "${CONFIG_DIR}"

# 1. Generate or reuse persistent Web-VNC password
if [[ -n "${VNC_PASS:-}" ]]; then
    PASS_VAL="${VNC_PASS}"
elif [[ -f "${CRED_FILE}" ]]; then
    PASS_VAL="$(grep '^PASSWORD=' "${CRED_FILE}" | head -n1 | cut -d'=' -f2- || true)"
fi
if [[ -z "${PASS_VAL:-}" ]]; then
    PASS_VAL="Xm5059_$(tr -dc 'A-Za-z0-9' </dev/urandom | head -c 10 || echo 'Syndicate99')"
fi

cat > "${CRED_FILE}" <<EOF
CUSTOM_USER=${VNC_USER}
PASSWORD=${PASS_VAL}
VNC_PORT=${VNC_PORT}
EOF
chmod 600 "${CRED_FILE}"

# 2. Install Docker cleanly if not already installed (AlmaLinux/Rocky/CentOS/Ubuntu)
if ! command -v docker >/dev/null 2>&1; then
    echo "[1/5] Installing Docker Engine..."
    if command -v dnf >/dev/null 2>&1; then
        dnf install -y dnf-plugins-core || true
        dnf config-manager --add-repo https://download.docker.com/linux/centos/docker-ce.repo || true
        dnf install -y docker-ce docker-ce-cli containerd.io
    elif command -v yum >/dev/null 2>&1; then
        yum install -y yum-utils || true
        yum-config-manager --add-repo https://download.docker.com/linux/centos/docker-ce.repo || true
        yum install -y docker-ce docker-ce-cli containerd.io
    elif command -v apt-get >/dev/null 2>&1; then
        apt-get update -y
        apt-get install -y docker.io
    else
        curl -fsSL https://get.docker.com | sh
    fi
fi

systemctl enable --now docker

# 3. Open TCP port 6081 in firewalld / ufw without touching any existing ports
echo "[2/5] Opening Web-VNC TCP port ${VNC_PORT} in firewall..."
if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
    firewall-cmd --permanent --add-port="${VNC_PORT}/tcp" >/dev/null 2>&1 || true
    firewall-cmd --reload >/dev/null 2>&1 || true
fi
if command -v ufw >/dev/null 2>&1; then
    ufw allow "${VNC_PORT}/tcp" >/dev/null 2>&1 || true
fi

# 4. Create helper script to sync SyndicateBridgeEA.mq5 into every MT5 Experts folder
cat > "${MT5_ROOT}/sync_ea.sh" <<'EOS'
#!/usr/bin/env bash
set -euo pipefail
EA_FILE="/var/www/agents_team_5059/SyndicateBridgeEA.mq5"
CFG_ROOT="/var/www/xm_mt5_5059/config"
if [[ ! -f "${EA_FILE}" ]]; then
    echo "EA source not found at ${EA_FILE}"
    exit 1
fi
mkdir -p "${CFG_ROOT}/Desktop"
cp -f "${EA_FILE}" "${CFG_ROOT}/Desktop/SyndicateBridgeEA.mq5"
COUNT=0
while IFS= read -r -d '' exp_dir; do
    cp -f "${EA_FILE}" "${exp_dir}/SyndicateBridgeEA.mq5"
    COUNT=$((COUNT + 1))
done < <(find "${CFG_ROOT}" -type d -path "*/MQL5/Experts" -print0 2>/dev/null || true)
chown -R 1000:1000 "${CFG_ROOT}/Desktop" 2>/dev/null || true
find "${CFG_ROOT}" -name "SyndicateBridgeEA.mq5" -exec chown 1000:1000 {} + 2>/dev/null || true
echo "Synced SyndicateBridgeEA.mq5 to Desktop + ${COUNT} MQL5/Experts folder(s)."
EOS
chmod +x "${MT5_ROOT}/sync_ea.sh"

# 5. Pull and launch isolated MT5 Web-VNC container (RAM capped so Ports 5050..5059 stay fast)
echo "[3/5] Pulling & starting ${CONTAINER_NAME} container..."
docker pull gmag11/metatrader5_vnc:latest

if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
fi

docker run -d \
    --name "${CONTAINER_NAME}" \
    --restart unless-stopped \
    --add-host=host.docker.internal:host-gateway \
    --shm-size="512m" \
    --memory="1536m" \
    --memory-swap="2048m" \
    -p "${VNC_PORT}:3000" \
    -v "${CONFIG_DIR}:/config" \
    -e CUSTOM_USER="${VNC_USER}" \
    -e PASSWORD="${PASS_VAL}" \
    -e TITLE="XM_MT5_Port5059" \
    gmag11/metatrader5_vnc:latest >/dev/null

# 6. Pre-place EA now + spawn background watcher for first-boot MT5 Wine initialization
echo "[4/5] Staging SyndicateBridgeEA.mq5 into MT5 Experts directory..."
"${MT5_ROOT}/sync_ea.sh" || true
nohup bash -c '
    for _ in $(seq 1 36); do
        sleep 5
        /var/www/xm_mt5_5059/sync_ea.sh >/dev/null 2>&1 || true
    done
' >/dev/null 2>&1 &

PUB_IP="$(hostname -I 2>/dev/null | awk "{print \$1}" || echo "62.72.31.29")"
echo "[5/5] Done! Container status:"
docker ps --filter "name=${CONTAINER_NAME}" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

echo ""
echo "=================================================================="
echo " XM MT5 24/7 WEB-VNC IS READY!"
echo " 1. Open in Browser : http://${PUB_IP}:${VNC_PORT}/"
echo "    Web-VNC User    : ${VNC_USER}"
echo "    Web-VNC Pass    : ${PASS_VAL}"
echo "    (Note: First boot takes ~60-90 seconds to install Wine + MT5)"
echo ""
echo " 2. Inside MT5 Window:"
echo "    - File -> Login to Trade Account:"
echo "        Login  : 1302478593"
echo "        Server : XMGlobal-MT5 6  (If not listed: File -> Open an Account -> search 'XM Global' -> Connect existing account)"
echo "    - Tools -> Options -> Expert Advisors:"
echo "        [x] Allow Algorithmic Trading"
echo "        [x] Allow WebRequest for listed URL -> add:  http://62.72.31.29:5059"
echo "    - Compile EA once: Press F4 (MetaEditor) -> Open Experts/SyndicateBridgeEA.mq5 (or Desktop/SyndicateBridgeEA.mq5) -> Click 'Compile' (F7)"
echo "    - Drag 'SyndicateBridgeEA' onto ANY 1 chart, paste your Port 5059 Bridge Token into 'InpBridgeToken', and click OK!"
echo "=================================================================="
