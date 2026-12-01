#!/usr/bin/env bash
# ==============================================================================
# PORT 5059 - ISOLATED 24/7 XM MT5 WEB-VNC SETUP FOR HOSTINGER KVM2 VPS
# - Leaves Ports 5050..5059 & CyberPanel 8090 100% untouched
# - Pins Wine 9.0 (Debian Bookworm) so MT5 build 4800+/5100+ NEVER triggers
#   the Wine 10.3+/11 false-positive "A debugger has been found" error
# - Auto-installs SyndicateBridgeEA.mq5 into MQL5/Experts/
# ==============================================================================
set -euo pipefail

CONTAINER_NAME="xm_mt5_5059"
IMAGE_NAME="xm_mt5_5059_wine9:local"
VNC_PORT="6081"
MT5_ROOT="/var/www/xm_mt5_5059"
CONFIG_DIR="${MT5_ROOT}/config"
BUILD_DIR="${MT5_ROOT}/docker_build"
CRED_FILE="${MT5_ROOT}/vnc_credentials.txt"
WINE9_MARKER="${MT5_ROOT}/.wine9_migrated"
EA_SRC="/var/www/agents_team_5059/SyndicateBridgeEA.mq5"
VNC_USER="${VNC_USER:-admin}"

echo "=================================================================="
echo " Setting up Isolated 24/7 XM MT5 Terminal for Port 5059 (Port ${VNC_PORT})"
echo "=================================================================="

mkdir -p "${CONFIG_DIR}" "${BUILD_DIR}"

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

# 2. Install Docker cleanly if not already installed
if ! command -v docker >/dev/null 2>&1; then
    echo "[1/6] Installing Docker Engine..."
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
echo "[2/6] Ensuring Web-VNC TCP port ${VNC_PORT} is open in firewall..."
if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
    firewall-cmd --permanent --add-port="${VNC_PORT}/tcp" >/dev/null 2>&1 || true
    firewall-cmd --reload >/dev/null 2>&1 || true
fi
if command -v ufw >/dev/null 2>&1; then
    ufw allow "${VNC_PORT}/tcp" >/dev/null 2>&1 || true
fi

# 4. Build local image pinning Wine 9.0 (fixes Wine 11 "debugger has been found" in MT5)
echo "[3/6] Building Wine 9.0 hardened MT5 image (${IMAGE_NAME})..."
cat > "${BUILD_DIR}/Dockerfile" <<'EODF'
FROM gmag11/metatrader5_vnc:latest

ENV DEBIAN_FRONTEND=noninteractive
ENV WINEDEBUG=-all

RUN mkdir -pm755 /etc/apt/keyrings \
    && wget -qO /etc/apt/keyrings/winehq-archive.key https://dl.winehq.org/wine-builds/winehq.key \
    && wget -qNP /etc/apt/sources.list.d/ https://dl.winehq.org/wine-builds/debian/dists/bookworm/winehq-bookworm.sources \
    && dpkg --add-architecture i386 \
    && apt-get update \
    && apt-get purge -y --allow-remove-essential 'wine*' || true \
    && apt-get autoremove -y || true \
    && ( \
        apt-get install -y --allow-downgrades --install-recommends \
            winehq-stable=9.0.0.0~bookworm-1 \
            wine-stable=9.0.0.0~bookworm-1 \
            wine-stable-amd64=9.0.0.0~bookworm-1 \
            wine-stable-i386=9.0.0.0~bookworm-1 \
        || apt-get install -y --install-recommends wine wine64 wine32:i386 winbind \
    ) \
    && apt-mark hold winehq-stable wine-stable wine-stable-amd64 wine-stable-i386 2>/dev/null || true \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*
EODF

docker build -t "${IMAGE_NAME}" "${BUILD_DIR}"

# 5. Stop existing container & clean stale Wine 11 prefix one time only
if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
fi

if [[ ! -f "${WINE9_MARKER}" ]]; then
    echo "[4/6] Resetting Wine 11 prefix once so Wine 9.0 initializes cleanly..."
    rm -rf "${CONFIG_DIR}/.wine"
    touch "${WINE9_MARKER}"
fi

# 6. Helper script to sync SyndicateBridgeEA.mq5 + clear Wine AeDebug registry key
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

# Also clear AeDebug Debugger registry entry inside container if Wine prefix is ready
if docker ps --format '{{.Names}}' | grep -qx "xm_mt5_5059"; then
    docker exec -u 1000 xm_mt5_5059 bash -c '
        WINEPREFIX=/config/.wine WINEDEBUG=-all wine reg delete "HKLM\\Software\\Microsoft\\Windows NT\\CurrentVersion\\AeDebug" /v Debugger /f >/dev/null 2>&1 || true
        WINEPREFIX=/config/.wine WINEDEBUG=-all wine reg add "HKLM\\Software\\Microsoft\\Windows NT\\CurrentVersion\\AeDebug" /v Auto /t REG_SZ /d "0" /f >/dev/null 2>&1 || true
    ' >/dev/null 2>&1 || true
fi

echo "Synced SyndicateBridgeEA.mq5 to Desktop + ${COUNT} MQL5/Experts folder(s)."
EOS
chmod +x "${MT5_ROOT}/sync_ea.sh"

# 7. Start hardened Wine 9.0 MT5 container
echo "[5/6] Starting ${CONTAINER_NAME} (Wine 9.0)..."
docker run -d \
    --name "${CONTAINER_NAME}" \
    --restart unless-stopped \
    --add-host=host.docker.internal:host-gateway \
    --cap-add=SYS_PTRACE \
    --security-opt seccomp=unconfined \
    --shm-size="512m" \
    --memory="1536m" \
    --memory-swap="2048m" \
    -p "${VNC_PORT}:3000" \
    -v "${CONFIG_DIR}:/config" \
    -e CUSTOM_USER="${VNC_USER}" \
    -e PASSWORD="${PASS_VAL}" \
    -e WINEDEBUG="-all" \
    -e TITLE="XM_MT5_Port5059" \
    "${IMAGE_NAME}" >/dev/null

echo "[6/6] Staging SyndicateBridgeEA.mq5 & watching first-boot MT5 install..."
"${MT5_ROOT}/sync_ea.sh" || true
nohup bash -c '
    for _ in $(seq 1 48); do
        sleep 5
        /var/www/xm_mt5_5059/sync_ea.sh >/dev/null 2>&1 || true
    done
' >/dev/null 2>&1 &

PUB_IP="$(hostname -I 2>/dev/null | awk "{print \$1}" || echo "62.72.31.29")"
docker exec "${CONTAINER_NAME}" wine --version || true
docker ps --filter "name=${CONTAINER_NAME}" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

echo ""
echo "=================================================================="
echo " XM MT5 24/7 WEB-VNC (WINE 9.0 ANTI-DEBUG FIX) IS READY!"
echo " 1. Refresh Browser : http://${PUB_IP}:${VNC_PORT}/"
echo "    Web-VNC User    : ${VNC_USER}"
echo "    Web-VNC Pass    : ${PASS_VAL}"
echo "    (Wait ~90-120 seconds for clean Wine 9.0 + MT5 installation)"
echo "=================================================================="
