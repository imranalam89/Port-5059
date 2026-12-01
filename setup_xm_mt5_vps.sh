#!/usr/bin/env bash
# ==============================================================================
# PORT 5059 - ISOLATED 24/7 XM MT5 WEB-VNC SETUP FOR HOSTINGER KVM2 VPS
# - Leaves Ports 5050..5059 & CyberPanel 8090 100% untouched
# - Uses winehq-staging (proven fix for 2026 MT5 "A debugger has been found")
# - Runs MT5 in /portable mode & auto-compiles SyndicateBridgeEA.mq5 -> .ex5
# ==============================================================================
set -euo pipefail

CONTAINER_NAME="xm_mt5_5059"
IMAGE_NAME="xm_mt5_5059_staging:local"
VNC_PORT="6081"
MT5_ROOT="/var/www/xm_mt5_5059"
CONFIG_DIR="${MT5_ROOT}/config"
BUILD_DIR="${MT5_ROOT}/docker_build"
CRED_FILE="${MT5_ROOT}/vnc_credentials.txt"
STAGING_MARKER="${MT5_ROOT}/.wine_staging_migrated"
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

# 2. Ensure Docker is running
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

# 3. Open TCP port 6081 in firewalld / ufw without touching any other ports
echo "[2/6] Ensuring Web-VNC TCP port ${VNC_PORT} is open in firewall..."
if command -v firewall-cmd >/dev/null 2>&1 && systemctl is-active --quiet firewalld; then
    firewall-cmd --permanent --add-port="${VNC_PORT}/tcp" >/dev/null 2>&1 || true
    firewall-cmd --reload >/dev/null 2>&1 || true
fi
if command -v ufw >/dev/null 2>&1; then
    ufw allow "${VNC_PORT}/tcp" >/dev/null 2>&1 || true
fi

# 4. Stage SyndicateBridgeEA.mq5 + clean custom start.sh into Docker build context
cp -f "${EA_SRC}" "${BUILD_DIR}/SyndicateBridgeEA.mq5"

cat > "${BUILD_DIR}/start.sh" <<'EOSTART'
#!/bin/bash
export WINEPREFIX="/config/.wine"
export WINEDEBUG="-all"
export DISPLAY="${DISPLAY:-:1}"

MONO_URL="https://dl.winehq.org/wine/wine-mono/9.4.0/wine-mono-9.4.0-x86.msi"
XM_SETUP_URL="https://download.mql5.com/cdn/web/xm.global.limited/mt5/xmglobal5setup.exe"
MQ_SETUP_URL="https://download.mql5.com/cdn/web/metaquotes.software.corp/mt5/mt5setup.exe"

mkdir -p /config/.wine /config/Desktop
cp -f /Metatrader/SyndicateBridgeEA.mq5 /config/Desktop/SyndicateBridgeEA.mq5 2>/dev/null || true

# Initialize Wine prefix & apply Windows 10 + anti-crash/debugger-hide registry keys
wineboot -u >/dev/null 2>&1 || true
wine reg add "HKEY_CURRENT_USER\\Software\\Wine" /v Version /t REG_SZ /d "win10" /f >/dev/null 2>&1 || true
wine reg delete "HKEY_LOCAL_MACHINE\\Software\\Microsoft\\Windows NT\\CurrentVersion\\AeDebug" /v Debugger /f >/dev/null 2>&1 || true
wine reg add "HKEY_LOCAL_MACHINE\\Software\\Microsoft\\Windows NT\\CurrentVersion\\AeDebug" /v Auto /t REG_SZ /d "0" /f >/dev/null 2>&1 || true
wine reg add "HKEY_CURRENT_USER\\Software\\Wine\\WineDbg" /v ShowCrashDialog /t REG_DWORD /d 0 /f >/dev/null 2>&1 || true
wine reg add "HKEY_LOCAL_MACHINE\\SOFTWARE\\Policies\\Microsoft\\Edge\\WebView2\\AdditionalBrowserArguments" /v terminal64.exe /t REG_SZ /d "--disable-gpu --disable-gpu-compositing --disable-software-rasterizer" /f >/dev/null 2>&1 || true

# Install Wine Mono once if not present
if [ ! -d "/config/.wine/drive_c/windows/mono" ]; then
    echo "[MT5 INIT 1/3] Installing Wine Mono..."
    curl -fsSL "$MONO_URL" -o /tmp/mono.msi && WINEDLLOVERRIDES=mscoree=d wine msiexec /i /tmp/mono.msi /qn || true
    rm -f /tmp/mono.msi
fi

find_mt5_exe() {
    find "/config/.wine/drive_c/Program Files" -maxdepth 3 -iname "terminal64.exe" 2>/dev/null | head -n 1
}

MT5_EXE="$(find_mt5_exe)"

# Install XM Global MT5 (fallback MetaQuotes MT5) if not yet installed
if [ -z "$MT5_EXE" ]; then
    echo "[MT5 INIT 2/3] Downloading & installing XM MetaTrader 5..."
    if ! curl -fsSL "$XM_SETUP_URL" -o /config/.wine/drive_c/mt5setup.exe || [ ! -s /config/.wine/drive_c/mt5setup.exe ]; then
        curl -fsSL "$MQ_SETUP_URL" -o /config/.wine/drive_c/mt5setup.exe
    fi
    wine "/config/.wine/drive_c/mt5setup.exe" /auto &
    SETUP_PID=$!
    for _ in $(seq 1 90); do
        sleep 2
        MT5_EXE="$(find_mt5_exe)"
        if [ -n "$MT5_EXE" ]; then
            sleep 8
            break
        fi
    done
    kill "$SETUP_PID" >/dev/null 2>&1 || true
    wineserver -k >/dev/null 2>&1 || true
    sleep 2
    rm -f /config/.wine/drive_c/mt5setup.exe
    MT5_EXE="$(find_mt5_exe)"
fi

if [ -n "$MT5_EXE" ]; then
    MT5_DIR="$(dirname "$MT5_EXE")"
    mkdir -p "$MT5_DIR/MQL5/Experts"
    cp -f /Metatrader/SyndicateBridgeEA.mq5 "$MT5_DIR/MQL5/Experts/SyndicateBridgeEA.mq5"
    # Auto-compile SyndicateBridgeEA.mq5 -> SyndicateBridgeEA.ex5 so it appears ready in Navigator!
    if [ -f "$MT5_DIR/metaeditor64.exe" ]; then
        echo "[MT5 INIT 3/3] Auto-compiling SyndicateBridgeEA.mq5..."
        wine "$MT5_DIR/metaeditor64.exe" /portable /compile:"MQL5\\Experts\\SyndicateBridgeEA.mq5" /log >/dev/null 2>&1 || true
        sleep 2
    fi
    echo "[MT5 READY] Launching MetaTrader 5 (/portable)..."
    while true; do
        if ! pgrep -f "terminal64.exe" >/dev/null 2>&1; then
            cd "$MT5_DIR" && wine "$MT5_EXE" /portable ${MT5_CMD_OPTIONS:-} &
        fi
        sleep 15
    done
else
    echo "[MT5 ERROR] terminal64.exe was not installed."
fi
EOSTART
chmod +x "${BUILD_DIR}/start.sh"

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
    && apt-get install -y --install-recommends winehq-staging \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/* /tmp/* /var/tmp/*

COPY SyndicateBridgeEA.mq5 /Metatrader/SyndicateBridgeEA.mq5
COPY start.sh /Metatrader/start.sh
RUN chmod +x /Metatrader/start.sh
EODF

echo "[3/6] Building winehq-staging MT5 image (${IMAGE_NAME})..."
docker build -t "${IMAGE_NAME}" "${BUILD_DIR}"

# 5. Stop old container & clean stale prefix one time when switching to winehq-staging
if docker ps -a --format '{{.Names}}' | grep -qx "${CONTAINER_NAME}"; then
    docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
fi

if [[ ! -f "${STAGING_MARKER}" ]]; then
    echo "[4/6] Resetting Wine prefix once for clean winehq-staging initialization..."
    rm -rf "${CONFIG_DIR}/.wine"
    touch "${STAGING_MARKER}"
fi

# 6. Helper script to re-sync SyndicateBridgeEA.mq5 anytime
cat > "${MT5_ROOT}/sync_ea.sh" <<'EOS'
#!/usr/bin/env bash
set -euo pipefail
EA_FILE="/var/www/agents_team_5059/SyndicateBridgeEA.mq5"
CFG_ROOT="/var/www/xm_mt5_5059/config"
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

# 7. Launch isolated winehq-staging MT5 container
echo "[5/6] Starting ${CONTAINER_NAME} (winehq-staging)..."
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
    -e WINEDEBUG="-all" \
    -e TITLE="XM_MT5_Port5059" \
    "${IMAGE_NAME}" >/dev/null

echo "[6/6] Container started! Verifying winehq-staging version..."
docker exec "${CONTAINER_NAME}" wine --version || true
docker ps --filter "name=${CONTAINER_NAME}" --format "table {{.Names}}\t{{.Status}}\t{{.Ports}}"

PUB_IP="$(hostname -I 2>/dev/null | awk "{print \$1}" || echo "62.72.31.29")"
echo ""
echo "=================================================================="
echo " XM MT5 24/7 WEB-VNC (WINEHQ-STAGING + AUTO-COMPILED EA) IS READY!"
echo " 1. Refresh Browser : http://${PUB_IP}:${VNC_PORT}/"
echo "    Web-VNC User    : ${VNC_USER}"
echo "    Web-VNC Pass    : ${PASS_VAL}"
echo "    (Wait ~90-120 seconds for XM MT5 install + auto EA compile)"
echo "=================================================================="
