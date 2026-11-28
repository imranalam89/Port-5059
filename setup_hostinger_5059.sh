#!/bin/bash
# ==============================================================================
# 🏛️ AGENTS TEAM 5059 — PORT 5059 INSTITUTIONAL P3 3-ASSET LIVE ENGINE
# Target Host : Hostinger VPS (Dedicated Port 5059 ONLY)
# Isolation   : Ports 5050, 5055, 5056, 5057, 5058 remain 100% UNTOUCHED
# ==============================================================================

set -e

echo "=================================================================="
echo "  🏛️ PORT 5059 — ISOLATED HOSTINGER VPS DEPLOYMENT (P3 MASTER)    "
echo "  Engine  : 17:ATLAS + 4:OWEN + 5-Rule LiqBox · NO Half-Cut       "
echo "  Leverage: Independent 50x / 100x / Custom Per Delta Account     "
echo "  Port    : 5059 ONLY (All other VPS ports 100% untouched)        "
echo "=================================================================="

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
echo "📍 Application Directory: $APP_DIR"

if command -v python3 &>/dev/null; then
    echo "✅ Python 3 is installed: $(python3 --version)"
else
    dnf install -y python3 2>/dev/null || (apt-get update && apt-get install -y python3)
fi

if [ ! -f "$APP_DIR/.env" ]; then
    if [ -f "$APP_DIR/.env.example" ]; then
        cp "$APP_DIR/.env.example" "$APP_DIR/.env"
        chmod 600 "$APP_DIR/.env"
        echo "✅ Created $APP_DIR/.env from .env.example (chmod 600)."
    fi
else
    chmod 600 "$APP_DIR/.env" 2>/dev/null || true
    echo "✅ Existing $APP_DIR/.env preserved."
fi

echo "🧪 Running pure-stdlib verification check..."
python3 "$APP_DIR/healthcheck_5059.py"

echo "⚙️ Installing dedicated systemd service (agents_team_5059.service)..."
cat << EOF > /etc/systemd/system/agents_team_5059.service
[Unit]
Description=AgentsTeam 5059 Institutional P3 3-Asset (Gold + BTC + ETH) Live Engine (Port 5059)
After=network.target

[Service]
Type=simple
User=root
WorkingDirectory=$APP_DIR
ExecStart=/usr/bin/python3 $APP_DIR/hostinger_port5059_live.py
Restart=always
RestartSec=5
StandardOutput=journal
StandardError=journal
Environment=PORT5059=5059
Environment=PORT=5059
Environment=PYTHONUNBUFFERED=1

[Install]
WantedBy=multi-user.target
EOF

echo "🛡️ Allowing TCP Port 5059 in firewall..."
if command -v ufw &>/dev/null; then
    ufw allow 5059/tcp 2>/dev/null || true
elif command -v firewall-cmd &>/dev/null; then
    firewall-cmd --permanent --add-port=5059/tcp 2>/dev/null || true
    firewall-cmd --reload 2>/dev/null || true
fi

if [ -f /etc/csf/csf.conf ]; then
    if ! grep -q "5059" /etc/csf/csf.conf; then
        sed -i 's/TCP_IN = "/TCP_IN = "5059,/g' /etc/csf/csf.conf
        csf -r 2>/dev/null || true
    fi
fi

systemctl daemon-reload
systemctl enable agents_team_5059.service
systemctl restart agents_team_5059.service

VPS_IP="$(hostname -I 2>/dev/null | awk '{print $1}')"
VPS_IP="${VPS_IP:-62.72.31.29}"
echo ""
echo "=================================================================="
echo "  ✅ PORT 5059 P3 DEPLOYED & RUNNING 24/7 ON PORT 5059!           "
echo "=================================================================="
echo "  📊 Live Trading Journal : http://${VPS_IP}:5059/"
echo "  📈 Backtest Master HTML : http://${VPS_IP}:5059/backtest"
echo "  🧠 16-Agent Architecture: http://${VPS_IP}:5059/agents"
echo "  🤖 Service Status       : systemctl status agents_team_5059"
echo "  📋 Live Engine Logs     : journalctl -u agents_team_5059 -f"
echo "=================================================================="
