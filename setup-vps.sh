#!/bin/bash
# =============================================================
#  WaStat Bridge — Oracle VPS Setup Script
#  Run this once on a fresh Ubuntu 22.04 instance
#
#  Usage:
#    chmod +x setup-vps.sh
#    ./setup-vps.sh
# =============================================================

set -e  # Exit on any error

echo ""
echo "╔══════════════════════════════════════╗"
echo "║   WaStat Bridge — VPS Setup          ║"
echo "╚══════════════════════════════════════╝"
echo ""

# ── 1. System update ──────────────────────────────────────
echo "▶ Updating system packages..."
sudo apt-get update -y
sudo apt-get upgrade -y
sudo apt-get install -y curl wget git ufw

# ── 2. Install Node.js 20 LTS ─────────────────────────────
echo "▶ Installing Node.js 20..."
curl -fsSL https://deb.nodesource.com/setup_20.x | sudo -E bash -
sudo apt-get install -y nodejs
echo "  Node.js version: $(node --version)"
echo "  npm version:     $(npm --version)"

# ── 3. Install PM2 (process manager) ─────────────────────
echo "▶ Installing PM2..."
sudo npm install -g pm2
pm2 --version

# ── 4. Create app directory ───────────────────────────────
echo "▶ Setting up app directory..."
mkdir -p ~/wastat-bridge/logs
mkdir -p ~/wastat-bridge/auth_info

# ── 5. Copy bridge files ──────────────────────────────────
echo "▶ Copying bridge files..."
# If running locally, copy from current directory
# If running on VPS after git clone, this section is already done
if [ -d "./src" ]; then
  cp -r ./src ~/wastat-bridge/
  cp package.json ~/wastat-bridge/
  cp ecosystem.config.js ~/wastat-bridge/
fi

cd ~/wastat-bridge

# ── 6. Install dependencies ───────────────────────────────
echo "▶ Installing npm dependencies (this may take a minute)..."
npm install --production

# ── 7. Create .env file ───────────────────────────────────
echo "▶ Creating .env file..."
if [ ! -f .env ]; then
  # Generate a random 32-byte hex secret
  SECRET=$(node -e "console.log(require('crypto').randomBytes(32).toString('hex'))")

  cat > .env << EOF
HTTP_PORT=3000
WS_PORT=8080
API_SECRET=${SECRET}
WS_HEARTBEAT_INTERVAL=30000
LOG_LEVEL=info
AUTH_DIR=./auth_info
EOF

  echo ""
  echo "  ╔══════════════════════════════════════════════════╗"
  echo "  ║  IMPORTANT — Copy this secret to your app!       ║"
  echo "  ║                                                  ║"
  echo "  ║  API_SECRET=${SECRET:0:20}...  ║"
  echo "  ║                                                  ║"
  echo "  ║  Full secret saved in ~/wastat-bridge/.env       ║"
  echo "  ╚══════════════════════════════════════════════════╝"
  echo ""
else
  echo "  .env already exists, skipping."
fi

# ── 8. Configure UFW firewall ─────────────────────────────
echo "▶ Configuring firewall..."
sudo ufw allow ssh
sudo ufw allow 3000/tcp    # HTTP API
sudo ufw allow 8080/tcp    # WebSocket
sudo ufw --force enable
echo "  Firewall status:"
sudo ufw status

# ── 9. Oracle Cloud — open ports in iptables ─────────────
# Oracle Cloud VMs have a secondary firewall via iptables
echo "▶ Opening Oracle Cloud iptables rules..."
sudo iptables -I INPUT 6 -m state --state NEW -p tcp --dport 3000 -j ACCEPT
sudo iptables -I INPUT 7 -m state --state NEW -p tcp --dport 8080 -j ACCEPT
# Make iptables rules persist across reboots
sudo apt-get install -y iptables-persistent
sudo netfilter-persistent save

# ── 10. Start bridge with PM2 ─────────────────────────────
echo "▶ Starting WaStat Bridge with PM2..."
cd ~/wastat-bridge
pm2 start ecosystem.config.js
pm2 save

# ── 11. PM2 auto-start on reboot ─────────────────────────
echo "▶ Configuring PM2 startup..."
PM2_STARTUP=$(pm2 startup | tail -1)
echo "  Run this command to enable auto-start on reboot:"
echo ""
echo "  $PM2_STARTUP"
echo ""

# ── 12. Show status ───────────────────────────────────────
echo ""
echo "╔══════════════════════════════════════════╗"
echo "║   Setup Complete!                        ║"
echo "╚══════════════════════════════════════════╝"
echo ""

VPS_IP=$(curl -s ifconfig.me 2>/dev/null || echo "YOUR_VPS_IP")
echo "  Bridge HTTP API :  http://${VPS_IP}:3000"
echo "  Bridge WebSocket:  ws://${VPS_IP}:8080"
echo ""
echo "  View logs:    pm2 logs wastat-bridge"
echo "  Restart:      pm2 restart wastat-bridge"
echo "  Stop:         pm2 stop wastat-bridge"
echo "  Status:       pm2 status"
echo ""
echo "  Next: Enter the bridge URL and API_SECRET in your Flutter app."
echo "        Go to the Bridge tab → scan the QR code to pair WhatsApp."
echo ""
