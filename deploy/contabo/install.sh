#!/usr/bin/env bash
# CosmicForge: full single-server install (Ubuntu 24.04, e.g. a Contabo VPS).
# Follows docs/INSTALL_SINGLE_SERVER.md. Run as root. Secrets are generated ON THE SERVER and never printed.
#
#   Phase 1:         not needed while the repository is public (clones over HTTPS). For a private repo set
#                    REPO_SSH=git@github.com:OWNER/REPO.git and run: sudo bash install.sh keygen (add the key read-only).
#   Phase 2:         sudo APP_DOMAIN=app.example.com ADMIN_DOMAIN=admin.example.com \
#                         LETSENCRYPT_EMAIL=you@example.com SUPERADMIN_EMAIL=you@example.com \
#                         GIT_REF=ccr-7abcdccd-yxfp0a  bash install.sh install
#   Later:           sudo bash install.sh verify
#
# LIVE_ORDER_SUBMISSION_ENABLED stays false: the build itself refuses live orders until the owner release process
# (docs/implementation/ACTIVATION_GATE_REGISTER.md) is complete. This script does not and cannot change that.
set -euo pipefail

REPO_SSH="${REPO_SSH:-https://github.com/ainzkoji/cosmicforge-bot.git}"   # public repo: no deploy key needed
GIT_REF="${GIT_REF:-main}"
BASE=/opt/cosmicforge
CODE=$BASE/cosmicforge-bot
DB=/var/lib/cosmicforge/cosmicforge.db
SVC=cosmicforge

need_root() { [ "$(id -u)" = 0 ] || { echo "run as root"; exit 1; }; }
as_svc() { sudo -u $SVC "$@"; }

# set_kv FILE KEY VALUE : replace the line KEY=... or append it (value never echoed)
set_kv() {
  local f=$1 k=$2 v=$3
  if grep -q "^${k}=" "$f"; then
    python3 - "$f" "$k" "$v" <<'PY'
import sys
f, k, v = sys.argv[1:4]
out = []
for line in open(f).read().splitlines():
    out.append(f"{k}={v}" if line.startswith(k + "=") else line)
open(f, "w").write("\n".join(out) + "\n")
PY
  else
    printf '%s=%s\n' "$k" "$v" >> "$f"
  fi
}
rand_url() { python3 -c "import secrets;print(secrets.token_urlsafe(48))"; }
rand_hex() { openssl rand -hex 32; }

phase_keygen() {
  need_root
  id $SVC >/dev/null 2>&1 || useradd --system --create-home --home-dir $BASE --shell /usr/sbin/nologin $SVC
  install -d -o $SVC -g $SVC -m 0750 $BASE
  as_svc mkdir -p -m 700 $BASE/.ssh
  [ -f $BASE/.ssh/id_ed25519 ] || as_svc ssh-keygen -t ed25519 -N '' -f $BASE/.ssh/id_ed25519 -q
  as_svc sh -c "ssh-keyscan -t ed25519 github.com >> $BASE/.ssh/known_hosts 2>/dev/null"
  echo "Add this as a READ-ONLY deploy key (GitHub: repo Settings > Deploy keys):"
  cat $BASE/.ssh/id_ed25519.pub
}

phase_install() {
  need_root
  : "${APP_DOMAIN:?set APP_DOMAIN}" "${ADMIN_DOMAIN:?set ADMIN_DOMAIN}" "${LETSENCRYPT_EMAIL:?set LETSENCRYPT_EMAIL}"
  : "${SUPERADMIN_EMAIL:?set SUPERADMIN_EMAIL}"

  echo "== 1. packages, clock, firewall"
  export DEBIAN_FRONTEND=noninteractive
  apt-get update -y && apt-get -y upgrade
  apt-get install -y python3 python3-venv python3-pip git sqlite3 libgomp1 tzdata ca-certificates curl chrony ufw \
      nginx certbot python3-certbot-nginx rsync openssl
  if ! command -v node >/dev/null || [ "$(node -p 'process.versions.node.split(".")[0]')" -lt 20 ]; then
    curl -fsSL https://deb.nodesource.com/setup_20.x | bash -
    apt-get install -y nodejs
  fi
  systemctl enable --now chrony
  ufw default deny incoming && ufw default allow outgoing
  ufw allow OpenSSH && ufw allow 'Nginx Full' && ufw --force enable
  for u in https://demo-fapi.binance.com/fapi/v1/ping https://fapi.binance.com/fapi/v1/ping; do
    code=$(curl -s -o /dev/null -w '%{http_code}' "$u" || true)
    echo "binance ping $u -> $code"
    [ "$code" = 200 ] || { echo "Binance not reachable from this region/provider (need 200). Use a Germany/UK server, not US."; exit 1; }
  done

  echo "== 2. user and directories"
  id $SVC >/dev/null 2>&1 || useradd --system --create-home --home-dir $BASE --shell /usr/sbin/nologin $SVC
  install -d -o $SVC -g $SVC -m 0750 $BASE
  install -d -o $SVC -g $SVC -m 0700 /var/lib/cosmicforge /var/lib/cosmicforge/kyc_uploads /var/backups/cosmicforge
  install -d -o root -g $SVC -m 0750 /etc/cosmicforge

  echo "== 3. code ($GIT_REF)"
  if [ ! -d $CODE/.git ]; then as_svc git clone "$REPO_SSH" $CODE; fi
  cd $CODE
  as_svc git fetch --all --prune
  as_svc git checkout "$GIT_REF"
  [ "$(as_svc git rev-parse --abbrev-ref HEAD)" = HEAD ] || as_svc git pull --ff-only origin "$GIT_REF" || true
  as_svc git rev-parse HEAD | as_svc tee /var/lib/cosmicforge/DEPLOYED_REVISION >/dev/null

  echo "== 4. python environment"
  as_svc python3 -m venv backends/venv
  as_svc backends/venv/bin/pip install -q --upgrade pip setuptools wheel
  as_svc backends/venv/bin/pip install -q -r backends/bot-backend/requirements.txt -c deploy/constraints.txt
  as_svc backends/venv/bin/pip install -q -r backends/user-backend/requirements.txt -c deploy/constraints.txt
  as_svc backends/venv/bin/pip install -q -e backends/shared

  echo "== 5-6. database and migrations"
  as_svc env PYTHONPATH=backends/shared DATABASE_URL=sqlite:////var/lib/cosmicforge/cosmicforge.db \
    backends/venv/bin/python -c "from shared_lib.persistence.migrations import migrate; migrate('$DB')"
  chmod 600 $DB
  as_svc sqlite3 $DB 'PRAGMA quick_check;'

  echo "== 7. environment files (secrets generated here, not printed)"
  for s in bot-backend user-backend admin-backend; do
    [ -f backends/$s/.env ] || as_svc install -m 600 backends/$s/.env.example backends/$s/.env
  done
  B=backends/bot-backend/.env; U=backends/user-backend/.env; A=backends/admin-backend/.env
  # reuse secrets on a re-run: BROKER_SECRET_KEY must never change once accounts are connected
  getv() { grep -h "^$2=" "$1" 2>/dev/null | head -1 | cut -d= -f2-; }
  SECRET_KEY=$(getv $U SECRET_KEY); { [ -n "$SECRET_KEY" ] && [ "$SECRET_KEY" != CHANGE_ME_BEFORE_PRODUCTION ]; } || SECRET_KEY=$(rand_url)
  BROKER_SECRET_KEY=$(getv $B BROKER_SECRET_KEY); [ -n "$BROKER_SECRET_KEY" ] || \
    BROKER_SECRET_KEY=$(backends/venv/bin/python -c "from cryptography.fernet import Fernet;print(Fernet.generate_key().decode())")
  CREDENTIAL_KEY=$(getv $U CREDENTIAL_KEY); { [ -n "$CREDENTIAL_KEY" ] && [ "$CREDENTIAL_KEY" != CHANGE_ME_BEFORE_PRODUCTION ]; } || CREDENTIAL_KEY=$(rand_url)
  ENGINE_API_KEY=$(getv $B ENGINE_API_KEY); [ -n "$ENGINE_API_KEY" ] || ENGINE_API_KEY=$(rand_url)
  KYC_ENC=$(getv $U KYC_ENCRYPTION_KEY); { [ ${#KYC_ENC} -ge 32 ] && [ "$KYC_ENC" != your-kyc-encryption-key-32-chars-min ]; } || KYC_ENC=$(rand_hex)
  KYC_URL=$(getv $U KYC_URL_SECRET); [ -n "$KYC_URL" ] || KYC_URL=$(rand_hex)
  TG=$(getv $U TELEGRAM_WEBHOOK_SECRET); [ -n "$TG" ] || TG=$(rand_hex)
  SVC_TOKEN=$(getv $A SERVICE_AUTH_TOKEN); { [ -n "$SVC_TOKEN" ] && [ "$SVC_TOKEN" != CHANGE_ME_BEFORE_PRODUCTION ]; } || SVC_TOKEN=$(rand_url)

  # trading backend: sections A-C of deploy/env.production.example, then the secrets
  while IFS='=' read -r k v; do
    case "$k" in ''|\#*) continue;; esac
    set_kv $B "$k" "$v"
  done < <(grep -v '^\s*#' deploy/env.production.example | grep '=')
  for f in $B $U $A; do
    set_kv $f DATABASE_URL "sqlite:////var/lib/cosmicforge/cosmicforge.db"
    set_kv $f SECRET_KEY "$SECRET_KEY"
  done
  set_kv $B BROKER_SECRET_KEY "$BROKER_SECRET_KEY"; set_kv $U BROKER_SECRET_KEY "$BROKER_SECRET_KEY"
  set_kv $B ENGINE_API_KEY "$ENGINE_API_KEY"
  set_kv $B DEMO_ORDER_SUBMISSION_ENABLED true
  set_kv $B LIVE_ORDER_SUBMISSION_ENABLED false          # must stay false (the build also refuses live)
  set_kv $B BILLING_ENFORCED false; set_kv $U BILLING_ENFORCED false
  set_kv $B BINANCE_API_KEY ""; set_kv $B BINANCE_API_SECRET ""
  set_kv $U CREDENTIAL_KEY "$CREDENTIAL_KEY"
  set_kv $U ENGINE_URL http://127.0.0.1:9000; set_kv $U ENGINE_API_KEY "$ENGINE_API_KEY"
  set_kv $U FRONTEND_URL "https://$APP_DOMAIN"
  set_kv $U KYC_ENCRYPTION_KEY "$KYC_ENC"; set_kv $U KYC_URL_SECRET "$KYC_URL"; set_kv $U TELEGRAM_WEBHOOK_SECRET "$TG"
  set_kv $U APP_ENV PRODUCTION
  set_kv $A SERVICE_AUTH_TOKEN "$SVC_TOKEN"
  set_kv $A USER_BACKEND_URL http://127.0.0.1:8000; set_kv $A BOT_BACKEND_URL http://127.0.0.1:9000
  # one-time administrator bootstrap (removed after first start, section 8)
  if [ "$(as_svc sqlite3 $DB 'SELECT COUNT(*) FROM admins;' 2>/dev/null || echo 0)" = 0 ]; then
    ADMIN_PASS=$(rand_url)
    set_kv $U SUPERADMIN_EMAIL "$SUPERADMIN_EMAIL"; set_kv $U SUPERADMIN_PASS "$ADMIN_PASS"
    echo "$ADMIN_PASS" > /root/cosmicforge-first-admin-password.txt; chmod 600 /root/cosmicforge-first-admin-password.txt
  fi
  chown $SVC:$SVC backends/*/.env; chmod 600 backends/*/.env
  [ "$(cut -d= -f2- <(grep -h '^SECRET_KEY=' backends/*/.env) | sort -u | wc -l)" = 1 ] || { echo "SECRET_KEY differs between services"; exit 1; }

  echo "== 15. build frontends"
  ( cd frontends/user-frontend && as_svc npm ci --silent && \
    as_svc env VITE_API_BASE="https://$APP_DOMAIN" VITE_APP_ENV=PRODUCTION npm run build )
  ( cd frontends/admin-frontend && as_svc npm ci --silent && \
    as_svc env VITE_API_BASE="https://$ADMIN_DOMAIN" VITE_ADMIN_API_BASE="https://$ADMIN_DOMAIN/admin-api" npm run build )
  install -d -o root -g root -m 0755 /var/www/cosmicforge/app /var/www/cosmicforge/admin
  rsync -a --delete frontends/user-frontend/dist/ /var/www/cosmicforge/app/
  rsync -a --delete frontends/admin-frontend/dist/ /var/www/cosmicforge/admin/
  if grep -rl "localhost:8000" /var/www/cosmicforge/app/assets | head -1 | grep -q .; then
    echo "frontend still points at localhost:8000"; exit 1; fi

  echo "== 17. systemd"
  cp deploy/systemd/cosmicforge-*.service deploy/systemd/cosmicforge-*.timer /etc/systemd/system/
  mkdir -p /etc/systemd/journald.conf.d
  cp deploy/systemd/journald-cosmicforge.conf /etc/systemd/journald.conf.d/cosmicforge.conf
  systemctl restart systemd-journald
  systemctl daemon-reload
  systemctl enable cosmicforge-trading cosmicforge-user-backend cosmicforge-admin-backend
  systemctl enable --now cosmicforge-db-backup.timer cosmicforge-healthcheck.timer || true

  echo "== 18. nginx and HTTPS (DNS for both names must already point here)"
  [ -e /etc/letsencrypt/live/$APP_DOMAIN/fullchain.pem ] || \
    certbot certonly --nginx -d "$APP_DOMAIN" -d "$ADMIN_DOMAIN" -m "$LETSENCRYPT_EMAIL" --agree-tos --non-interactive
  cp deploy/nginx/cosmicforge-app.conf /etc/nginx/sites-available/cosmicforge-app.conf
  sed -i "s/admin\.example\.com/$ADMIN_DOMAIN/g; s/app\.example\.com/$APP_DOMAIN/g" /etc/nginx/sites-available/cosmicforge-app.conf
  if [ -n "${ADMIN_ALLOW_IP:-}" ]; then   # lock the admin console to your own address(es), comma separated
    python3 - "$ADMIN_ALLOW_IP" <<'PY'
import re, sys
ips = [i.strip() for i in sys.argv[1].split(",") if i.strip()]
p = "/etc/nginx/sites-available/cosmicforge-app.conf"
s = open(p).read()
block = "".join(f"    allow {i};\n" for i in ips) + "    deny all;\n"
s = re.sub(r"(\n\s*# allow 203\.0\.113\.10;[^\n]*\n\s*# allow 198\.51\.100\.0/24;[^\n]*\n\s*# deny all;\n)", "\n" + block, s, count=1)
open(p, "w").write(s)
PY
  else
    echo "NOTE: ADMIN_ALLOW_IP not set - the admin console is reachable from the internet (login + 2FA only)."
  fi
  ln -sf /etc/nginx/sites-available/cosmicforge-app.conf /etc/nginx/sites-enabled/cosmicforge-app.conf
  rm -f /etc/nginx/sites-enabled/default
  nginx -t && systemctl reload nginx
  systemctl enable --now certbot.timer

  echo "== 19. start (user backend first)"
  systemctl start cosmicforge-user-backend; sleep 8
  curl -fs http://127.0.0.1:8000/health; echo
  systemctl start cosmicforge-trading
  systemctl start cosmicforge-admin-backend; sleep 3
  curl -fs http://127.0.0.1:8100/health; echo
  # remove the one-time bootstrap variables now that the admin exists
  if [ "$(as_svc sqlite3 $DB 'SELECT COUNT(*) FROM admins;')" -ge 1 ]; then
    sed -i '/^SUPERADMIN_/d' $CODE/backends/user-backend/.env
    systemctl restart cosmicforge-user-backend
  fi
  phase_verify
  cat <<EOF

Installed. Next:
  1. Sign in at https://$ADMIN_DOMAIN as $SUPERADMIN_EMAIL (first password: /root/cosmicforge-first-admin-password.txt,
     then delete that file), change the password, enable 2FA.
  2. Back up the secrets (the four backends/*/.env files, especially BROKER_SECRET_KEY) somewhere safe, apart from the DB.
  3. Customers connect a Binance DEMO account in the portal; renew the experimental-DEMO grant and the market-entry
     policy (L-08) in the admin console.
EOF
}

phase_verify() {
  cd $CODE
  systemctl is-active cosmicforge-trading cosmicforge-user-backend cosmicforge-admin-backend || true
  as_svc backends/venv/bin/python scripts/vps_health_check.py --expect-revision "$(cat /var/lib/cosmicforge/DEPLOYED_REVISION)" || true
  grep -H '^LIVE_ORDER_SUBMISSION_ENABLED=' backends/*/.env
  curl -sI "https://${APP_DOMAIN:-localhost}/" | grep -iE 'strict-transport|content-security|x-frame' || true
}

case "${1:-}" in
  keygen) phase_keygen ;;
  install) phase_install ;;
  verify) phase_verify ;;
  *) echo "usage: $0 keygen|install|verify"; exit 1 ;;
esac
