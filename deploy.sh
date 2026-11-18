#!/bin/sh
# Deploy to the Hetzner box: copy code, restart the service. Server config lives in deploy/.
# Usage: ./deploy.sh        (TREG_TOKEN is set once by hand in ~/apps/real-reviews/.env on the server)
set -e
HOST=hetzner-agent
APP_DIR=apps/real-reviews
rsync -az --delete --exclude data --exclude .env --exclude .git --exclude __pycache__ --exclude .venv --exclude .claude ./ "$HOST:$APP_DIR/"
ssh "$HOST" "mkdir -p $APP_DIR/data/cache $APP_DIR/data/results && sudo systemctl restart real-reviews && sleep 1 && systemctl is-active real-reviews"
