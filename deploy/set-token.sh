#!/bin/sh
# Put a treg token on the server without it passing through anyone else.
# Run it yourself in a terminal: ./deploy/set-token.sh
# It asks for the token with hidden input, writes it to the app's .env over SSH, and restarts the app.
set -e
HOST=hetzner-agent
ENV_FILE=apps/real-reviews/.env
printf "Paste the treg token (input is hidden), then press Enter: "
stty -echo; read -r TOKEN; stty echo; printf "\n"
[ -n "$TOKEN" ] || { echo "No token entered."; exit 1; }
# the token goes over SSH's stdin, so it never appears in a command line or shell history
printf '%s\n' "$TOKEN" | ssh "$HOST" "umask 077; read -r T; touch $ENV_FILE; grep -v '^TREG_TOKEN=' $ENV_FILE > $ENV_FILE.new || true; printf 'TREG_TOKEN=%s\n' \"\$T\" >> $ENV_FILE.new; mv $ENV_FILE.new $ENV_FILE; sudo systemctl restart real-reviews; sleep 1; systemctl is-active real-reviews"
unset TOKEN
echo "Token saved on the server. Try a search at https://reviews.pragnyalabs.com"
