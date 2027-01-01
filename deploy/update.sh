#!/bin/sh
# Puts a version of the relay on the server. Runs on your own computer.
#   deploy/update.sh relay@ADDRESS TAG
# The very first time it also takes deploy/.env along, with your secrets in it.
# shellcheck disable=SC2029 # the names are meant to be filled in on this side
set -eu
cd "$(dirname "$0")"
[ $# -eq 2 ] || { echo "usage: deploy/update.sh relay@ADDRESS TAG" >&2; exit 2; }
server=$1
there=/opt/burst-relay

ssh "$server" "cloud-init status --wait > /dev/null; test -d $there" || { echo "the server is not ready: its first start went wrong" >&2; exit 1; }
if ! ssh "$server" "test -f $there/.env"; then
  [ -f .env ] || { echo "copy deploy/env.example to deploy/.env and fill it in first" >&2; exit 1; }
  chmod 600 .env
  scp -pq .env "$server:$there/.env"
fi
scp -q compose.yaml Caddyfile backup.sh switch.sh keys.sh accounts-db.sh block.sh burst-backup.service burst-backup.timer "$server:$there/"
ssh "$server" "cd $there && chmod +x backup.sh switch.sh keys.sh accounts-db.sh block.sh && sudo install -m 644 burst-backup.service burst-backup.timer /etc/systemd/system/ &&
  sudo systemctl daemon-reload && sudo systemctl enable --quiet --now burst-backup.timer"
ssh "$server" "$there/switch.sh '$2'"
