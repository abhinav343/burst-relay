#!/bin/sh
# Changes the version of the relay, and changes back if the new one does not
# start. Runs on the server.
#   switch.sh TAG
set -eu
cd "$(dirname "$0")"

status=${STATUS_URL:-http://127.0.0.1:8088/v1/status}
new=${1:-}
case $new in
  "" | *[!A-Za-z0-9_.-]*) echo "usage: switch.sh TAG" >&2; exit 2 ;;
esac
old=$(sed -n 's/^TAG=//p' .env)

# runs TAG: start that version and wait until it says its own name.
runs() {
  sed -i "s/^TAG=.*/TAG=$1/" .env
  docker compose up --detach --remove-orphans || return 1
  end=$(($(date +%s) + ${WAIT:-90}))
  while [ "$(date +%s)" -lt "$end" ]; do
    [ "$(curl -sf --max-time 5 "$status" | jq -r .version 2> /dev/null)" = "$1" ] && return 0
    sleep 1
  done
  return 1
}

TAG=$new docker compose pull --quiet || { echo "there is no version $new, so nothing was changed" >&2; exit 1; }
if runs "$new"; then
  docker compose exec -T caddy caddy reload --config /etc/caddy/Caddyfile # it may have changed too
  echo "$new is running"
  exit 0
fi
docker compose logs --tail 30 relay >&2 || true
if [ -z "$old" ] || [ "$old" = "$new" ]; then
  echo "$new did not start, and there is no version before it to go back to" >&2
elif runs "$old"; then
  echo "$new did not start. $old is running again" >&2
else
  echo "$new did not start, and $old does not start any more either" >&2
fi
exit 1
