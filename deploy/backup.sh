#!/bin/sh
# Backups of the relay's database. Runs on the server.
#   backup.sh save         make one and put it in the private store
#   backup.sh list         what is there, oldest first
#   backup.sh fetch NAME   get one back into this folder
#   backup.sh try NAME     restore it into a database of its own, count, remove that again
#   backup.sh restore NAME go back to it for real; the database from before is kept beside it
set -eu
umask 077
cd "$(dirname "$0")"

pg=${PG:-docker compose exec -T db} # how to run PostgreSQL's programs
db=${DB:-burst}
user=${DB_USER:-burst}
identity=${IDENTITY_URL:-http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https%3A%2F%2Fstorage.azure.com%2F}
keep=30 # days, as long as the private store keeps a backup
store=$(sed -n 's/^BACKUP_URL=//p' .env)

fail() { echo "backup.sh: $*" >&2; exit 1; }

# azure URL [curl options]: a request signed in as this server. The token goes
# through a pipe, because other programs can read a command line.
azure() {
  [ -n "$store" ] || fail "BACKUP_URL is not set in .env"
  url=$1
  shift
  token=$(curl -sS --fail --retry "${RETRY:-3}" --max-time 20 -H Metadata:true "$identity" | jq -er .access_token) || fail "this server could not sign in to Azure"
  printf 'Authorization: Bearer %s\n' "$token" | curl -sS --fail --retry "${RETRY:-3}" --max-time 900 -H @- -H "x-ms-version: 2021-12-02" \
    -H "x-ms-date: $(LC_ALL=C date -u '+%a, %d %b %Y %H:%M:%S GMT')" "$@" "$url"
}

checked() {
  case $1 in
    *[!A-Za-z0-9.-]* | .* | "") fail "that is not the name of a backup" ;;
    burst-*.dump) ;;
    *) fail "that is not the name of a backup" ;;
  esac
}

sql() { $pg psql -U "$user" -v ON_ERROR_STOP=1 -Atq "$@"; }
has() { [ "$(sql -d "$1" -c "SELECT to_regclass('$2') IS NOT NULL")" = t ]; }

# carry TABLE COLUMNS: takes a list of what is gone from the old database to the
# new one. Nothing is in such a list but numbers.
carry() {
  has "$new" "$1" || return 0
  rows=$(sql -d "$db" -c "SELECT format('INSERT INTO $1 VALUES (%L, %L) ON CONFLICT DO NOTHING;', $2) FROM $1") ||
    echo "backup.sh: the old database does not say what is in $1, so look at who and what came back with the backup" >&2
  printf '%s\n' "$rows" | sql -d "$new"
}

# finish ends a restore, whether it worked or not.
finish() {
  code=$?
  trap - EXIT
  trap '' HUP INT TERM
  docker compose up --detach || { code=1; echo "backup.sh: THE RELAY IS STOPPED. Start it with: docker compose up --detach" >&2; }
  if swapped=$(sql -d postgres -c "SELECT count(*) FROM pg_database WHERE datname = '$before'"); then
    if [ "$swapped" = 1 ]; then
      echo "$name is in use. The database from before is called $before and is deleted after $keep days"
      [ $code = 0 ] || echo "backup.sh: but not everything after that worked, see above" >&2
    else
      $pg dropdb -U "$user" --if-exists --force "$new" || true
      echo "backup.sh: this did not work, so the relay goes on with the database it had" >&2
    fi
  fi
  exit $code
}

case ${1:-} in
save)
  name=burst-$(date -u +%Y%m%dT%H%M%SZ).dump
  tmp=$(mktemp)
  trap 'rm -f "$tmp"' EXIT
  # The sky maps of test alerts are large, and only kept for 7 days anyway.
  $pg pg_dump -U "$user" -Fc --exclude-table-data=test_maps "$db" > "$tmp"
  # Read it to the end: a file that was cut short has a good beginning.
  $pg pg_restore -f /dev/null < "$tmp" || fail "the new backup cannot be read, so it was not kept"
  azure "$store/$name" -T "$tmp" -H "x-ms-blob-type: BlockBlob" -H "Content-MD5: $(openssl dgst -md5 -binary "$tmp" | base64)" > /dev/null
  # The web server shows this time, so that the check from outside can see it.
  date -u +%Y-%m-%dT%H:%M:%SZ > state/backup.txt.new
  chmod 644 state/backup.txt.new
  mv state/backup.txt.new state/backup.txt
  echo "saved $name, $(wc -c < "$tmp") bytes"
  # People were told that what they delete is also gone from the copies, and
  # that goes for the ones on this server too.
  oldest=$(date -u -d "$keep days ago" +%Y%m%d)
  for copy in burst-[0-9]*.dump; do
    day=${copy#burst-}
    if [ -f "$copy" ] && [ "${day%%T*}" -lt "$oldest" ]; then rm "$copy"; fi
  done
  sql -d postgres -c "SELECT datname FROM pg_database WHERE datname ~ '^${db}_before_[0-9]{8}_[0-9]{6}\$' AND substr(datname, length('${db}_before_') + 1, 8) < '$oldest'" |
    while read -r old; do $pg dropdb -U "$user" "$old" < /dev/null; done
  ;;
list)
  azure "$store?restype=container&comp=list" | grep -o '<Name>[^<]*</Name>' | sed 's/<[^>]*>//g' | sort
  ;;
fetch)
  checked "${2:-}"
  azure "$store/$2" -o "$2.part"
  mv "$2.part" "$2"
  ;;
try)
  checked "${2:-}"
  [ -f "$2" ] || fail "$2 is not here. Get it with: backup.sh fetch $2"
  trial=${db}_try_$$
  $pg createdb -U "$user" "$trial"
  trap '$pg dropdb -U "$user" "$trial"' EXIT
  $pg pg_restore -U "$user" -d "$trial" --exit-on-error --no-owner < "$2"
  sql -d "$trial" -c "SET timezone = 'UTC'" -c "SELECT (SELECT count(*) FROM notices) || ' alerts, ' ||
    (SELECT count(*) FROM subscriptions) || ' receivers, the newest alert came at ' || coalesce((SELECT max(received_at)::text FROM notices), 'no time')"
  if has "$trial" accounts.accounts; then sql -d "$trial" -c "SELECT count(*) || ' accounts' FROM accounts.accounts"; fi
  ;;
restore)
  checked "${2:-}"
  [ -f "$2" ] || fail "$2 is not here. Get it with: backup.sh fetch $2"
  new=${db}_new_$$
  before=${db}_before_$(date -u +%Y%m%d_%H%M%S)
  $pg createdb -U "$user" "$new"
  $pg pg_restore -U "$user" -d "$new" --exit-on-error --no-owner < "$2" || { $pg dropdb -U "$user" "$new"; fail "$2 cannot be restored, so nothing was changed"; }
  name=$2
  # Whatever happens from here on, the relay must not stay stopped.
  trap finish EXIT
  trap 'exit 1' HUP INT TERM
  docker compose --profile accounts stop relay accounts
  # What was deleted after this backup was made must not come back with it.
  carry removed_owners "owner, removed_at"
  carry accounts.removed_keys "id, removed_at"
  carry accounts.blocked "github_id, blocked_at"
  if has "$new" removed_owners; then sql -d "$new" -c "DELETE FROM subscriptions WHERE owner IN (SELECT owner FROM removed_owners)"; fi
  if has "$new" accounts.blocked; then
    sql -d "$new" -c "DELETE FROM accounts.accounts WHERE id::text IN (SELECT owner FROM removed_owners) OR github_id IN (SELECT github_id FROM accounts.blocked)" \
      -c "DELETE FROM accounts.api_keys WHERE id IN (SELECT id FROM accounts.removed_keys)"
  fi
  # A database cannot be renamed while somebody is looking at it. Both names
  # change in one step, or neither does.
  sql -d postgres -c "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '$db'" > /dev/null
  sql -d postgres -c "ALTER DATABASE \"$db\" RENAME TO \"$before\"; ALTER DATABASE \"$new\" RENAME TO \"$db\""
  if grep -q '^ACCOUNTS_DB_PASSWORD=.' .env; then ./accounts-db.sh; fi
  ;;
*)
  fail "usage: backup.sh save | list | fetch NAME | try NAME | restore NAME"
  ;;
esac
