#!/bin/sh
# Keeps somebody out for good. Runs on the server.
#   block.sh      who has which receivers
#   block.sh ID   deletes this account with its keys and receivers, and does not
#                 let the same GitHub user sign in again
set -eu
cd "$(dirname "$0")"

pg=${PG:-docker compose exec -T db} # how to run PostgreSQL's programs
sql() { $pg psql -U "${DB_USER:-burst}" -d "${DB:-burst}" -v ON_ERROR_STOP=1 -Atq "$@"; }

if [ $# -eq 0 ]; then
  sql -F "  " -c "SELECT a.id, a.name, coalesce(string_agg(s.id || ' ' || s.url, '  ' ORDER BY s.id), 'no receivers')
    FROM accounts.accounts a LEFT JOIN subscriptions s ON s.owner = a.id::text GROUP BY a.id ORDER BY a.created_at"
  exit
fi
case $1 in
  *[!0-9a-f-]* | "") echo "usage: block.sh [ID], where ID is an account's" >&2; exit 2 ;;
esac
[ "$(sql -c "SELECT count(*) FROM accounts.accounts WHERE id::text = '$1'")" = 1 ] || { echo "block.sh: there is no account $1" >&2; exit 1; }

# The first line makes the relay wait if this person is just adding a receiver.
# It is the same lock as lockOwner in internal/store/store.go.
sql --single-transaction -f - << SQL
SELECT FROM pg_advisory_xact_lock(x'6f776e72'::int, hashtext('$1'));
INSERT INTO accounts.blocked SELECT github_id, now() FROM accounts.accounts WHERE id = '$1' ON CONFLICT DO NOTHING;
INSERT INTO removed_owners VALUES ('$1', now()) ON CONFLICT DO NOTHING;
DELETE FROM subscriptions WHERE owner = '$1';
DELETE FROM accounts.accounts WHERE id = '$1';
SQL
echo "$1 is out, with all keys and receivers"
