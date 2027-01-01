#!/bin/sh
# Gives accounts a user of its own in the database, and a corner that is the
# only thing this user can see. Runs on the server. A second time does no harm.
set -eu
cd "$(dirname "$0")"

pg=${PG:-docker compose exec -T db} # how to run PostgreSQL's programs
role=${ACCOUNTS_DB_USER:-accounts}
password=$(sed -n 's/^ACCOUNTS_DB_PASSWORD=//p' .env)
case $password in
  "" | *[!A-Za-z0-9]*) echo "accounts-db.sh: run keys.sh first" >&2; exit 1 ;;
esac

# The password goes through a pipe, because other programs can read a command
# line. After a backup was brought back, the tables in the corner belong to
# whoever brought it back, so they are handed over again.
$pg psql -U "${DB_USER:-burst}" -d "${DB:-burst}" -v ON_ERROR_STOP=1 -q << SQL
SET client_min_messages = warning;
DO \$\$ BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '$role') THEN CREATE ROLE $role; END IF;
END \$\$;
ALTER ROLE $role LOGIN PASSWORD '$password';
CREATE SCHEMA IF NOT EXISTS accounts;
ALTER SCHEMA accounts OWNER TO $role;
DO \$\$ DECLARE t text; BEGIN
  FOR t IN SELECT tablename FROM pg_tables WHERE schemaname = 'accounts' LOOP
    EXECUTE format('ALTER TABLE accounts.%I OWNER TO $role', t);
  END LOOP;
END \$\$;
SQL
echo "the database is ready for accounts"
