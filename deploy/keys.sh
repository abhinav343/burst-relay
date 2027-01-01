#!/bin/sh
# Makes the secrets that accounts needs and writes them into .env, each only if
# its line is still empty. Shows none of them. Runs on the server.
#
# To change the signing key: empty the line ACCOUNTS_SIGNING_KEY and run this
# again. The old key stays good until you take it out of ACCOUNTS_CHECK_KEYS.
set -eu
umask 077
cd "$(dirname "$0")"

get() { sed -n "s/^$1=//p" .env; }

# put NAME VALUE. The value goes through the environment, because other
# programs can read a command line.
put() {
  VALUE=$2 awk -v name="$1" '
    index($0, name "=") == 1 { print name "=" ENVIRON["VALUE"]; done = 1; next }
    { print }
    END { if (!done) print name "=" ENVIRON["VALUE"] }' .env > .env.new
  mv .env.new .env
  echo "made $1"
}

text() { base64 | tr -d '\n'; }

[ -n "$(get ACCOUNTS_DB_PASSWORD)" ] || put ACCOUNTS_DB_PASSWORD "$(openssl rand -hex 24)"
[ -n "$(get ACCOUNTS_SIGNING_KEY)" ] ||
  put ACCOUNTS_SIGNING_KEY "$(openssl genpkey -algorithm EC -pkeyopt ec_paramgen_curve:P-256 | openssl pkcs8 -topk8 -nocrypt -outform DER | text)"

public=$(get ACCOUNTS_SIGNING_KEY | base64 -d | openssl pkey -inform DER -pubout -outform DER | text)
[ -n "$public" ] || { echo "keys.sh: ACCOUNTS_SIGNING_KEY is not a key" >&2; exit 1; }
known=$(get ACCOUNTS_CHECK_KEYS)
case ,$known, in
  *",$public,"*) ;;
  *) put ACCOUNTS_CHECK_KEYS "${known:+$known,}$public" ;;
esac
chmod 600 .env
