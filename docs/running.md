# Running it on a server

One small server at Azure, open to the internet, with HTTPS, a backup every night, and a check from outside. You need Terraform, the Azure command
line (`az`), an SSH key, and client credentials from [gcn.nasa.gov/quickstart](https://gcn.nasa.gov/quickstart).

## The first time

1. Sign in with `az login`. Then make the server:

   ```
   cd deploy/terraform
   export TF_VAR_subscription_id=$(az account show --query id --output tsv)
   export TF_VAR_ssh_key="$(cat ~/.ssh/id_ed25519.pub)"
   export TF_VAR_name=...        # becomes part of the web address
   terraform init
   terraform apply
   ```

   Read the plan before you say yes. In the first year of an Azure account this kind of server and disk is free. The public address is not: it cost
   about $3.65 a month when I looked in January 2027.

2. Copy `deploy/env.example` to `deploy/.env` and fill it in. `terraform output` has the address and the backup URL.
3. Put a version on it: `deploy/update.sh relay@ADDRESS TAG`. TAG is the first seven characters of a commit on `main` that passed its tests.
4. Open `https://ADDRESS`. It should say LIVE within a minute.
5. Try the backup now and not when you need it. On the server, in `/opt/burst-relay`:

   ```
   ./backup.sh save
   ./backup.sh list
   ./backup.sh fetch NAME
   ./backup.sh try NAME
   ```

   `try` restores into a database of its own, counts the alerts, and removes it again. The live one is not touched.
6. On GitHub, set the repository variable `RELAY_URL` to `https://ADDRESS`. That starts the check from outside.

The Terraform state stays on your computer, in `deploy/terraform`. It has no secrets in it, but without it Terraform forgets what it made, so keep a copy.

## Every time after that

`deploy/update.sh relay@ADDRESS TAG`. If the new version does not say its own name within 90 seconds, the one before is started again. Alerts that
come in meanwhile wait at NASA, and the relay picks them up when it is back. To go back by hand, give the older TAG.

## When something is wrong

GitHub sends an e-mail when a job of the outside check fails, once for each problem.

| The e-mail's log says | Look at |
|---|---|
| `The relay is down: no answer` | Is the server on? `ssh` to it, then `docker compose ps` and `docker compose logs --tail 50` in `/opt/burst-relay` |
| `The relay is down: the line to GCN is silent` | Look at [gcn.nasa.gov](https://gcn.nasa.gov) first. If NASA is fine, see `docker compose logs relay` |
| `The relay is down: no database` | `docker compose logs db`, and `df -h` for a full disk |
| `The last backup is from ...` | `systemctl status burst-backup` and `journalctl -u burst-backup` |

## Getting a backup back for real

This puts the backup into a new database and then swaps the two, so the damaged one is still there if you need it.

```
cd /opt/burst-relay
./backup.sh fetch NAME
docker compose stop relay
docker compose exec -T db createdb -U burst restored
docker compose exec -T db pg_restore -U burst -d restored --exit-on-error --no-owner < NAME
docker compose exec -T db psql -U burst -d postgres -c 'ALTER DATABASE burst RENAME TO damaged' -c 'ALTER DATABASE restored RENAME TO burst'
docker compose start relay
```

NASA keeps the last few days of alerts, but the relay only asks for what came after its last place in the line. Alerts between the backup and the
damage are fetched again if you also add a line `GCN_GROUP=` with a new name to `.env` and run `docker compose up --detach`: the relay then starts from the oldest alert NASA still has, and skips the ones it
already stored.
