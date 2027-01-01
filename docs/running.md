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

## Letting other people in

With accounts switched on, people sign in with GitHub on the page and manage their own receivers. Without it, only you can add receivers, with your
`BURST_TOKEN`. Accounts is a second program and needs more memory than the free server has: run `terraform apply` with `TF_VAR_size=Standard_B2als_v2` first, and look at
the price before you do.

1. On GitHub, under Settings, Developer settings, OAuth Apps, register an app. The homepage is `https://ADDRESS` and the callback is
   `https://ADDRESS/login/oauth2/code/github`.
2. On GitHub, look at the package `burst-relay-accounts` under your profile, Packages. If it says Private, the server cannot fetch it: make it public
   under Package settings. This is needed once at most.
3. On the server, in `/opt/burst-relay`, put the app's client ID and secret into `.env`, and set `COMPOSE_PROFILES=accounts`.
4. Run these. The first makes the keys and a password, and shows none of them. The second gives accounts its own corner of the database.

   ```
   ./keys.sh
   ./accounts-db.sh
   docker compose up --detach
   ```

5. Sign in on the page, add a receiver and press "Check it".

The page then has a button to sign in, and no place for your `BURST_TOKEN` any more. Receivers that you added with it are still there. You manage those with
`burstctl` and the token.

If accounts stops, nobody can sign in, but alerts still go out. To switch it off again, run `docker compose stop accounts`, empty `COMPOSE_PROFILES`
and `ACCOUNTS_CHECK_KEYS`, and run `docker compose up --detach`. People's receivers then stay as they are, and you can manage them with your `BURST_TOKEN`.

To change the signing key, empty the line `ACCOUNTS_SIGNING_KEY` and run `./keys.sh` and `docker compose up --detach`. The old key stays good until you
take it out of `ACCOUNTS_CHECK_KEYS`, where it is the first of the two, and run `docker compose up --detach` again. If somebody may have copied it, do that at once.
Everyone then gets a new pass by themselves.

If somebody misuses the relay, run `./block.sh` on the server. It lists the accounts with their receivers. `./block.sh ID` deletes one of them with everything it has, and
the same GitHub user cannot sign in again. To let them back in, take their number out of the table `accounts.blocked`. Pausing somebody's receiver with your token is not
enough, because they can start it again.

To try all of this on your own computer with made-up alerts and a pretend GitHub, see the job `server` in
[ci.yml](../.github/workflows/ci.yml).

## Every time after that

`deploy/update.sh relay@ADDRESS TAG`. If the new version does not say its own name within 90 seconds, the one before is started again. The relay and
accounts always change together. Alerts that
come in meanwhile wait at NASA, and the relay picks them up when it is back. To go back by hand, give the older TAG. Versions from before
accounts existed only work after you have switched it off as described above.

## When something is wrong

GitHub sends an e-mail when a job of the outside check fails, once for each problem.

| The e-mail's log says | Look at |
|---|---|
| `The relay is down: no answer` | Is the server on? `ssh` to it, then `docker compose ps` and `docker compose logs --tail 50` in `/opt/burst-relay` |
| `The relay is down: the line to GCN is silent` | Look at [gcn.nasa.gov](https://gcn.nasa.gov) first. If NASA is fine, see `docker compose logs relay` |
| `The relay is down: no database` | `docker compose logs db`, and `df -h` for a full disk |
| `The last backup is from ...` | `systemctl status burst-backup` and `journalctl -u burst-backup` |

To see whether an alert got lost, run `docker compose exec relay /burst-relay compare -since 24h` in `/opt/burst-relay`. It compares what NASA still has with what is stored, and changes nothing.

## Getting a backup back for real

```
cd /opt/burst-relay
./backup.sh fetch NAME
./backup.sh restore NAME
```

This puts the backup into a new database and then swaps the two. The one from before stays there under another name, which the script tells you, and is
deleted with the first nightly backup after 30 days. If something goes wrong on the way, the script starts the relay again with the database it had.

What people deleted after the backup was made, accounts and API keys, is taken out of it again, and whoever was blocked stays blocked. This needs the damaged database to
still say who and what that was. If it can't, the script says so.

The originals of test alerts with a large sky map are not in the backup. The alerts themselves are, but asking for such an original then says that it was only kept for 7 days.

NASA keeps about a month of alerts, but the relay only asks for what came after its last place in the line. Alerts between the backup and the
damage are fetched again if you also add a line `GCN_GROUP=` with a new name to `.env` and run `docker compose up --detach`: the relay then starts from the oldest alert NASA still has, and skips the ones it
already stored.
