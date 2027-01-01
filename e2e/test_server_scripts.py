"""The scripts that run on the server: backup.sh, switch.sh, keys.sh and accounts-db.sh.

Needs TEST_DATABASE_URL and the PostgreSQL programs. TEST_PG says how to run
them if they are not on this computer, for example:
docker run --rm -i --network host -e PGPASSWORD=ci-only postgres:17-alpine
"""

import base64
import hashlib
import http.server
import json
import os
import pathlib
import re
import shlex
import shutil
import subprocess
import tempfile
import threading
import time
import unittest
import urllib.parse
import uuid

DEPLOY = pathlib.Path(__file__).parent.parent / "deploy"
DB = os.environ.get("TEST_DATABASE_URL", "")
PG = os.environ.get("TEST_PG", "env")
TABLES = """CREATE TABLE notices (seq bigserial PRIMARY KEY, received_at timestamptz NOT NULL, raw text NOT NULL);
CREATE TABLE subscriptions (id text PRIMARY KEY, owner text NOT NULL DEFAULT '', url text NOT NULL DEFAULT '');
CREATE TABLE removed_owners (owner text PRIMARY KEY, removed_at timestamptz NOT NULL);
INSERT INTO notices (received_at, raw) SELECT '2027-01-05 10:00Z', repeat(md5(i::text), 20) FROM generate_series(1, 3000) i;
INSERT INTO subscriptions VALUES ('a'), ('b');"""
ANN, BEN = "00000000-0000-0000-0000-00000000000a", "00000000-0000-0000-0000-00000000000b"
KEY1, KEY2 = "00000000-0000-0000-0000-0000000000c1", "00000000-0000-0000-0000-0000000000c2"
# The same tables as the real ones, so that the scripts and accounts cannot drift apart.
ACCOUNTS = f"""SET search_path = accounts;
{(DEPLOY.parent / "accounts/src/main/resources/db/migration/V1__start.sql").read_text()}
INSERT INTO accounts VALUES ('{ANN}', 101, 'ann', '2027-01-05Z'), ('{BEN}', 102, 'ben', '2027-01-05Z');
INSERT INTO api_keys VALUES ('{KEY1}', '{BEN}', 'one', 'brk_1', '1', '2027-01-05Z'), ('{KEY2}', '{BEN}', 'two', 'brk_2', '2', '2027-01-05Z');"""


class Azure(http.server.ThreadingHTTPServer):
    """Hands out a token and stores files, like the two services backup.sh talks to."""

    def __init__(self):
        self.files, self.refuse, self.seen = {}, 0, []
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def answer(self, status, body=b""):
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def allowed(self):
                return self.headers["Authorization"] == "Bearer secret-token" and self.headers["x-ms-version"]

            def do_GET(self):
                path, _, query = self.path.partition("?")
                if path == "/token":
                    return self.answer(200 if self.headers["Metadata"] == "true" else 400, b'{"access_token": "secret-token"}')
                if not self.allowed():
                    return self.answer(403)
                if "comp=list" in query:
                    names = "".join(f"<Blob><Name>{n}</Name></Blob>" for n in sorted(outer.files))
                    return self.answer(200, f"<?xml version='1.0'?><EnumerationResults><Blobs>{names}</Blobs></EnumerationResults>".encode())
                name = path.rsplit("/", 1)[1]
                self.answer(200, outer.files[name]) if name in outer.files else self.answer(404)

            def do_PUT(self):
                body = self.rfile.read(int(self.headers["Content-Length"]))
                outer.seen.append(dict(self.headers))
                if outer.refuse or not self.allowed():
                    return self.answer(outer.refuse or 403)
                if base64.b64encode(hashlib.md5(body).digest()).decode() != self.headers["Content-MD5"]:
                    return self.answer(400)
                outer.files[self.path.rsplit("/", 1)[1]] = body
                self.answer(201)

        super().__init__(("127.0.0.1", 0), H)
        threading.Thread(target=self.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server_port}"


@unittest.skipUnless(DB, "TEST_DATABASE_URL is not set")
class Backup(unittest.TestCase):
    def setUp(self):
        u = urllib.parse.urlsplit(DB)
        self.db = "backup_test_" + uuid.uuid4().hex[:8]
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        for f in ("backup.sh", "accounts-db.sh", "block.sh"):
            shutil.copy(DEPLOY / f, self.dir)
        (self.dir / "bin").mkdir()
        (self.dir / "bin/docker").write_text('#!/bin/sh\necho "$@" >> "$LOGDIR/calls"\n')
        (self.dir / "bin/docker").chmod(0o755)
        (self.dir / "state").mkdir()
        self.azure = Azure()
        self.addCleanup(self.azure.server_close)
        self.addCleanup(self.azure.shutdown)
        (self.dir / ".env").write_text(f"TAG=x\nBACKUP_URL={self.azure.url}/backups\n")
        place = f"PGHOST={u.hostname} PGPORT={u.port or 5432}"
        pg = f"env {place}" if PG == "env" else re.sub(r"(--network host)", rf"\1 -e PGHOST={u.hostname} -e PGPORT={u.port or 5432}", PG)
        if pg.startswith("docker "):  # the real one, not the one in bin above
            pg = shutil.which("docker") + pg.removeprefix("docker")
        self.role = self.db + "_user"  # users belong to the whole server, so each test has its own
        self.env = {**os.environ, "PG": pg, "DB": self.db, "DB_USER": u.username, "IDENTITY_URL": self.azure.url + "/token", "RETRY": "0",
                    "ACCOUNTS_DB_USER": self.role, "LOGDIR": str(self.dir), "PATH": f"{self.dir}/bin:{os.environ['PATH']}"}
        self.addCleanup(self.sql, "postgres", f"DROP ROLE IF EXISTS {self.role}")
        self.sql("postgres", f"CREATE DATABASE {self.db}")
        self.addCleanup(self.drop_all)
        self.sql(self.db, TABLES)

    def databases(self):
        return self.sql("postgres", f"SELECT datname FROM pg_database WHERE datname LIKE '{self.db}%' ORDER BY 1").split()

    def drop_all(self):
        for db in self.databases():
            self.sql("postgres", f"DROP DATABASE {db} WITH (FORCE)")

    def sql(self, db, text, ok=True):
        r = subprocess.run([*shlex.split(self.env["PG"]), "psql", "-U", self.env["DB_USER"], "-d", db, "-v", "ON_ERROR_STOP=1", "-Atq"],
                           input=text, capture_output=True, text=True)
        self.assertEqual(r.returncode == 0, ok, r.stderr)
        return r.stdout.strip() if ok else r.stderr

    def run_it(self, *args, script="backup.sh", **env):
        return subprocess.run(["sh", self.dir / script, *args], capture_output=True, text=True, env={**self.env, **env})

    def accounts_db(self):
        r = self.run_it(script="accounts-db.sh")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertNotIn("pass0word", r.stdout + r.stderr)

    def as_accounts(self, text, ok=True):
        return self.sql(self.db, f"SET ROLE {self.role}; {text}", ok)

    def nothing_saved(self, r):
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(self.azure.files, {})
        self.assertFalse((self.dir / "state/backup.txt").exists(), "a failed backup was noted as a good one")

    def test_there_and_back(self):
        r = self.run_it("save")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertRegex((self.dir / "state/backup.txt").read_text(), r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ\n$")
        [name] = self.azure.files
        self.assertEqual(self.run_it("list").stdout.split(), [name])
        r = self.run_it("fetch", name)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual((self.dir / name).read_bytes(), self.azure.files[name])
        r = self.run_it("try", name)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertIn("3000 alerts, 2 receivers", r.stdout)
        self.assertIn("2027-01-05 10:00:00", r.stdout)
        self.assertEqual(self.sql("postgres", f"SELECT count(*) FROM pg_database WHERE datname LIKE '{self.db}_try%'"), "0", "the trial database was left behind")
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM notices"), "3000", "the live database was touched")

    def test_sky_maps_of_tests_stay_out(self):
        # A server that has not made the new table yet gets the new script first.
        self.assertEqual(self.run_it("save").returncode, 0)
        [(before, dump)] = self.azure.files.items()
        (self.dir / before).write_bytes(dump)
        self.azure.files.clear()
        up = (DEPLOY.parent / "internal/store/migrations/00004_test_maps.sql").read_text()
        self.sql(self.db, up + "INSERT INTO test_maps SELECT seq, sha256(raw::bytea) FROM notices WHERE seq <= 7;")
        time.sleep(1.1)  # the name has the second in it
        r = self.run_it("save")
        self.assertEqual(r.returncode, 0, r.stderr)
        [(after, dump)] = self.azure.files.items()
        (self.dir / after).write_bytes(dump)
        for name in (before, after):
            r = self.run_it("try", name)
            self.assertEqual(r.returncode, 0, r.stderr)
            self.assertIn("3000 alerts, 2 receivers", r.stdout)
        r = self.run_it("restore", after)
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM notices"), "3000")
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM test_maps"), "0", "the backup has the sky maps in it")

    def test_a_dump_that_fails(self):
        self.nothing_saved(self.run_it("save", DB="no_such_database"))

    def test_a_dump_that_is_cut_short(self):
        # Says all is well, but hands over only the first part.
        fake = self.dir / "pg"
        fake.write_text(f'#!/bin/sh\nif [ "$1" = pg_dump ]; then {self.env["PG"]} "$@" | head -c 20000; else exec {self.env["PG"]} "$@"; fi\n')
        fake.chmod(0o755)
        self.nothing_saved(self.run_it("save", PG=str(fake)))

    def test_an_upload_that_is_refused(self):
        self.azure.refuse = 403
        self.nothing_saved(self.run_it("save"))

    def test_a_file_that_is_not_a_backup(self):
        (self.dir / "burst-x.dump").write_text("hello")
        r = self.run_it("try", "burst-x.dump")
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(self.sql("postgres", f"SELECT count(*) FROM pg_database WHERE datname LIKE '{self.db}_try%'"), "0")

    def test_accounts_has_its_own_corner(self):
        self.assertNotEqual(self.run_it(script="accounts-db.sh").returncode, 0, "there is no password yet")
        with open(self.dir / ".env", "a") as f:
            f.write("ACCOUNTS_DB_PASSWORD=pass0word\n")
        self.accounts_db()
        self.as_accounts(ACCOUNTS)
        self.accounts_db()  # again, with something in it
        self.assertEqual(self.as_accounts("SELECT count(*) FROM accounts.accounts"), "2")
        for text in ("SELECT * FROM subscriptions", "DELETE FROM notices", "CREATE TABLE public.x (i int)"):
            self.assertIn("permission denied", self.as_accounts(text, ok=False))
        self.assertEqual(self.sql("postgres", f"SELECT rolsuper OR rolcreatedb OR rolcreaterole FROM pg_roles WHERE rolname = '{self.role}'"), "f")

    def restored(self, *more):
        r = self.run_it("save")
        self.assertEqual(r.returncode, 0, r.stderr)
        [name] = self.azure.files
        self.assertEqual(self.run_it("fetch", name).returncode, 0)
        self.sql(self.db, "DELETE FROM notices; " + " ".join(more))
        # Somebody is looking at the damaged database in another window.
        looking = subprocess.Popen([*shlex.split(self.env["PG"]), "psql", "-U", self.env["DB_USER"], "-d", self.db, "-c", "SELECT pg_sleep(60)"],
                                   stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(looking.wait)
        self.addCleanup(looking.kill)
        for _ in range(100):
            if self.sql("postgres", f"SELECT count(*) FROM pg_stat_activity WHERE datname = '{self.db}'") == "1":
                break
            time.sleep(0.1)
        r = self.run_it("restore", name)
        self.assertEqual((r.returncode, r.stderr), (0, ""))
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM notices"), "3000")
        self.assertEqual(len(self.databases()), 2, "the one from before should still be there")
        calls = (self.dir / "calls").read_text().splitlines()
        self.assertEqual((calls[0], calls[-1]), ("compose --profile accounts stop relay accounts", "compose up --detach"))

    def test_restoring_for_real(self):
        with open(self.dir / ".env", "a") as f:
            f.write("ACCOUNTS_DB_PASSWORD=pass0word\n")
        self.accounts_db()
        self.as_accounts(ACCOUNTS)
        self.sql(self.db, f"INSERT INTO subscriptions VALUES ('c', '{ANN}'), ('d', '{BEN}')")
        # Ann deletes her account after the backup was made.
        self.restored(f"DELETE FROM subscriptions WHERE owner = '{ANN}'; DELETE FROM accounts.accounts WHERE id = '{ANN}'; INSERT INTO removed_owners VALUES ('{ANN}', now());",
                      f"DELETE FROM accounts.api_keys WHERE id = '{KEY1}'; INSERT INTO accounts.removed_keys VALUES ('{KEY1}', now());")
        self.assertEqual(self.as_accounts("SELECT id FROM accounts.api_keys"), KEY2, "a deleted key works again")
        self.assertEqual(self.as_accounts("SELECT id FROM accounts.accounts"), BEN, "Ann came back with the backup")
        self.assertEqual(self.sql(self.db, "SELECT string_agg(id, '' ORDER BY id) FROM subscriptions"), "abd")
        self.assertEqual(self.sql(self.db, "SELECT owner FROM removed_owners"), ANN)
        self.assertIn("2 accounts", self.run_it("try", next(iter(self.azure.files))).stdout)

    def test_restoring_without_accounts(self):
        self.restored()

    def half_way(self, script):
        """Restores while `script` runs at the moment of the swap, and returns what the relay was told last."""
        self.run_it("save")
        [name] = self.azure.files
        self.run_it("fetch", name)
        self.sql(self.db, "DELETE FROM notices WHERE seq > 7")
        fake = self.dir / "pg"
        fake.write_text(f'#!/bin/sh\npg() {{ {self.env["PG"]} "$@"; }}\ncase "$*" in *RENAME*) {script} ;; esac\n{self.env["PG"]} "$@"\n')
        fake.chmod(0o755)
        r = self.run_it("restore", name, PG=str(fake))
        return r, (self.dir / "calls").read_text().splitlines()[-1]

    def test_a_restore_that_fails_does_not_leave_the_relay_stopped(self):
        user = self.env["DB_USER"]
        r, last = self.half_way(f"""new=$(echo "$*" | grep -o "{self.db}_new_[0-9]*" | head -1); pg psql -U {user} -d "$new" -c 'SELECT pg_sleep(8)' > /dev/null 2>&1 < /dev/null & sleep 1""")
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(last, "compose up --detach", "the relay stays stopped")
        self.assertIn("the database it had", r.stderr)
        self.assertIn(self.db, self.databases())
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM notices"), "7")

    def test_a_restore_that_is_interrupted_does_not_leave_the_relay_stopped(self):
        r, last = self.half_way("kill -HUP $PPID")  # the line to the server breaks
        self.assertNotEqual(r.returncode, 0)
        self.assertEqual(last, "compose up --detach", "the relay stays stopped")
        self.assertIn("is in use", r.stdout)  # the swap itself was still made
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM notices"), "3000")

    def test_old_copies_go(self):
        old, new = (time.strftime("%Y%m%d", time.gmtime(time.time() - d * 86400)) for d in (32, 28))
        for day in (old, new):
            self.sql("postgres", f"CREATE DATABASE {self.db}_before_{day}_120000")
            (self.dir / f"burst-{day}T120000Z.dump").write_text("x")
        self.sql("postgres", f"CREATE DATABASE {self.db}_before_mine")
        self.assertEqual(self.run_it("save").returncode, 0)
        self.assertEqual(self.databases(), [self.db, f"{self.db}_before_{new}_120000", f"{self.db}_before_mine"])
        self.assertEqual([p.name for p in self.dir.glob("*.dump")], [f"burst-{new}T120000Z.dump"])

    def test_blocking_somebody(self):
        with open(self.dir / ".env", "a") as f:
            f.write("ACCOUNTS_DB_PASSWORD=pass0word\n")
        self.accounts_db()
        self.as_accounts(ACCOUNTS)
        self.sql(self.db, f"INSERT INTO subscriptions VALUES ('c', '{ANN}'), ('d', '{BEN}')")
        r = self.run_it(script="block.sh")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertRegex(r.stdout, rf"(?m)^{ANN} .*\bann\b.*\bc\b")
        for wrong in ("ann", "x' OR '1'='1", "", KEY1):
            self.assertNotEqual(self.run_it(wrong, script="block.sh").returncode, 0, wrong)
        self.assertEqual(self.sql(self.db, "SELECT count(*) FROM removed_owners"), "0")
        r = self.run_it(ANN, script="block.sh")
        self.assertEqual(r.returncode, 0, r.stderr)
        self.assertEqual(self.sql(self.db, "SELECT string_agg(id, '' ORDER BY id) FROM subscriptions"), "abd")
        self.assertEqual(self.sql(self.db, "SELECT owner FROM removed_owners"), ANN)
        self.assertEqual(self.as_accounts("SELECT id FROM accounts.accounts"), BEN)
        self.assertEqual(self.as_accounts("SELECT github_id FROM accounts.blocked"), "101")
        # A backup brings neither them nor their block to an end.
        self.sql(self.db, f"INSERT INTO accounts.accounts VALUES ('{KEY1}', 101, 'ann', now()); DELETE FROM accounts.blocked")
        self.run_it("save")
        [name] = self.azure.files
        self.run_it("fetch", name)
        self.sql(self.db, "INSERT INTO accounts.blocked VALUES (101, now())")
        r = self.run_it("restore", name)
        self.assertEqual((r.returncode, r.stderr), (0, ""))
        self.assertEqual(self.as_accounts("SELECT github_id FROM accounts.blocked"), "101")
        self.assertEqual(self.as_accounts("SELECT id FROM accounts.accounts"), BEN)

    def test_restoring_something_broken_changes_nothing(self):
        (self.dir / "burst-x.dump").write_text("hello")
        self.assertNotEqual(self.run_it("restore", "burst-x.dump").returncode, 0)
        self.assertEqual(self.databases(), [self.db])
        self.assertFalse((self.dir / "calls").exists(), "the relay was stopped for nothing")

    def test_names_stay_in_the_folder(self):
        for name in ("../x", "a/b.dump", "", ".env"):
            self.assertNotEqual(self.run_it("fetch", name).returncode, 0, name)


class Keys(unittest.TestCase):
    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        shutil.copy(DEPLOY / "keys.sh", self.dir)
        shutil.copy(DEPLOY / "env.example", self.dir / ".env")

    def run_it(self):
        r = subprocess.run(["sh", self.dir / "keys.sh"], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        text = (self.dir / ".env").read_text()
        made = dict(re.findall(r"^(ACCOUNTS_\w+)=(.+)$", text, re.M))
        self.assertEqual(set(made), {"ACCOUNTS_DB_PASSWORD", "ACCOUNTS_SIGNING_KEY", "ACCOUNTS_CHECK_KEYS"})
        for v in made.values():
            self.assertNotIn(v, r.stdout + r.stderr)
        self.assertEqual((self.dir / ".env").stat().st_mode & 0o77, 0)
        return text, made

    def public(self, private):
        der = subprocess.run(["openssl", "pkey", "-inform", "DER", "-pubout", "-outform", "DER"], input=base64.b64decode(private), capture_output=True, check=True).stdout
        return base64.b64encode(der).decode()

    def test_fills_in_what_is_empty_and_nothing_else(self):
        before = (self.dir / ".env").read_text()
        text, made = self.run_it()
        self.assertEqual(re.sub(r"^(ACCOUNTS_\w+=).*", r"\1", text, flags=re.M), before)
        self.assertEqual(self.public(made["ACCOUNTS_SIGNING_KEY"]), made["ACCOUNTS_CHECK_KEYS"])
        # Java only reads the form called PKCS 8. It begins with version 0, the older one with version 1.
        self.assertEqual(base64.b64decode(made["ACCOUNTS_SIGNING_KEY"])[3:6], b"\x02\x01\x00")
        self.assertGreaterEqual(len(made["ACCOUNTS_DB_PASSWORD"]), 32)
        self.assertEqual(self.run_it()[0], text, "a second time changed something")

    def test_an_old_env_gets_the_lines_added(self):
        (self.dir / ".env").write_text("SITE=x\nTAG=y")
        text, _ = self.run_it()
        self.assertTrue(text.startswith("SITE=x\nTAG=y\n"))

    def test_a_new_signing_key_keeps_the_old_one_good(self):
        text, old = self.run_it()
        (self.dir / ".env").write_text(re.sub(r"^ACCOUNTS_SIGNING_KEY=.*", "ACCOUNTS_SIGNING_KEY=", text, flags=re.M))
        _, new = self.run_it()
        self.assertEqual(new["ACCOUNTS_CHECK_KEYS"].split(","), [old["ACCOUNTS_CHECK_KEYS"], self.public(new["ACCOUNTS_SIGNING_KEY"])])


class Switch(unittest.TestCase):
    """switch.sh with a docker that only writes down what it was told."""

    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.dir)
        shutil.copy(DEPLOY / "switch.sh", self.dir)
        (self.dir / ".env").write_text("GCN_CLIENT_ID=keep=me\nTAG=old\n")
        (self.dir / "bin").mkdir()
        (self.dir / "bin/docker").write_text('#!/bin/sh\necho "$@ $(grep ^TAG= "$LOGDIR/.env")" >> "$LOGDIR/calls"\ncase "$*" in *pull*) [ "$TAG" != missing ];; esac\n')
        (self.dir / "bin/docker").chmod(0o755)
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):  # "broken" never answers as itself, and in "half" only accounts is broken
                tag = outer.tag()
                body = json.dumps({"version": tag}).encode()
                self.send_response(503 if tag == "broken" or tag == "half" and self.path.startswith("/account") else 200)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

        self.http = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
        threading.Thread(target=self.http.serve_forever, daemon=True).start()
        self.addCleanup(self.http.server_close)
        self.addCleanup(self.http.shutdown)

    def tag(self):
        return re.search(r"^TAG=(.*)$", (self.dir / ".env").read_text(), re.M)[1]

    def run_it(self, *args):
        return subprocess.run(["sh", self.dir / "switch.sh", *args], capture_output=True, text=True, env={
            **os.environ, "PATH": f"{self.dir}/bin:{os.environ['PATH']}", "LOGDIR": str(self.dir), "STATUS_URL": f"http://127.0.0.1:{self.http.server_port}/v1/status",
            "ACCOUNTS_URL": f"http://127.0.0.1:{self.http.server_port}/account/version", "WAIT": "2"})

    def test_a_good_version_stays(self):
        r = self.run_it("new")
        self.assertEqual((r.returncode, self.tag()), (0, "new"), r.stderr)
        self.assertIn("GCN_CLIENT_ID=keep=me\n", (self.dir / ".env").read_text())

    def test_a_version_that_does_not_start_is_undone(self):
        r = self.run_it("broken")
        self.assertEqual((r.returncode, self.tag()), (1, "old"))
        self.assertIn("up -d", (self.dir / "calls").read_text().splitlines()[-1].replace("--detach", "-d"))
        self.assertIn("TAG=old", (self.dir / "calls").read_text().splitlines()[-1])
        self.assertIn("old is running again", r.stderr)

    def test_both_programs_go_back_together(self):
        self.assertEqual(self.run_it("half").returncode, 0, "without accounts only the relay counts")
        (self.dir / ".env").write_text("COMPOSE_PROFILES=accounts\nTAG=old\n")
        r = self.run_it("half")
        self.assertEqual((r.returncode, self.tag()), (1, "old"))
        self.assertIn("old is running again", r.stderr)
        self.assertEqual(self.run_it("new").returncode, 0)

    def test_a_version_that_does_not_exist_changes_nothing(self):
        r = self.run_it("missing")
        self.assertEqual((r.returncode, self.tag()), (1, "old"))
        self.assertNotIn(" up ", (self.dir / "calls").read_text())

    def test_strange_names_are_refused(self):
        for name in ("a b", "x/y", "$(id)", ""):
            self.assertNotEqual(self.run_it(name).returncode, 0, name)
            self.assertEqual(self.tag(), "old")


if __name__ == "__main__":
    unittest.main()
