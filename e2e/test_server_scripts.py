"""The scripts that run on the server: backup.sh and switch.sh.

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
import unittest
import urllib.parse
import uuid

DEPLOY = pathlib.Path(__file__).parent.parent / "deploy"
DB = os.environ.get("TEST_DATABASE_URL", "")
PG = os.environ.get("TEST_PG", "env")
TABLES = """CREATE TABLE notices (seq bigserial PRIMARY KEY, received_at timestamptz NOT NULL, raw text NOT NULL);
CREATE TABLE subscriptions (id text PRIMARY KEY);
INSERT INTO notices (received_at, raw) SELECT '2027-01-05 10:00Z', repeat(md5(i::text), 20) FROM generate_series(1, 3000) i;
INSERT INTO subscriptions VALUES ('a'), ('b');"""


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
        shutil.copy(DEPLOY / "backup.sh", self.dir)
        (self.dir / "state").mkdir()
        self.azure = Azure()
        self.addCleanup(self.azure.server_close)
        self.addCleanup(self.azure.shutdown)
        (self.dir / ".env").write_text(f"TAG=x\nBACKUP_URL={self.azure.url}/backups\n")
        place = f"PGHOST={u.hostname} PGPORT={u.port or 5432}"
        pg = f"env {place}" if PG == "env" else re.sub(r"(--network host)", rf"\1 -e PGHOST={u.hostname} -e PGPORT={u.port or 5432}", PG)
        self.env = {**os.environ, "PG": pg, "DB": self.db, "DB_USER": u.username, "IDENTITY_URL": self.azure.url + "/token", "RETRY": "0"}
        self.sql("postgres", f"CREATE DATABASE {self.db}")
        self.addCleanup(self.sql, "postgres", f"DROP DATABASE {self.db}")
        self.sql(self.db, TABLES)

    def sql(self, db, text):
        r = subprocess.run([*shlex.split(self.env["PG"]), "psql", "-U", self.env["DB_USER"], "-d", db, "-v", "ON_ERROR_STOP=1", "-Atq"],
                           input=text, capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, r.stderr)
        return r.stdout.strip()

    def run_it(self, *args, **env):
        return subprocess.run(["sh", self.dir / "backup.sh", *args], capture_output=True, text=True, env={**self.env, **env})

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

    def test_names_stay_in_the_folder(self):
        for name in ("../x", "a/b.dump", "", ".env"):
            self.assertNotEqual(self.run_it("fetch", name).returncode, 0, name)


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

            def do_GET(self):  # "broken" never answers as itself
                tag = outer.tag()
                body = json.dumps({"version": tag}).encode()
                self.send_response(503 if tag == "broken" else 200)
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
            **os.environ, "PATH": f"{self.dir}/bin:{os.environ['PATH']}", "LOGDIR": str(self.dir), "STATUS_URL": f"http://127.0.0.1:{self.http.server_port}/v1/status", "WAIT": "2"})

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
