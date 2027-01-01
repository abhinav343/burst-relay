"""The check from outside, and the record it keeps."""

import datetime as dt
import http.server
import json
import pathlib
import subprocess
import sys
import tempfile
import threading
import unittest

ROOT = pathlib.Path(__file__).parent.parent
sys.path.insert(0, str(ROOT / "scripts"))
import outside_check as oc  # noqa: E402

T0 = dt.datetime(2027, 1, 5, 10, 7, tzinfo=dt.timezone.utc)
FINE = oc.Look(True, 120, "")


def later(**k):
    return T0 + dt.timedelta(**k)


class Relay(http.server.ThreadingHTTPServer):
    def __init__(self, answers, backup=None):
        self.answers, self.asked = list(answers), 0
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def log_message(self, *a):
                pass

            def do_GET(self):
                if self.path == "/backup.txt":
                    status, body = (200, backup) if backup else (404, "")
                else:
                    outer.asked += 1
                    status, body = outer.answers.pop(0) if len(outer.answers) > 1 else outer.answers[0]
                self.send_response(status)
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body.encode())

        super().__init__(("127.0.0.1", 0), H)
        threading.Thread(target=self.serve_forever, daemon=True).start()
        self.url = f"http://127.0.0.1:{self.server_port}"


class Look(unittest.TestCase):
    def relay(self, *a, **k):
        r = Relay(*a, **k)
        self.addCleanup(r.server_close)
        self.addCleanup(r.shutdown)
        return r

    def test_up(self):
        x = oc.look(self.relay([(200, "{}")]).url, pause=0)
        self.assertTrue(x.up)
        self.assertEqual(x.why, "")
        self.assertGreaterEqual(x.ms, 0)

    def test_one_bad_answer_is_not_an_outage(self):
        r = self.relay([(502, ""), (200, "{}")])
        self.assertTrue(oc.look(r.url, pause=0).up)
        self.assertEqual(r.asked, 2)

    def test_down_says_what_the_relay_said(self):
        r = self.relay([(503, '{"error": "the line to GCN is silent"}')])
        x = oc.look(r.url, pause=0)
        self.assertEqual((x.up, x.why, r.asked), (False, "the line to GCN is silent", 3))

    def test_down_without_a_reason(self):
        self.assertEqual(oc.look(self.relay([(502, "<html>")]).url, pause=0).why, "HTTP 502")
        self.assertEqual(oc.look("http://127.0.0.1:1", pause=0).why, "no answer")

    def test_backup_time(self):
        r = self.relay([(200, "{}")], backup="2027-01-05T02:00:00Z\n")
        self.assertEqual(oc.backup_time(r.url), dt.datetime(2027, 1, 5, 2, tzinfo=dt.timezone.utc))
        self.assertIsNone(oc.backup_time(self.relay([(200, "{}")]).url))
        self.assertIsNone(oc.backup_time(self.relay([(200, "{}")], backup="soon").url))


class Record(unittest.TestCase):
    def test_days_are_counted(self):
        r = {}
        for i, x in enumerate([FINE, FINE, oc.Look(False, 0, "no answer"), FINE]):
            oc.add(r, later(minutes=15 * i), x, T0)
        self.assertEqual(r["days"], {"2027-01-05": [4, 3]})
        self.assertEqual(r["checks"][0], ["2027-01-05T10:07Z", 1, 120])
        self.assertEqual(r["started"], "2027-01-05T10:07Z")
        self.assertEqual(r["outages"], [{"from": "2027-01-05T10:37Z", "to": "2027-01-05T10:52Z", "why": "no answer"}])

    def test_one_alarm_for_each_outage(self):
        r, down = {}, oc.Look(False, 0, "no answer")
        said = [oc.add(r, later(minutes=15 * i), x, T0) for i, x in enumerate([FINE, down, down, down, FINE, down])]
        self.assertEqual([bool(s) for s in said], [False, True, False, False, False, True])
        self.assertEqual(len(r["outages"]), 2)
        self.assertIsNone(r["outages"][1]["to"])

    def test_old_checks_go_but_days_stay(self):
        r = {}
        for d in range(20):
            oc.add(r, later(days=d), FINE, later(days=d))
        self.assertEqual(len(r["days"]), 20)
        self.assertEqual(r["checks"][0][0], "2027-01-17T10:07Z")

    def test_a_late_backup_is_one_alarm(self):
        r = {}
        said = [oc.add(r, later(hours=h), FINE, T0) for h in (0, 25, 27, 28)]
        self.assertEqual([bool(s) for s in said], [False, False, True, False])
        self.assertIn("backup", said[2])
        self.assertFalse(oc.add(r, later(hours=29), FINE, later(hours=29)))
        self.assertFalse(r["backup_late"])

    def test_no_backup_at_all_is_noticed(self):
        r = {}
        said = [oc.add(r, later(hours=h), FINE, None) for h in (0, 25, 27)]
        self.assertEqual([bool(s) for s in said], [False, False, True])

    def test_backups_are_not_judged_while_the_relay_is_down(self):
        r = {}
        oc.add(r, T0, FINE, T0)
        oc.add(r, later(hours=27), oc.Look(False, 0, "no answer"), None)
        self.assertFalse(r["backup_late"])


class Program(unittest.TestCase):
    def test_from_start_to_end(self):
        relay = Relay([(200, "{}")], backup="2099-01-01T00:00:00Z")
        self.addCleanup(relay.server_close)
        self.addCleanup(relay.shutdown)
        with tempfile.TemporaryDirectory() as d:
            f = pathlib.Path(d, "status.json")
            for n in (1, 2):
                r = subprocess.run([sys.executable, ROOT / "scripts/outside_check.py", relay.url, f], capture_output=True, text=True)
                self.assertEqual((r.returncode, r.stdout), (0, ""), r.stderr)
                rec = json.loads(f.read_text())
                self.assertEqual(len(rec["checks"]), n)
                self.assertEqual(rec["url"], relay.url)
            f.write_text("{ broken")
            r = subprocess.run([sys.executable, ROOT / "scripts/outside_check.py", relay.url, f], capture_output=True, text=True)
            self.assertNotEqual(r.returncode, 0)
            self.assertEqual(f.read_text(), "{ broken", "a record it could not read was written over")


if __name__ == "__main__":
    unittest.main()
