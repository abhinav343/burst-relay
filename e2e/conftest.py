"""Starts the stand-in for GCN, a receiver and the relay, then drives the page.

Needs TEST_DATABASE_URL, Go, and Chrome."""

import http.server
import json
import os
import pathlib
import socket
import subprocess
import threading
import time
import urllib.request
import uuid

import pytest
from selenium import webdriver
from selenium.webdriver.support.ui import WebDriverWait

ROOT = pathlib.Path(__file__).parent.parent
TOKEN = "page-test-token-1234"


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def until(f, seconds=20):
    end = time.time() + seconds
    while True:
        try:
            v = f()
            if v:
                return v
        except OSError:
            pass
        assert time.time() < end, "waited too long"
        time.sleep(0.1)


def one(d, css):
    return d.find_element("css selector", css)


def every(d, css):
    return d.find_elements("css selector", css)


def text(d, css):
    return one(d, css).text


class Receiver(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, bind="127.0.0.1", name="127.0.0.1"):
        self.calls, self.answer, self.agrees = [], 200, True
        outer = self

        class H(http.server.BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                outer.calls.append((dict(self.headers), body))
                self.send_response(outer.answer)
                self.end_headers()
                if body["type"] == "challenge" and outer.agrees:
                    self.wfile.write(body["challenge"].encode())

            def log_message(self, *a):
                pass

        super().__init__((bind, 0), H)
        threading.Thread(target=self.serve_forever, daemon=True).start()
        self.url = f"http://{name}:{self.server_port}/hook"

    def alerts(self):
        return [b for _, b in self.calls if "notice" in b]


class Relay:
    def __init__(self, bin_dir, env, port):
        self.path, self.env, self.url, self.proc = bin_dir / "burst-relay", env, f"http://127.0.0.1:{port}", None

    def start(self):
        self.proc = subprocess.Popen([self.path, "-env", "none"], env=self.env, stderr=subprocess.DEVNULL)
        until(lambda: self.get("/healthz"))

    def stop(self):
        self.proc.kill()
        self.proc.wait()

    def get(self, path):
        with urllib.request.urlopen(self.url + path, timeout=5) as r:
            return json.load(r)


@pytest.fixture(scope="session")
def programs(tmp_path_factory):
    d = tmp_path_factory.mktemp("bin")
    subprocess.run(["go", "build", "-o", str(d) + os.sep, "./cmd/..."], cwd=ROOT, check=True)
    if os.name == "nt":
        for p in d.glob("*.exe"):
            p.rename(p.with_suffix(""))
    return d


@pytest.fixture(scope="session")
def system(programs):
    base = os.environ["TEST_DATABASE_URL"]
    schema = "page_" + uuid.uuid4().hex[:10]
    psql = lambda q: subprocess.run(["psql", base, "-qc", q], check=True)
    psql(f"CREATE SCHEMA {schema}")
    broker, token, port, grpc = (free_port() for _ in range(4))
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GCN_", "BURST_"))} | {
        "DATABASE_URL": base + ("&" if "?" in base else "?") + "search_path=" + schema,
        "BURST_HTTP": f"127.0.0.1:{port}", "BURST_GRPC": f"127.0.0.1:{grpc}", "BURST_TOKEN": TOKEN, "BURST_ALLOW_PRIVATE_WEBHOOKS": "yes",
        "GCN_CLIENT_ID": "sim-client", "GCN_CLIENT_SECRET": "sim-secret", "GCN_BROKERS": f"127.0.0.1:{broker}",
        "GCN_TOKEN_URL": f"http://127.0.0.1:{token}/oauth2/token", "GCN_INSECURE": "yes", "BURST_SILENT_AFTER": "4s"}
    sim = lambda: subprocess.Popen([programs / "gcn-sim", "-broker", str(broker), "-token", str(token), "-gap", "400ms", "-speed", "300"], stdout=subprocess.DEVNULL)
    relay = Relay(programs, env, port)
    relay.sql = lambda q: psql(f"SET search_path = {schema}; {q}")
    relay.sim = sim()
    relay.new_sim = sim
    relay.start()
    until(lambda: relay.get("/v1/status")["notices"] > 20, 60)
    yield relay
    relay.stop()
    relay.sim.kill()
    relay.sim.wait()
    psql(f"DROP SCHEMA {schema} CASCADE")


def browser(*args):
    o = webdriver.ChromeOptions()
    for a in ("--headless=new", "--window-size=1360,900", "--force-prefers-reduced-motion", *args):
        o.add_argument(a)
    o.set_capability("goog:loggingPrefs", {"browser": "ALL"})
    d = webdriver.Chrome(options=o)
    d.wait = WebDriverWait(d, 15, poll_frequency=0.1, ignored_exceptions=(Exception,))
    return d


@pytest.fixture(scope="session")
def chrome():
    d = browser()
    yield d
    d.quit()


@pytest.fixture
def page(chrome, system):
    chrome.get(system.url)
    chrome.execute_script("sessionStorage.clear()")
    chrome.get(system.url)
    chrome.get_log("browser")
    chrome.wait.until(lambda d: every(d, "tr.row") and one(d, "#token-form").is_displayed())
    return chrome


@pytest.fixture
def receiver():
    r = Receiver()
    yield r
    r.shutdown()
    r.server_close()
