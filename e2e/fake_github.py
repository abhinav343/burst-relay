"""Stands in for GitHub's sign-in, so that the whole setup can be tried without it.

    python3 fake_github.py PORT

Anybody can be anybody here: type a user name. It checks what GitHub checks."""

import base64
import hashlib
import html
import json
import secrets
import sys
import zlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qsl, urlencode, urlsplit

CLIENT, SECRET = "practice-client", "practice-secret"
codes, tokens = {}, {}


class GitHub(BaseHTTPRequestHandler):
    def answer(self, status, body, kind="application/json", **headers):
        body = (body if isinstance(body, str) else json.dumps(body)).encode()
        self.send_response(status)
        for k, v in {"Content-Type": kind, "Content-Length": str(len(body)), **headers}.items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        path, asked = urlsplit(self.path).path, dict(parse_qsl(urlsplit(self.path).query))
        if path == "/user":
            name = tokens.get(self.headers.get("Authorization", "").removeprefix("Bearer "))
            return self.answer(200, {"id": zlib.crc32(name.encode()), "login": name}) if name else self.answer(401, {"message": "Bad credentials"})
        if path != "/login/oauth/authorize" or asked.get("client_id") != CLIENT:
            return self.answer(404, "not found", "text/plain")
        back = asked["redirect_uri"] + "?"
        if "no" in asked:
            return self.answer(302, "", Location=back + urlencode({"error": "access_denied", "state": asked["state"]}))
        if "login" in asked:
            code = secrets.token_hex(10)
            codes[code] = asked
            return self.answer(302, "", Location=back + urlencode({"code": code, "state": asked["state"]}))
        kept = "".join(f'<input type="hidden" name="{html.escape(k)}" value="{html.escape(v)}">' for k, v in asked.items())
        self.answer(200, f"""<!doctype html><title>Pretend GitHub</title><h1>Pretend GitHub</h1><form>{kept}
<label>Who are you? <input name="login" autofocus></label> <button id="yes">Sign in</button> <button id="no" name="no" value="1">Cancel</button></form>""", "text/html")

    def do_POST(self):
        form = dict(parse_qsl(self.rfile.read(int(self.headers["Content-Length"])).decode()))
        basic = "Basic " + base64.b64encode(f"{CLIENT}:{SECRET}".encode()).decode()
        asked = codes.pop(form.get("code"), None)
        proof = base64.urlsafe_b64encode(hashlib.sha256(form.get("code_verifier", "").encode()).digest()).decode().rstrip("=")
        if self.headers.get("Authorization") != basic or not asked or asked["code_challenge"] != proof or asked["redirect_uri"] != form.get("redirect_uri"):
            return self.answer(200, {"error": "bad_verification_code"})
        token = "gho_" + secrets.token_hex(10)
        tokens[token] = asked["login"]
        self.answer(200, {"access_token": token, "scope": "", "token_type": "bearer"})


if __name__ == "__main__":
    ThreadingHTTPServer(("", int(sys.argv[1])), GitHub).serve_forever()
