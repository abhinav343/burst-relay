"""Receives alerts from Burst Relay. Needs nothing but Python.

    SECRET=whsec_... python3 receiver.py
"""
import base64, hmac, json, os, time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

key = base64.b64decode(os.environ["SECRET"].removeprefix("whsec_"))
seen = set()  # the relay sends an alert again if it is not sure that it arrived


class Receiver(BaseHTTPRequestHandler):
    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
        call, at, signature = (self.headers.get("webhook-" + x, "") for x in ("id", "timestamp", "signature"))
        right = "v1," + base64.b64encode(hmac.digest(key, f"{call}.{at}.".encode() + body, "sha256")).decode()
        if not hmac.compare_digest(right.encode(), signature.encode()) or abs(time.time() - int(at)) > 300:
            return self.send_error(401)  # not from the relay, or an old call played again
        message = json.loads(body)
        self.send_response(200)
        self.end_headers()
        if message["type"] == "challenge":  # the relay asks once whether you want alerts
            self.wfile.write(message["challenge"].encode())
        elif call not in seen:
            seen.add(call)
            print(message["notice"]["title"], flush=True)  # your telescope goes here


server = ThreadingHTTPServer(("127.0.0.1", int(os.environ.get("PORT", 9000))), Receiver)
print("listening on port", server.server_port, flush=True)
server.serve_forever()
