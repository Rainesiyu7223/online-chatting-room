"""Loopback-only browser interface to a ChatServer."""
import json
import re
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

from protocol import LIMIT, valid_text

ROOT = Path(__file__).with_name("web")
ASSETS = {"/": ("index.html", "text/html"), "/style.css": ("style.css", "text/css"),
          "/chat.js": ("chat.js", "text/javascript"), "/sky.svg": ("sky.svg", "image/svg+xml")}


class WebServer(ThreadingHTTPServer):
    def __init__(self, address, chat):
        self.chat = chat
        super().__init__(address, Handler)


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def log_request(self, *args):
        pass

    def local(self, preflight=False):
        hosts = {f"{host}:{self.server.server_port}" for host in ("127.0.0.1", "localhost")}
        host = self.headers.get("Host")
        if host not in hosts:
            return False
        origin = self.headers.get("Origin")
        cluster = self.headers.get("X-Orbit-Room")
        if cluster is not None and cluster != self.server.chat.cluster_id:
            return False
        if not origin or origin == "http://" + host:
            return True
        # A tab can outlive its original HTTP listener. Restrict cross-port
        # requests to loopback, the messages endpoint and this room only.
        if (urlsplit(self.path).path != "/messages" or
                not re.fullmatch(r"http://(?:127[.]0[.]0[.]1|localhost):[0-9]{1,5}", origin)):
            return False
        if not preflight and cluster != self.server.chat.cluster_id:
            return False
        self.cors = origin
        return True

    def do_OPTIONS(self):
        if not self.local(preflight=True):
            return self.reply(403, {})
        self.reply(204, b"")

    def reply(self, status, value, mime="application/json"):
        data = value if isinstance(value, bytes) else json.dumps(value).encode()
        self.send_response(status)
        if getattr(self, "cors", None):
            self.send_header("Access-Control-Allow-Origin", self.cors)
            self.send_header("Vary", "Origin")
            self.send_header("Access-Control-Allow-Methods", "GET, POST")
            self.send_header("Access-Control-Allow-Headers", "X-Orbit-Room, Content-Type")
        self.send_header("Content-Type", mime + "; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Security-Policy", "default-src 'self'; connect-src 'self' http://127.0.0.1:* http://localhost:*; frame-ancestors 'none'")
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if not self.local():
            return self.reply(403, {})
        url = urlsplit(self.path)
        if url.path in ASSETS:
            filename, mime = ASSETS[url.path]
            return self.reply(200, (ROOT / filename).read_bytes(), mime)
        if url.path != "/messages":
            return self.reply(404, {})
        try:
            after = int(parse_qs(url.query).get("after", ["0"])[0])
            if after < 0:
                raise ValueError
        except ValueError:
            return self.reply(400, {})
        chat = self.server.chat
        with chat.lock:
            ports = [port for (host, _), port in zip(chat.view, chat.web_ports)
                     if host == chat.server_address[0] and port]
            anchor = (chat.history.entries[after-1]["message_id"]
                      if 0 < after <= chat.committed else None)
            online = chat.bully.writable()
            data = dict(anchor=anchor, web_ports=ports, messages=chat.history.entries[after:min(after + 100, chat.committed)],
                        last=chat.committed, online=online,
                        term=chat.bully.term, electing=not online,
                        port=chat.server_address[1], role=("Paused" if not online else
                                                    "Follower" if chat.leader else "Leader"),
                        room=chat.cluster_id, view=chat.view, failure=chat.failure,
                        beats=chat.monitor.status(chat.view))
        self.reply(200, data)

    def do_POST(self):
        if not self.local() or self.headers.get_content_type() != "application/json":
            return self.reply(403, {})
        if self.path != "/messages":
            return self.reply(404, {})
        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= LIMIT:
                raise ValueError
            msg = json.loads(self.rfile.read(size).decode())
            if not isinstance(msg, dict) or not valid_text(msg.get("username"), 32):
                raise ValueError
            self.server.chat.publish(msg["username"].strip(), msg)
        except (ValueError, RecursionError):
            return self.reply(400, {})
        except OSError:
            return self.reply(503, {})
        self.reply(202, {})
