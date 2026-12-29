"""Client failover over socket pairs and HTTP handlers without binding ports."""
import http.client
import json
import socket
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

from run_client import Session, join
from run_server import ChatServer
from test_phase4 import LEADER as A, FIRST as B, SECOND as C
from web_chat import WebServer


class ResumeTests(unittest.TestCase):
    def setUp(self):
        self.nodes = {}
        for mock in (patch.object(ChatServer, "server_bind"), patch.object(ChatServer, "server_activate"),
                     patch("socket.create_connection", self.connect)):
            mock.start()
            self.addCleanup(mock.stop)
        self.c = self.start(C, None, 8082)
        self.a = self.start(A, C, 8080)
        self.client = Session(SimpleNamespace(name="Alice", host=A[0], port=A[1], discover=False))
        self.blocked = set()

    def start(self, addr, leader, port):
        node = ChatServer(addr, leader, port)
        self.nodes[addr] = node
        node.bully.start()
        self.addCleanup(node.server_close)
        return node

    def connect(self, address, timeout):
        target = self.nodes.get(address)
        if not target or target.closed or address in getattr(self, "blocked", set()):
            raise ConnectionRefusedError
        a, b = socket.socketpair()
        a.settimeout(timeout)
        target.process_request(b, ("127.0.0.1", 1234))
        return a

    def wait(self, condition):
        until = time.monotonic() + 5
        while not condition() and time.monotonic() < until:
            time.sleep(.015)
        self.assertTrue(condition())

    def run_client(self):
        worker = threading.Thread(target=self.client.run, daemon=True)
        worker.start()
        self.addCleanup(worker.join, 4)
        self.addCleanup(self.client.stop)
        self.assertTrue(self.client.ready.wait(3))

    def test_disconnect_replay_and_pending(self):
        self.c.deliver("Bob", "first", "before")
        self.wait(lambda: len(self.a.history) == 1)
        self.run_client()
        self.assertEqual(self.client.cursor, 1)
        self.blocked.add(C)
        self.a.server_close()
        self.wait(lambda: not self.client.ready.is_set())
        self.c.deliver("Bob", "missing", "during")
        pending = self.client.enqueue("queued")
        self.blocked.clear()
        self.wait(lambda: self.client.cursor == 3 and not self.client.pending)
        self.assertEqual([m["message_id"] for m in self.c.history.entries], ["first", "missing", pending])
        self.assertEqual(self.client.anchor, pending)

    def test_leader_crash_reconnect(self):
        self.client.args.port = C[1]
        self.run_client()
        self.client.enqueue("before")
        self.wait(lambda: self.client.cursor == len(self.a.history) == 1)
        self.c.server_close()
        self.wait(lambda: not self.a.leader)
        self.client.enqueue("after")
        self.wait(lambda: self.client.cursor == 2)
        self.assertEqual([m["content"] for m in self.a.history.entries], ["before", "after"])

    def test_replay_confirms_id_before_retry_and_refuses_other_room(self):
        session = self.client
        resources, *_ = join(A, "Alice", session)
        resources.close()
        mid = session.enqueue("unconfirmed")
        self.c.deliver("Alice", mid, "unconfirmed")
        resources, *_ = join(C, "Alice", session)
        resources.close()
        self.assertFalse(session.pending)
        self.assertEqual(session.cursor, 1)
        other = self.start(B, None, 8081)
        other.deliver("Alice", mid, "unconfirmed")
        with self.assertRaises(EOFError):
            join(B, "Alice", session)
        session.anchor = "wrong"
        with self.assertRaises(EOFError):
            join(C, "Alice", session)

    def test_http_cross_port(self):
        with patch.object(WebServer, "server_bind"), patch.object(WebServer, "server_activate"):
            web = WebServer(("127.0.0.1", 8082), self.c)
        web.server_port = 8082
        self.addCleanup(web.server_close)
        origin = "http://127.0.0.1:8080"

        def request(method, cluster, source=origin):
            conn = http.client.HTTPConnection("127.0.0.1", 8082)
            conn.sock, remote = socket.socketpair()
            conn.sock.settimeout(2)
            web.process_request(remote, A)
            headers = {"Origin": source, "Content-Type": "application/json"}
            if cluster:
                headers["X-Orbit-Room"] = cluster
            body = json.dumps(dict(type="CHAT", username="Alice", content="ok", message_id="one"))
            conn.request(method, "/messages" if method != "GET" else "/messages?after=1",
                         body if method == "POST" else None, headers)
            response = conn.getresponse()
            data = response.read()
            if response.status < 300:
                self.assertEqual(response.getheader("Access-Control-Allow-Origin"), origin)
            return response.status, data

        room = self.a.cluster_id
        self.assertEqual(room, self.c.cluster_id)
        self.assertEqual(request("OPTIONS", None)[0], 204)
        self.assertEqual(request("GET", "wrong")[0], 403)
        self.assertEqual(request("POST", room, "https://example.org")[0], 403)
        for _ in range(2):
            self.assertEqual(request("POST", room)[0], 202)
        code, raw = request("GET", room)
        self.assertEqual(code, 200)
        data = json.loads(raw)
        self.assertEqual(data["anchor"], "one")
        self.assertEqual(data["last"], 1)
        self.assertEqual(set(data["web_ports"]), {8080, 8082})
