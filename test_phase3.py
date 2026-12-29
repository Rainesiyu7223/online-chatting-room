"""Integration tests with real streams, without opening listening ports."""
import http.client
import json
import socket
import unittest
from unittest.mock import patch

from history import History
from protocol import encode, receive
from run_server import ChatServer
from web_chat import WebServer


def message(seq):
    return dict(type="MESSAGE", seq=seq, message_id=str(seq), username="Alice", content="你好")


class HistoryTests(unittest.TestCase):
    def test_gap_duplicate_replay(self):
        log = History()
        released = []
        for seq in [1, 3, 3]:
            released.extend(log.append(message(seq)))
        self.assertEqual(log.gap(), (2, 2))
        self.assertEqual(len(log), 1)
        released.extend(log.append(message(2)))
        self.assertEqual(released, [message(i) for i in range(1, 4)])
        self.assertEqual(log.replay(2, 3), released[1:])
        self.assertEqual(log.append(message(1)), [])
        for bad in [dict(message(2), content="conflict"), dict(message(4), message_id="1")]:
            with self.assertRaises(ValueError):
                log.append(bad)
        with self.assertRaises(ValueError):
            log.replay(0, 3)


class StreamTests(unittest.TestCase):
    def setUp(self):
        for method in ("server_bind", "server_activate"):
            mock = patch.object(ChatServer, method)
            mock.start()
            self.addCleanup(mock.stop)
        self.leader = ChatServer(("127.0.0.1", 5002))
        self.addCleanup(self.leader.server_close)

    def connect(self, server):
        local, remote = socket.socketpair()
        local.settimeout(3)
        self.addCleanup(local.close)
        server.process_request(remote, ("127.0.0.1", 1234))
        return local

    def reader(self, sock):
        stream = sock.makefile("rb")
        self.addCleanup(stream.close)
        return stream

    def follower(self, link):
        with patch("socket.create_connection", return_value=link):
            server = ChatServer(("127.0.0.1", 5003), self.leader.server_address)
        self.addCleanup(server.server_close)
        return server

    def test_retry_missing_frame(self):
        a, b = socket.socketpair()
        self.addCleanup(b.close)
        b.settimeout(3)
        b.sendall(encode(dict(type="READY", last_seq=0, view=[self.leader.server_address])))
        b.sendall(encode(dict(type="VIEW", committed=0, last_seq=0, sessions=[self.leader.room_id, "a"*32],
                              view=[self.leader.server_address, ("127.0.0.1", 5003)])))
        with patch("run_server.uuid.uuid4") as uid:
            uid.return_value.hex = "a"*32
            follower = self.follower(a)
        reader = self.reader(b)
        self.assertEqual(receive(reader)["type"], "PEER")
        self.assertEqual(receive(reader)["type"], "SYNCED")
        sock = self.connect(follower)
        stream = self.reader(sock)
        sock.sendall(encode(dict(type="JOIN", username="Bob")))
        self.assertEqual(receive(stream)["last_seq"], 0)
        for i in (1, 3, 3):
            b.sendall(encode(message(i)))
        self.assertEqual(receive(reader), dict(type="REPLICA_ACK", last_seq=1))
        b.sendall(encode(dict(type="COMMIT", last_seq=3)))
        for _ in range(2):
            self.assertEqual(receive(reader), dict(type="NACK", first=2, last=2))
        b.sendall(encode(message(2)))
        self.assertEqual(receive(reader), dict(type="REPLICA_ACK", last_seq=3))
        self.assertEqual([receive(stream) for _ in range(3)], [message(i) for i in (1, 2, 3)])

    def test_peer_range(self):
        for i in range(3):
            self.leader.deliver("Alice", str(i+1), "你好")
        peer = self.connect(self.leader)
        stream = self.reader(peer)
        peer.sendall(encode(dict(type="PEER", session="b"*32, node=("127.0.0.1", 5003))))
        self.assertEqual(receive(stream)["last_seq"], 3)
        self.assertEqual([receive(stream) for _ in range(3)], [message(i) for i in (1, 2, 3)])
        peer.sendall(encode(dict(type="SYNCED", last_seq=3)))
        self.assertEqual(receive(stream)["type"], "VIEW")
        peer.sendall(encode(dict(type="NACK", first=2, last=3)))
        self.assertEqual([receive(stream), receive(stream)], [message(2), message(3)])

    def request(self, path, body=None):
        conn = http.client.HTTPConnection("127.0.0.1", 8080)
        conn.sock = self.connect(self.web)
        conn.request("GET" if body is None else "POST", path,
                     None if body is None else json.dumps(body), {"Content-Type": "application/json"})
        response = conn.getresponse()
        return response.status, response.read()

    def test_web_and_terminal(self):
        for i in range(300):
            self.leader.deliver("Alice", str(i+1), "你好")
        follower = self.follower(self.connect(self.leader))
        self.assertEqual(follower.history.entries, self.leader.history.entries)
        with patch.object(WebServer, "server_bind"), patch.object(WebServer, "server_activate"):
            self.web = WebServer(("127.0.0.1", 8080), follower)
        self.web.server_port = 8080
        self.addCleanup(self.web.server_close)
        for path in ["/", "/chat.js", "/style.css", "/sky.svg"]:
            self.assertEqual(self.request(path)[0], 200)
        self.assertEqual(self.request("/messages", {})[0], 400)
        terminal = self.connect(self.leader)
        stream = self.reader(terminal)
        terminal.sendall(encode(dict(type="JOIN", username="Bob")))
        self.assertEqual(receive(stream)["last_seq"], 300)
        terminal.sendall(encode(dict(type="CHAT", message_id="301", content="Hi")))
        self.assertEqual(receive(stream)["seq"], 301)
        browser = self.connect(follower)
        echo = self.reader(browser)
        browser.sendall(encode(dict(type="JOIN", username="Observer")))
        cursor = receive(echo)["last_seq"]
        self.assertEqual(self.request("/messages", dict(message(302), type="CHAT"))[0], 202)
        self.assertEqual(receive(stream), message(302))
        for _ in range(302 - cursor):
            receive(echo)
        status, data = self.request("/messages?after=300")
        self.assertEqual(status, 200)
        self.assertEqual([m["username"] for m in json.loads(data)["messages"]], ["Bob", "Alice"])
