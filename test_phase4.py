"""Simulate datagram loss and use socket pairs for TCP membership tests."""
import json
import socket
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from types import SimpleNamespace
from unittest.mock import patch

import discovery
from protocol import encode, receive
from run_client import join
from run_server import ChatServer

LEADER = ("127.0.0.1", 5002)
FIRST = ("127.0.0.1", 5003)
SECOND = ("127.0.0.1", 5004)
ARGS = SimpleNamespace(discovery_port=5050, lan=False)


class DiscoveryTests(unittest.TestCase):
    def setUp(self):
        for method in ("server_bind", "server_activate"):
            mock = patch.object(ChatServer, method)
            mock.start()
            self.addCleanup(mock.stop)
        self.leader = ChatServer(LEADER)
        self.addCleanup(self.leader.server_close)

    def link(self, address, timeout):
        self.assertEqual(address, LEADER)
        local, remote = socket.socketpair()
        local.settimeout(timeout)
        self.leader.process_request(remote, ("127.0.0.1", 1234))
        return local

    def wait_view(self, server, expected):
        deadline = time.monotonic() + 2
        while server.view != expected and time.monotonic() < deadline:
            time.sleep(.005)
        self.assertEqual(server.view, expected)

    def test_loss_invalid_reply_and_retry(self):
        replies = []
        attempts = []

        def send(data, target):
            attempts.append(target)
            self.assertEqual(json.loads(data)["node"], list(FIRST))
            if len(attempts) == 1:
                return
            valid = discovery.offer(self.leader, data, ("127.0.0.1", 30123))
            replies.extend([b'not json', encode(dict(json.loads(valid), id="x"*32)), valid])

        def read(size):
            if not replies:
                raise socket.timeout
            return replies.pop(0), ("127.0.0.1", 5050)

        with patch("discovery.socket.socket") as factory:
            udp = factory.return_value.__enter__.return_value
            udp.sendto.side_effect = send
            udp.recvfrom.side_effect = read
            self.assertEqual(discovery.connect(ARGS, lambda addr: addr, FIRST), LEADER)
        self.assertEqual(attempts, [("127.0.0.1", 5050)] * 2)

    def test_lan_broadcast(self):
        def read(size):
            if udp.recvfrom.call_count > 1:
                raise socket.timeout
            request = json.loads(udp.sendto.call_args.args[0])
            return encode(dict(request, type="OFFER", view=[["192.168.1.8", 5002]])), ("192.168.1.8", 5050)

        with patch("discovery.socket.socket") as factory:
            udp = factory.return_value.__enter__.return_value
            udp.recvfrom.side_effect = read
            self.assertEqual(discovery.discover(5050, True), [("192.168.1.8", 5002)])
            self.assertEqual(udp.sendto.call_args.args[1], ("255.255.255.255", 5050))

    def test_client_fallback(self):
        def dial(address, timeout):
            if address == FIRST:
                raise ConnectionRefusedError
            return self.link(address, timeout)

        with patch("discovery.discover", return_value=[FIRST, LEADER]), patch("socket.create_connection", dial):
            resources, _, _, target = discovery.connect(ARGS, lambda addr: join(addr, "Alice"))
            with resources:
                self.assertEqual(target, LEADER)

    def test_no_implicit_leader(self):
        with patch("discovery.discover", return_value=[]) as find:
            with self.assertRaises(OSError):
                discovery.connect(ARGS, self.fail, FIRST)
            self.assertEqual(find.call_count, 5)

    def test_pending_peer_not_advertised(self):
        with self.link(LEADER, 2) as sock, sock.makefile("rb") as stream:
            sock.sendall(encode(dict(type="PEER", session="b"*32, node=FIRST)))
            self.assertEqual(receive(stream)["view"], [list(LEADER)])
            self.assertEqual(self.leader.view, (LEADER,))
            self.leader.deliver("Alice", "1", "during sync")
            sock.sendall(encode(dict(type="SYNCED", last_seq=0)))
            self.assertEqual(receive(stream)["seq"], 1)
            view = receive(stream)
            self.assertEqual(view["last_seq"], 1)
            self.assertEqual(view["view"], [list(LEADER), list(FIRST)])

    def test_parallel_join_history_and_leave(self):
        for i in range(20):
            self.leader.deliver("Alice", str(i), "history")
        with patch("socket.create_connection", self.link), ThreadPoolExecutor(2) as pool:
            a, b = pool.map(lambda node: ChatServer(node, LEADER), [FIRST, SECOND])
        self.addCleanup(a.server_close)
        self.addCleanup(b.server_close)
        for server in (self.leader, a, b):
            self.wait_view(server, (LEADER, FIRST, SECOND))
            self.assertEqual(server.history.entries, self.leader.history.entries)
        self.leader.deliver("Alice", "next", "live")
        b.server_close()
        for server in (self.leader, a):
            self.wait_view(server, (LEADER, FIRST))
            self.assertEqual(len(server.history), 21)
            self.assertEqual(server.history.entries[-1]["content"], "live")
