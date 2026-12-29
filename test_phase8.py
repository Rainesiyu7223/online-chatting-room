"""Run the same acceptance scenario with in-process servers and real streams."""
import socket
import unittest
from contextlib import ExitStack
from unittest.mock import patch

from acceptance import check_logs, exercise, settled
from run_server import ChatServer


class LocalRoom(ExitStack):
    addresses = [("127.0.0.1", port) for port in (5002, 5003, 5004)]

    def __enter__(self):
        super().__enter__()
        self.nodes = {}
        self.enter_context(patch.object(ChatServer, "server_bind"))
        self.enter_context(patch.object(ChatServer, "server_activate"))
        self.enter_context(patch("socket.create_connection", self.connect))
        return self

    def connect(self, address, timeout):
        target = self.nodes.get(address)
        if not target or target.closed:
            raise ConnectionRefusedError
        local, remote = socket.socketpair()
        local.settimeout(timeout)
        target.process_request(remote, ("127.0.0.1", 1234))
        return local

    def start(self, addr, leader):
        server = ChatServer(addr, leader)
        self.callback(server.server_close)
        self.nodes[addr] = server
        server.bully.start()

    def stop(self, addr):
        self.nodes.pop(addr).server_close()


class AcceptanceTests(unittest.TestCase):
    def test_chat_lifecycle(self):
        with LocalRoom() as room:
            exercise(room)

    def test_verifier_rejects_same_length_divergence(self):
        with LocalRoom() as room:
            a, b, _ = room.addresses
            room.start(b, None)
            room.nodes[b].deliver("Alice", "1", "original")
            room.start(a, b)
            cluster = settled([a, b], count=1)
            with room.nodes[a].lock:
                room.nodes[a].history.entries[0]["content"] = "different"
            with self.assertRaisesRegex(AssertionError, "differs at #1"):
                check_logs([a, b], cluster)
