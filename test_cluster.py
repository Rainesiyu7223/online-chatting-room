import discovery
import socket
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from protocol import encode, receive
from run_server import ChatServer
from test_chat import send


class ClusterTests(unittest.TestCase):
    def start(self, leader=None):
        server = ChatServer(("127.0.0.1", 0), leader and leader.server_address)
        self.addCleanup(server.server_close)
        threading.Thread(target=server.serve_forever, args=(0.02,), daemon=True).start()
        self.addCleanup(server.shutdown)
        return server

    def join(self, server, name, cursor=0):
        sock = socket.create_connection(server.server_address, timeout=3)
        self.addCleanup(sock.close)
        stream = sock.makefile("rb")
        self.addCleanup(stream.close)
        sock.sendall(encode(dict(type="JOIN", username=name)))
        self.assertEqual(receive(stream), dict(type="WELCOME", last_seq=cursor))
        return sock, stream

    def test_concurrent_order(self):
        leader = self.start()
        first, second = self.start(leader), self.start(leader)
        clients = [self.join(s, str(i)) for i, s in enumerate([leader, first, first, second])]
        def write(i):
            for j in range(15):
                send(clients[i][0], f"{i}-{j}")
        with ThreadPoolExecutor(4) as pool:
            list(pool.map(write, range(4)))
        logs = [[receive(stream) for _ in range(60)] for _, stream in clients]
        self.assertTrue(all(log == logs[0] for log in logs))
        self.assertEqual([m["seq"] for m in logs[0]], list(range(1, 61)))
        self.assertEqual({(m["username"], m["message_id"]) for m in logs[0]},
                         {(str(i), f"{i}-{j}") for i in range(4) for j in range(15)})

    def test_late_follower_and_global_retry(self):
        leader = self.start()
        a, sa = self.join(leader, "Alice")
        send(a, "old")
        self.assertEqual(receive(sa)["seq"], 1)
        b, sb = self.join(self.start(leader), "Bob", 1)
        send(b, "old")
        send(b, "new")
        msg = receive(sa)
        self.assertEqual(msg, receive(sb))
        self.assertEqual((msg["seq"], msg["message_id"], msg["username"]), (2, "new", "Bob"))

    def test_leader_loss_disconnects_clients(self):
        leader = self.start()
        follower = self.start(leader)
        _, stream = self.join(follower, "Alice")
        leader.stop_links()
        self.assertEqual(stream.readline(), b"")
        self.assertTrue(follower.closed)

    def test_loopback_discovery_and_shared_port(self):
        leader = self.start()
        port = discovery.respond(leader, 0)
        self.assertEqual(discovery.discover(port), [leader.server_address])
        follower = self.start(leader)
        discovery.respond(follower, port)
        self.assertEqual(discovery.discover(port), sorted([leader.server_address, follower.server_address]))
        self.assertEqual(discovery.discover(port, node=("127.0.0.1", 5004)), [leader.server_address])

    def test_udp_heartbeat_loopback(self):
        import heartbeat
        import time
        leader = self.start()
        follower = self.start(leader)
        for node in (leader, follower):
            heartbeat.start(node)
        until = time.monotonic() + 4
        while time.monotonic() < until:
            if (leader.server_address in follower.monitor.last
                    and follower.server_address in leader.monitor.last):
                return
            time.sleep(.05)
        self.fail("No two-way UDP heartbeat")

    def test_loopback_bully_takeover(self):
        import time
        first = self.start()
        second = self.start(first)
        first.bully.start()
        second.bully.start()
        leader, follower = sorted((first, second), key=lambda s: s.server_address, reverse=True)
        until = time.monotonic() + 5
        while time.monotonic() < until:
            if leader.leader is None and follower.leader == leader.server_address and len(leader.view) == 2:
                break
            time.sleep(.02)
        else:
            self.fail("Election did not converge")
        client, stream = self.join(follower, "Alice")
        send(client, "before")
        self.assertEqual(receive(stream)["seq"], 1)
        leader.shutdown()
        leader.server_close()
        until = time.monotonic() + 5
        self.assertTrue(follower.election_needed.wait(3))
        with self.assertRaises(OSError):
            follower.publish("Alice", dict(type="CHAT", message_id="after", content="after"))
        self.assertEqual(follower.committed, 1)
