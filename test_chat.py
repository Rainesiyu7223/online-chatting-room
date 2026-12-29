import io
import socket
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor

from protocol import encode, receive, LIMIT
from run_server import ChatServer


def send(sock, mid):
    sock.sendall(encode(dict(type="CHAT", message_id=mid, content="你好 " + mid)))


class ChatTests(unittest.TestCase):
    def setUp(self):
        self.server = ChatServer(("127.0.0.1", 0))
        threading.Thread(target=self.server.serve_forever, args=(0.02,), daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def join(self, name, cursor=0):
        sock = socket.create_connection(self.server.server_address, timeout=3)
        self.addCleanup(sock.close)
        stream = sock.makefile("rb")
        self.addCleanup(stream.close)
        frame = encode(dict(type="JOIN", username=name))
        sock.sendall(frame[:4])
        sock.sendall(frame[4:])
        self.assertEqual(receive(stream), dict(type="WELCOME", last_seq=cursor))
        return sock, stream

    def test_order(self):
        a, sa = self.join("Alice")
        b, sb = self.join("Bob")
        with ThreadPoolExecutor(2) as pool:
            jobs = [pool.submit(send, (a, b)[i % 2], str(i)) for i in range(40)]
            for job in jobs:
                job.result()
        messages = [receive(sa) for _ in jobs]
        self.assertEqual(messages, [receive(sb) for _ in jobs])
        self.assertEqual([m["seq"] for m in messages], list(range(1, 41)))
        self.assertEqual({m["content"] for m in messages}, {"你好 " + str(i) for i in range(40)})

    def test_retry_and_leave(self):
        a, sa = self.join("Alice")
        send(a, "one")
        self.assertEqual(receive(sa)["seq"], 1)
        b, sb = self.join("Bob", 1)
        send(b, "one")
        send(b, "two")
        self.assertEqual(receive(sb)["message_id"], "two")
        self.assertEqual(receive(sa)["seq"], 2)
        b.shutdown(socket.SHUT_RDWR)
        send(a, "three")
        self.assertEqual(receive(sa)["seq"], 3)

    def test_invalid_request_disconnects_only_sender(self):
        a, sa = self.join("Alice")
        b, sb = self.join("Bob")
        b.sendall(b'{"type":"CHAT"}\n')
        self.assertEqual(sb.readline(), b"")
        send(a, "ok")
        self.assertEqual(receive(sa)["seq"], 1)


class FramingTests(unittest.TestCase):
    def test_framing(self):
        stream = io.BytesIO(encode({"a": 1}) + encode({"b": 2}))
        self.assertEqual(receive(stream), {"a": 1})
        self.assertEqual(receive(stream), {"b": 2})
        for frame in (b"{}", b"[]\n", b" " * LIMIT + b"\n", b"\xff\n"):
            with self.assertRaises(ValueError):
                receive(io.BytesIO(frame))
