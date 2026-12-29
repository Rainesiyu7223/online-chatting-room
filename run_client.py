"""Resumable terminal chat. Only the network worker advances the cursor."""
import argparse
from contextlib import ExitStack
import socket
import threading
import time
import uuid

import discovery
from protocol import encode, receive, valid_text


class Session:
    def __init__(self, args):
        self.args = args
        self.cluster = self.anchor = None
        self.cursor = 0
        self.view = ()
        self.pending = {}
        self.lock = threading.Lock()
        self.stopped = threading.Event()
        self.ready = threading.Event()
        self.sock = None

    def enqueue(self, content):
        mid = uuid.uuid4().hex
        with self.lock:
            self.pending[mid] = dict(type="CHAT", message_id=mid, content=content)
        return mid

    def accept(self, msg):
        if msg.get("type") == "PONG":
            self.view = discovery.members(msg["view"])
            return
        if msg.get("type") != "MESSAGE" or type(msg.get("seq")) is not int:
            raise ValueError("Unexpected frame")
        if msg["seq"] <= self.cursor:
            return
        if msg["seq"] != self.cursor + 1:
            raise ValueError("Sequence gap")
        print(f"[{msg['seq']}] {msg['username']}: {msg['content']}", flush=True)
        self.cursor, self.anchor = msg["seq"], msg["message_id"]
        with self.lock:
            self.pending.pop(self.anchor, None)

    def serve(self, sock, stream, address):
        self.sock = sock
        self.ready.set()
        print(f"Connected to {address}. Type /quit to leave.", flush=True)
        done = threading.Event()

        def writer():
            ping = retry = 0
            sent = set()
            try:
                while not done.is_set() and not self.stopped.is_set():
                    now = time.monotonic()
                    if now >= ping:
                        sock.sendall(encode(dict(type="PING")))
                        ping = now + 2
                    if now >= retry:
                        sent.clear()
                        retry = now + 3
                    with self.lock:
                        batch = [m for key, m in self.pending.items() if key not in sent]
                    for msg in batch:
                        sock.sendall(encode(msg))
                        sent.add(msg["message_id"])
                    done.wait(.1)
            except OSError:
                shutdown(sock)

        worker = threading.Thread(target=writer, daemon=True)
        worker.start()
        try:
            while not self.stopped.is_set():
                self.accept(receive(stream))
        finally:
            self.ready.clear()
            done.set()
            shutdown(sock)
            worker.join()
            self.sock = None

    def run(self):
        failed = None
        while not self.stopped.is_set():
            addresses = list(self.view)
            if not self.args.discover:
                addresses.insert(0, (self.args.host, self.args.port))
            else:
                try:
                    addresses.extend(discovery.discover(self.args.discovery_port, self.args.lan))
                except OSError:
                    pass
            for addr in sorted(dict.fromkeys(addresses), key=lambda a: a == failed):
                if self.stopped.is_set():
                    return
                try:
                    resources, sock, stream, _ = join(addr, self.args.name, self)
                except (OSError, EOFError, ValueError, KeyError):
                    continue
                try:
                    with resources:
                        self.serve(sock, stream, addr)
                except (OSError, EOFError, ValueError, KeyError):
                    failed = addr
                    if not self.stopped.is_set():
                        print("Disconnected. Reconnecting…", flush=True)
                break
            else:
                self.stopped.wait(1)

    def stop(self):
        self.stopped.set()
        shutdown(self.sock)


def shutdown(sock):
    if sock is not None:
        try:
            sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


def join(address, name, session=None):
    with ExitStack() as stack:
        sock = stack.enter_context(socket.create_connection(address, timeout=3))
        stream = stack.enter_context(sock.makefile("rb"))
        hello = dict(type="JOIN", username=name)
        if session:
            hello["resume"] = True
            if session.cluster:
                hello.update(after=session.cursor, anchor=session.anchor, cluster=session.cluster)
        sock.sendall(encode(hello))
        welcome = receive(stream)
        if welcome.get("type") != "WELCOME":
            raise ValueError("Expected WELCOME")
        if session:
            end = welcome["last_seq"]
            view = discovery.members(welcome["view"])
            if type(end) is not int or end < session.cursor or not welcome.get("cluster"):
                raise ValueError("Invalid cursor")
            if session.cluster is None:
                session.cluster = welcome["cluster"]
                session.cursor, session.anchor = end, welcome["anchor"]
            elif session.cluster != welcome["cluster"]:
                raise ValueError("Wrong room")
            session.view = view
            while session.cursor < end:
                session.accept(receive(stream))
        sock.settimeout(7 if session else None)
        return stack.pop_all(), sock, stream, address


def chat(args):
    session = Session(args)
    worker = threading.Thread(target=session.run, daemon=True)
    worker.start()
    print("Connecting… Type /quit to leave.", flush=True)
    try:
        while True:
            line = input()
            if line == "/quit":
                break
            if not valid_text(line, 2000):
                print("Enter 1–2000 printable characters.")
                continue
            session.enqueue(line)
            if not session.ready.is_set():
                print("Queued until connected.", flush=True)
    finally:
        session.stop()
        worker.join(timeout=1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=5002)
    parser.add_argument("--name", required=True)
    discovery.options(parser)
    args = parser.parse_args()
    if not 1 <= args.discovery_port <= 65535:
        parser.error("Invalid discovery port")
    if not valid_text(args.name, 32):
        parser.error("Use a nonblank printable name of up to 32 characters.")
    try:
        chat(args)
    except (KeyboardInterrupt, EOFError):
        pass
    except (OSError, ValueError) as exc:
        raise SystemExit(str(exc))
