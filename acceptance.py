"""Phase 8. Exercise an isolated room or compare the logs of a running LAN room."""
import argparse
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, contextmanager
from pathlib import Path
import socket
import subprocess
import sys
import time

import discovery
from election import priority
from protocol import encode, receive

HOST = "127.0.0.1"
SERVER = Path(__file__).with_name("run_server.py")


def require(ok, detail):
    if not ok:
        raise AssertionError(detail)


@contextmanager
def client(addr, name, **resume):
    with socket.create_connection(addr, timeout=3) as sock, sock.makefile("rb") as stream:
        sock.sendall(encode(dict(type="JOIN", username=name, resume=True, **resume)))
        welcome = receive(stream)
        require(welcome.get("type") == "WELCOME", f"{addr}: invalid handshake")
        yield sock, stream, welcome


def read_log(addr, cluster):
    with client(addr, "Verifier", cluster=cluster, after=0) as (_, stream, welcome):
        require(welcome["cluster"] == cluster, f"{addr}: wrong room")
        log = []
        ids = set()
        for seq in range(1, welcome["last_seq"] + 1):
            item = receive(stream)
            require(item["type"] == "MESSAGE" and item["seq"] == seq, f"{addr}: gap at #{seq}")
            mid = item["message_id"]
            require(mid not in ids, f"{addr}: duplicate ID at #{seq}")
            ids.add(mid)
            log.append((mid, item["username"], item["content"]))
        return log


def check_logs(nodes, cluster, expected=None, prefix=None):
    reference = None
    for addr in nodes:
        log = read_log(addr, cluster)
        if reference is None:
            reference = log
        if reference != log:
            first = next((i for i, pair in enumerate(zip(reference, log), 1)
                          if pair[0] != pair[1]), min(len(log), len(reference)) + 1)
            raise AssertionError(f"{addr}: replica differs at #{first}")
    if expected is not None:
        require(len(reference) == len(expected) and set(reference) == expected,
                "Unexpected, missing or modified message")
    if prefix is not None:
        require(reference[:len(prefix)] == prefix, "Previously delivered order changed")
    print(f"  {len(nodes)} replicas agree on {len(reference)} messages", flush=True)
    return reference


def settled(nodes, cluster=None, count=None, timeout=12):
    nodes = set(nodes)
    leader = max(nodes, key=priority)
    until = time.monotonic() + timeout
    detail = "waiting for views"
    while time.monotonic() < until:
        try:
            for addr in nodes:
                with client(addr, "Verifier") as (_, _, welcome):
                    view = discovery.members(welcome["view"])
                    cluster = cluster or welcome["cluster"]
                    detail = f"{addr}: view={view}, last={welcome['last_seq']}"
                    if (set(view) != nodes or view[0] != leader or welcome["cluster"] != cluster
                            or count is not None and welcome["last_seq"] != count):
                        break
            else:
                return cluster
        except (EOFError, OSError) as exc:
            detail = repr(exc)
        time.sleep(.08)
    raise AssertionError(f"Expected Leader {leader}, {len(nodes)} members, last={count}. {detail}")


def send(sock, mid):
    sock.sendall(encode(dict(type="CHAT", message_id=mid, content="你好 " + mid)))


def exercise(room):
    a, b, c = room.addresses
    nodes = [a, b, c]
    print("1. Startup and admission", flush=True)
    cluster = None
    for i, addr in enumerate(nodes):
        room.start(addr, nodes[i-1] if i else None)
        cluster = settled(nodes[:i+1], cluster, 0)
    expected = set()
    print("2. Concurrent sends and duplicate IDs", flush=True)
    with ExitStack() as stack:
        clients = [stack.enter_context(client(addr, name)) for addr, name in zip(nodes, ("Alice", "Bob", "Chen"))]

        def burst(i):
            for j in range(40):
                send(clients[i][0], f"{i}-{j}")

        with ThreadPoolExecutor(3) as pool:
            list(pool.map(burst, range(3)))
        for i, name in enumerate(("Alice", "Bob", "Chen")):
            for j in range(40):
                mid = f"{i}-{j}"
                expected.add((mid, name, "你好 " + mid))
        settled(nodes, cluster, 120)
        original = check_logs(nodes, cluster, expected)
        for sock, stream, _ in clients:
            for seq, record in enumerate(original, 1):
                msg = receive(stream)
                require((msg["seq"], msg["message_id"], msg["username"], msg["content"])
                        == (seq, *record), f"Live delivery differs at #{seq}")
            send(sock, "0-0")

        print("3. Follower loss, missed delivery and resume", flush=True)
        room.stop(a)
        settled([b, c], cluster, 120)
        send(clients[1][0], "during")
        expected.add(("during", "Bob", "你好 during"))
        settled([b, c], cluster, 121)
        with client(b, "Alice", cluster=cluster, after=120, anchor=original[-1][0]) as (_, stream, _):
            replay = receive(stream)
            require((replay["seq"], replay["message_id"]) == (121, "during"), "Resume failed")
        room.start(a, c)
        settled(nodes, cluster, 121)
        before = check_logs(nodes, cluster, expected, original)

        print("4. Leader crash and continuation on a surviving client", flush=True)
        started = time.monotonic()
        room.stop(c)
        settled([a, b], cluster, 121)
        print(f"  {b} elected after {time.monotonic()-started:.2f}s (includes polling)", flush=True)
        send(clients[1][0], "during")
        send(clients[1][0], "after")
        expected.add(("after", "Bob", "你好 after"))
        settled([a, b], cluster, 122)
        for seq, mid in [(121, "during"), (122, "after")]:
            msg = receive(clients[1][1])
            require((msg["seq"], msg["message_id"]) == (seq, mid), "Live stream interrupted")
        recovered = check_logs([a, b], cluster, expected, before)

    print("5. Old Leader rejoins and recovers history", flush=True)
    room.start(c, b)
    settled(nodes, cluster, 122)
    check_logs(nodes, cluster, expected, recovered)


def temporary_ports():
    # Reserve both transports until all numbers are selected. Child processes
    # fail on bind conflicts. No existing server process is stopped.
    with ExitStack() as stack:
        ports = []
        for _ in range(4):
            tcp = stack.enter_context(socket.socket())
            tcp.bind((HOST, 0))
            addr = tcp.getsockname()
            udp = stack.enter_context(socket.socket(socket.AF_INET, socket.SOCK_DGRAM))
            udp.bind(addr)
            ports.append(addr[1])
        return sorted(ports[:3]), ports[3]


class Processes:
    def __init__(self):
        ports, self.udp = temporary_ports()
        self.addresses = [(HOST, port) for port in ports]
        self.children = {}

    def start(self, addr, leader):
        args = [sys.executable, str(SERVER), "--port", str(addr[1]),
                "--discovery-port", str(self.udp), "--discover" if leader else "--bootstrap"]
        self.children[addr] = subprocess.Popen(args, stdin=subprocess.DEVNULL)

    def stop(self, addr):
        child = self.children[addr]
        if child.poll() is None:
            child.kill()
        child.wait(timeout=5)
        del self.children[addr]

    def close(self):
        for addr in list(self.children):
            self.stop(addr)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--offline", action="store_true", help="Use socket pairs, no IP sockets")
    modes.add_argument("--verify", nargs="+", metavar="IP:PORT", help="Compare existing servers without sending chats")
    args = parser.parse_args()
    if args.verify:
        from run_server import endpoint
        nodes = [discovery.endpoint(endpoint(raw)) for raw in args.verify]
        require(len(set(nodes)) == len(nodes), "Duplicate address")
        cluster = settled(nodes)
        check_logs(nodes, cluster)
    elif args.offline:
        from test_phase8 import LocalRoom
        with LocalRoom() as room:
            exercise(room)
    else:
        room = Processes()
        try:
            exercise(room)
        finally:
            room.close()
    print("PASS", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (AssertionError, OSError, EOFError, ValueError, argparse.ArgumentTypeError) as exc:
        sys.exit(f"FAIL: {exc or repr(exc)}")
