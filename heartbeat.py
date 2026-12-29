"""Per-node UDP heartbeats. All monitor state is guarded by ChatServer.lock."""
import json
import socket
import threading
import time

from discovery import TAG
from protocol import encode

INTERVAL = 1.0
TIMEOUT = 5.0


class Monitor:
    def __init__(self, address, session):
        self.address = address
        self.session = session
        self.counter = 0
        self.sessions = {}
        self.last = {}
        self.started = {}

    def update(self, view, sessions):
        if (not isinstance(sessions, list) or len(view) != len(sessions)
                or any(not isinstance(s, str) or len(s) != 32 for s in sessions)
                or len(set(sessions)) != len(view)):
            raise ValueError("Invalid heartbeat sessions")
        current = dict(zip(view, sessions))
        if current.get(self.address) != self.session:
            raise ValueError("Wrong local session")
        now = time.monotonic()
        # A rejoin at the same address must not inherit the previous timer.
        self.started = {addr: self.started[addr] if self.sessions.get(addr) == sid else now
                        for addr, sid in current.items() if addr != self.address}
        self.last = {addr: value for addr, value in self.last.items()
                     if addr in current and self.sessions.get(addr) == current[addr]}
        self.sessions = current

    def frame(self, seq):
        self.counter += 1
        return encode(dict(app=TAG, type="HEARTBEAT", session=self.session,
                           counter=self.counter, last_seq=seq))

    def receive(self, source, data):
        if source not in self.started:
            return
        try:
            msg = json.loads(data.decode())
        except (ValueError, RecursionError):
            return
        if not isinstance(msg, dict) or msg.get("app") != TAG or msg.get("type") != "HEARTBEAT":
            return
        seq, counter = msg.get("last_seq"), msg.get("counter")
        previous = self.last.get(source)
        if (msg.get("session") != self.sessions[source] or type(seq) is not int or seq < 0
                or type(counter) is not int or counter <= 0
                or previous and (counter <= previous[1] or seq < previous[2])):
            return
        self.last[source] = (time.monotonic(), counter, seq)

    def expired(self):
        now = time.monotonic()
        return [addr for addr, start in self.started.items()
                if now - (self.last[addr][0] if addr in self.last else start) >= TIMEOUT]

    def status(self, view):
        now = time.monotonic()
        result = []
        for addr in view:
            if addr == self.address:
                result.append("local")
            elif addr not in self.last:
                result.append("waiting")
            else:
                stamp, _, seq = self.last[addr]
                result.append(f"{int(now - stamp)}s ago · #{seq}")
        return result


def start(chat):
    """Use the chat port over UDP, separate from shared discovery traffic."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.bind(chat.server_address)
        sock.settimeout(0.2)
    except BaseException:
        sock.close()
        raise

    def run():
        next_tick = 0
        with sock:
            while not chat.stopped.is_set():
                if time.monotonic() >= next_tick:
                    next_tick = time.monotonic() + INTERVAL
                    chat.check_timeouts()
                    with chat.lock:
                        frame = chat.monitor.frame(len(chat.history))
                        targets = tuple(chat.monitor.started)
                    for addr in targets:
                        try:
                            sock.sendto(frame, addr)
                        except OSError:
                            continue
                try:
                    data, addr = sock.recvfrom(1024)
                except socket.timeout:
                    continue
                except OSError:
                    if chat.stopped.wait(0.1):
                        return
                    continue
                with chat.lock:
                    chat.monitor.receive(addr, data)

    worker = threading.Thread(target=run, daemon=True, name="heartbeat")
    worker.start()
    return worker
