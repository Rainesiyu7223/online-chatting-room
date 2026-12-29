"""Launch a local cluster or this computer's part of a two-machine LAN demo."""
import argparse
from dataclasses import dataclass
import ipaddress
import http.client
import json
from pathlib import Path
import signal
import socket
import subprocess
import sys
import time
import webbrowser

import discovery
from election import priority

HOST = "127.0.0.1"
NODES = ((5002, 8080), (5003, 8081), (5004, 8082))
SERVER = Path(__file__).with_name("run_server.py")


@dataclass(frozen=True)
class Config:
    host: str = HOST
    role: str = ""
    rejoin: bool = False

    @property
    def nodes(self):
        return {"a": NODES[:2], "b": NODES[2:], "": NODES}[self.role]


def lan_address(host=None):
    if not host and sys.platform == "darwin":
        for interface in ("en0", "en1"):
            try:
                host = subprocess.check_output(
                    ["/usr/sbin/ipconfig", "getifaddr", interface],
                    text=True, timeout=2, stderr=subprocess.DEVNULL).strip()
            except (OSError, subprocess.SubprocessError):
                continue
            if host and not host.startswith("169.254."):
                break
            host = None
    if not host:
        # Ask the OS which local interface would route a broadcast. No data sent.
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
                probe.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
                probe.connect(("255.255.255.255", discovery.PORT))
                host = probe.getsockname()[0]
        except OSError:
            host = None
    if not host:
        raise RuntimeError("Cannot detect LAN IP. Supply --host with this computer's Wi-Fi IPv4 address.")
    addr = ipaddress.IPv4Address(host)
    if addr.is_loopback or addr.is_unspecified or addr.is_multicast or addr.is_reserved:
        raise ValueError("Use a concrete LAN IPv4 address with --host")
    return str(addr)


def check_ports(config):
    bindings = [(socket.SOCK_DGRAM, "", discovery.PORT)]
    for port, web in config.nodes:
        bindings.extend([(socket.SOCK_STREAM, config.host, port),
                         (socket.SOCK_DGRAM, config.host, port),
                         (socket.SOCK_STREAM, HOST, web)])
    for kind, host, port in bindings:
        with socket.socket(socket.AF_INET, kind) as sock:
            if kind == socket.SOCK_STREAM:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            try:
                sock.bind((host, port))
            except OSError as exc:
                protocol = "TCP" if kind == socket.SOCK_STREAM else "UDP"
                raise RuntimeError(f"Cannot use {protocol} {host or '*'}:{port}: {exc}") from exc


def status(web):
    conn = http.client.HTTPConnection(HOST, web, timeout=1)
    try:
        conn.request("GET", "/messages")
        response = conn.getresponse()
        if response.status != 200:
            raise OSError(f"HTTP {response.status}")
        return json.load(response)
    finally:
        conn.close()


def wait_ready(children, room, config):
    deadline = time.monotonic() + 15
    nodes = [(p, w) for p, w in config.nodes if p in children]
    required = {(config.host, port) for port in children}
    while time.monotonic() < deadline:
        for port, child in children.items():
            if child.poll() is not None:
                raise RuntimeError(f"Server {port} exited during startup")
        try:
            expected = None
            for port, web in nodes:
                data = status(web)
                room = room or data["room"]
                if not data["view"]:
                    break
                view = discovery.members(data["view"])
                expected = expected or view
                if (not data["online"] or data["port"] != port or data["room"] != room
                        or not required.issubset(view) or view != expected
                        or view[0] != max(view, key=priority)
                        or (config.role == "b" and not any(ip != config.host for ip, _ in view))):
                    break
            else:
                return room
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(.15)
    raise RuntimeError(f"Timed out waiting for {len(nodes)} servers to agree")


HELP = "Commands: status | crash PORT | start PORT | help | quit"


def launch(port, config, bootstrap=False):
    mode = "--bootstrap" if bootstrap else "--discover"
    extra = ["--lan", "--host", config.host] if config.role else []
    return subprocess.Popen(
        [sys.executable, "-u", str(SERVER), mode, "--port", str(port),
         "--web-port", str(dict(NODES)[port]), *extra], stdin=subprocess.DEVNULL,
        start_new_session=True)


def reap(children):
    for port, child in list(children.items()):
        if child.poll() is not None:
            print(f"Server {port} stopped.", flush=True)
            del children[port]


def show_status(children, config):
    view = []
    for port, web in config.nodes:
        if port not in children:
            print(f"TCP {port}  stopped")
            continue
        try:
            data = status(web)
            view = data["view"] or view
            role = "Electing" if data["electing"] else data["role"] if data["online"] else "Offline"
            info = f"{role}  term {data['term']}  #{data['last']}"
        except (OSError, http.client.HTTPException, ValueError, KeyError):
            info = "unreachable"
        print(f"TCP {port}  {info}  http://{HOST}:{web}  PID {children[port].pid}", flush=True)

    if config.role and view:
        for index, (ip, port) in enumerate(view):
            if ip != config.host:
                print(f"Remote {ip}:{port}  {'Follower' if index else 'Leader'}")


def command(line, children, config):
    reap(children)
    words = line.lower().split()
    if words == ["status"]:
        show_status(children, config)
        return
    if (len(words) != 2 or words[0] not in ("crash", "start")
            or words[1] not in {str(p) for p, _ in config.nodes}):
        print(HELP, " Local TCP ports:", *dict(config.nodes))
        return
    port = int(words[1])
    if words[0] == "crash":
        if port not in children:
            print(f"Server {port} is already stopped.")
            return
        if len(children) == 1:
            data = status(dict(config.nodes)[port]) if config.role else {}
            if not data.get("online") or not any(ip != config.host for ip, _ in data["view"]):
                print("No other active machine in view. Use quit to stop the whole room.")
                return
        child = children[port]
        child.kill()
        child.wait()
        del children[port]
        print(f"Server {port} crashed. Remaining servers are still running.")
    elif port in children:
        print(f"Server {port} is already running.")
    else:
        if not children and not config.role:
            print("No surviving server. Relaunch the cluster to create a new room.")
            return
        children[port] = launch(port, config)
        print(f"Starting {port} via discovery. Type status to check its role.")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--lan", choices=("a", "b"), type=str.lower,
                        help="A starts 5002 and 5003. B joins with 5004.")
    parser.add_argument("--host", help="Override automatic LAN IPv4 selection")
    parser.add_argument("--rejoin", action="store_true", help="A joins an existing room instead of creating one")
    parser.add_argument("--no-browser", action="store_true", help="Do not open a tab in LAN mode")
    args = parser.parse_args()
    if args.host and not args.lan:
        parser.error("--host requires --lan a or --lan b")
    if args.rejoin and args.lan != "a":
        parser.error("--rejoin is for --lan a")
    children = {}
    try:
        config = Config(lan_address(args.host), args.lan, args.rejoin) if args.lan else Config()
        if config.role:
            print(f"Computer {config.role.upper()} LAN address: {config.host}", flush=True)
        check_ports(config)
        room = None
        for port, _ in config.nodes:
            bootstrap = not children and config.role != "b" and not config.rejoin
            children[port] = launch(port, config, bootstrap=bootstrap)
            room = wait_ready(children, room, config)
        print("\nCluster ready. Press Ctrl+C to stop this computer's servers.")
        show_status(children, config)
        if config.role and not args.no_browser:
            try:
                webbrowser.open(f"http://{HOST}:{config.nodes[0][1]}", new=2)
            except (webbrowser.Error, OSError):
                print("Open the local URL above in your browser.")
        print(HELP)
        while children or config.role:
            try:
                line = input("cluster> ").strip()
            except EOFError:
                break
            if line.lower() in ("quit", "exit"):
                break
            try:
                command(line, children, config)
            except (OSError, http.client.HTTPException, ValueError, KeyError) as exc:
                print(f"Command failed: {exc}")
    except KeyboardInterrupt:
        pass
    except (OSError, RuntimeError, ValueError, KeyError) as exc:
        sys.exit(f"Cluster startup failed: {exc}")
    finally:
        for child in children.values():
            if child.poll() is None:
                child.terminate()
        for child in children.values():
            try:
                child.wait(timeout=3)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    if hasattr(signal, "SIGHUP"):
        signal.signal(signal.SIGHUP, signal.default_int_handler)
    main()
