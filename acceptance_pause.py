"""POSIX-only live test: suspend the elected process without closing its sockets."""
import signal

from acceptance import Processes, check_logs, client, receive, require, send, settled


def write(node, mid, seq):
    with client(node, "sender") as (sock, stream, _):
        send(sock, mid)
        require(receive(stream)["seq"] == seq, f"Unexpected sequence for {mid}")


def main():
    if not hasattr(signal, "SIGSTOP"):
        raise SystemExit("This test requires POSIX SIGSTOP and SIGCONT.")
    room = Processes()
    a, b, c = room.addresses
    try:
        for i, addr in enumerate(room.addresses):
            room.start(addr, room.addresses[i - 1] if i else None)
            cluster = settled(room.addresses[:i + 1], count=0)
        write(c, "before", 1)
        settled([a, b, c], cluster, 1)
        child = room.children[c]
        child.send_signal(signal.SIGSTOP)
        try:
            settled([a, b], cluster, 1, timeout=18)
            write(b, "during", 2)
            settled([a, b], cluster, 2)
        finally:
            child.send_signal(signal.SIGCONT)
        settled([a, b, c], cluster, 2, timeout=20)
        write(c, "after", 3)
        settled([a, b, c], cluster, 3)
        records = check_logs([a, b, c], cluster)
        require([row[0] for row in records] == ["before", "during", "after"],
                "Unexpected message order after healing")
        print("PASS")
    finally:
        room.close()


if __name__ == "__main__":
    main()
