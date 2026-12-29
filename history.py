"""One-based, contiguous in-memory log. Caller holds the server lock."""


class History:
    def __init__(self):
        self.entries = []
        self.pending = {}
        self.ids = set()

    def __len__(self):
        return len(self.entries)

    def append(self, msg):
        seq = msg["seq"]
        if type(seq) is not int or seq < 1:
            raise ValueError("Invalid sequence")
        previous = self.entries[seq - 1] if seq <= len(self) else self.pending.get(seq)
        if previous:
            if previous != msg:
                raise ValueError("Conflicting sequence")
            return []
        if msg["message_id"] in self.ids:
            raise ValueError("Repeated ID at another sequence")
        self.ids.add(msg["message_id"])
        self.pending[seq] = msg
        start = len(self)
        while len(self) + 1 in self.pending:
            self.entries.append(self.pending.pop(len(self) + 1))
        return self.entries[start:]

    def gap(self):
        if self.pending:
            return len(self) + 1, min(self.pending) - 1

    def replay(self, first, last):
        if type(first) is not int or type(last) is not int or not 1 <= first <= last <= len(self):
            raise ValueError("Invalid replay range")
        return self.entries[first - 1:last]
