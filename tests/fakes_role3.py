"""Fakes for role 3 tests, so they do not need the other roles' code."""
import threading
import time

from common.interfaces import Clock, Consensus, FailureDetector, StateMachine


class FakeClock(Clock):
    """A clock that only moves when the test calls advance().

    Tests of timeouts are then exact and do not have to sleep. The Lamport
    counter has a lock because gRPC handlers use the clock from other threads.
    """

    def __init__(self, wall_ms: int = 1_000_000, monotonic_ms: int = 0):
        self._wall_ms = wall_ms
        self._monotonic_ms = monotonic_ms
        self._offset_ms = 0
        self._lamport = 0
        self._lock = threading.Lock()

    def advance(self, ms: int) -> None:
        """Let ms milliseconds pass. Not part of Clock: only tests call it."""
        self._wall_ms += ms
        self._monotonic_ms += ms

    def now_ms(self) -> int:
        return self._wall_ms + self._offset_ms

    def monotonic_ms(self) -> int:
        return self._monotonic_ms  # never includes the offset

    def set_offset_ms(self, offset_ms: int) -> None:
        self._offset_ms = offset_ms

    def offset_ms(self) -> int:
        return self._offset_ms

    def tick(self) -> int:
        with self._lock:
            self._lamport += 1
            return self._lamport

    def update(self, received: int) -> int:
        with self._lock:
            self._lamport = max(self._lamport, received) + 1
            return self._lamport

    def current(self) -> int:
        with self._lock:
            return self._lamport


class RealtimeClock(FakeClock):
    """A FakeClock whose monotonic time really passes, for tests with real
    timeouts. A Clock is the one place where time.monotonic() belongs."""

    def monotonic_ms(self) -> int:
        return int(time.monotonic() * 1000)


class FakeLogger:
    """Remembers the messages. Same log() arguments as Role 1's NodeLogger."""

    def __init__(self):
        self.messages = []

    def log(self, message, term=0, role="-"):
        self.messages.append(message)


class FakeConsensus(Consensus):
    """A follower with fixed values. Each value is different, so a test notices
    when two of them are mixed up. Tests may set leader."""

    def __init__(self, leader="node3"):
        self.leader = leader  # None = no known leader

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    def propose(self, command, timeout_s: float = 2.0):
        raise NotImplementedError("role 3 never proposes commands")

    def is_leader(self) -> bool:
        return False

    def leader_id(self):
        return self.leader

    def current_term(self) -> int:
        return 4

    def role(self) -> str:
        return "follower"

    def commit_index(self) -> int:
        return 17

    def last_log_index(self) -> int:
        return 19


class FakeFailureDetector(FailureDetector):
    """The given peers are alive, all others are not."""

    def __init__(self, alive=()):
        self.alive = sorted(alive)

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    def is_alive(self, peer_id: str) -> bool:
        return peer_id in self.alive

    def alive_peers(self) -> list:
        return list(self.alive)


class FakeStateMachine(StateMachine):
    """Stores nothing, but has a digest."""

    def apply(self, command):
        raise NotImplementedError("role 3 never applies commands")

    def digest(self) -> str:
        return "abc123"


def wait_until(condition, timeout_s=5):
    """Wait for something another thread does. Fails if it never happens."""
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "waited too long"
        time.sleep(0.005)
