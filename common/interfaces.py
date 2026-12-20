from abc import ABC, abstractmethod
from typing import Optional

from common.errors import NotLeader, ProposeTimeout  # noqa: F401


class Clock(ABC):
    """Role 1. Wall clock (with injectable skew) plus a Lamport clock."""

    @abstractmethod
    def now_ms(self) -> int:
        """Wall-clock time in ms, including any injected offset.
        Use for timestamps only, never for measuring durations."""

    @abstractmethod
    def monotonic_ms(self) -> int:
        """Monotonic time in ms (time.monotonic()). Never skewed, never jumps.
        Use for durations and timeouts: heartbeats, election timeouts,
        failure detection."""

    @abstractmethod
    def set_offset_ms(self, offset_ms: int) -> None:
        """Inject clock skew (used by the fault-injection admin call)."""

    @abstractmethod
    def offset_ms(self) -> int:
        """Current injected offset in ms."""

    @abstractmethod
    def tick(self) -> int:
        """Local or send event. Returns the new Lamport value."""

    @abstractmethod
    def update(self, received: int) -> int:
        """Receive event. Sets Lamport to max(local, received)+1 and returns it."""

    @abstractmethod
    def current(self) -> int:
        """Current Lamport value without changing it."""


class Consensus(ABC):
    """Role 2. Raft-style leader election and log replication."""

    @abstractmethod
    def start(self) -> None: ...

    @abstractmethod
    def stop(self) -> None: ...

    @abstractmethod
    def propose(self, command, timeout_s: float = 2.0):
        """Leader only. Blocks until the command is committed AND applied,
        then returns the kv Reply from the state machine.
        Raises NotLeader(leader_hint) or ProposeTimeout."""

    @abstractmethod
    def is_leader(self) -> bool: ...

    @abstractmethod
    def leader_id(self) -> Optional[str]: ...

    @abstractmethod
    def current_term(self) -> int: ...

    @abstractmethod
    def role(self) -> str:
        """'follower', 'candidate' or 'leader'."""

    @abstractmethod
    def commit_index(self) -> int: ...

    @abstractmethod
    def last_log_index(self) -> int: ...


class FailureDetector(ABC):
    """Role 3. Heartbeat-based detection of dead peers."""

    @abstractmethod
    def start(self) -> None: ...

    @abstractmethod
    def stop(self) -> None: ...

    @abstractmethod
    def is_alive(self, peer_id: str) -> bool: ...

    @abstractmethod
    def alive_peers(self) -> list: ...


class StateMachine(ABC):
    """Role 4. The key-value store itself."""

    @abstractmethod
    def apply(self, command):
        """Apply a committed command and return a kv Reply.
        MUST be deterministic: no time, no randomness."""

    @abstractmethod
    def digest(self) -> str:
        """Hash of the full state, used to check all replicas are identical."""


class Storage(ABC):
    """Role 3. Durable Raft state, so a restarted node keeps its term, vote
    and log. Called by Consensus (Role 2). Every method returns only after
    the data is safely written."""

    @abstractmethod
    def load(self) -> tuple:
        """Read saved state at start-up.
        Returns (current_term: int, voted_for: Optional[str], entries: list of
        kv LogEntry). A fresh node returns (0, None, [])."""

    @abstractmethod
    def save_term_and_vote(self, term: int, voted_for: Optional[str]) -> None:
        """Save currentTerm and votedFor (None = no vote in this term)."""

    @abstractmethod
    def append_entries(self, entries: list) -> None:
        """Append kv LogEntry objects to the end of the saved log."""

    @abstractmethod
    def truncate_from(self, index: int) -> None:
        """Delete the saved entry at this log index and every entry after it."""