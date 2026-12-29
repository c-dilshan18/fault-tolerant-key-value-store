"""Failure detector: decides which peers are alive from how long they were silent.

First version: only the peer table. The loop that pings the peers and logging
of state changes are not there yet.
"""
import threading

from common.interfaces import FailureDetector


class HeartbeatFailureDetector(FailureDetector):
    """Remembers when each peer was last heard from. A peer that was silent for
    longer than timeout_ms counts as DOWN, until it is heard from again.

    A slow peer looks the same as a dead one, so DOWN is only a suspicion.
    """

    def __init__(self, node_id: str, peers: dict, clock, fault_injector,
                 interval_ms: int, timeout_ms: int, ping_timeout_ms: int, logger=None):
        self._node_id = node_id
        self._peers = dict(peers)  # peer_id -> address
        self._clock = clock
        self._fault_injector = fault_injector
        self._interval_ms = interval_ms
        self._timeout_ms = timeout_ms
        self._ping_timeout_ms = ping_timeout_ms
        self._logger = logger
        # Raft and gRPC threads read the table while pings update it.
        self._lock = threading.Lock()
        # Grace period: every peer starts as just heard from. Otherwise all
        # peers would look DOWN until the first pings are answered.
        now = clock.monotonic_ms()
        self._last_heard_ms = {peer_id: now for peer_id in self._peers}

    def start(self) -> None:
        raise NotImplementedError("the ping loop is not written yet")

    def stop(self) -> None:
        """Nothing to stop yet: there is no ping loop."""

    def is_alive(self, peer_id: str) -> bool:
        """False for a peer that is not in the table."""
        with self._lock:
            return (peer_id in self._last_heard_ms
                    and self._is_recent(peer_id, self._clock.monotonic_ms()))

    def alive_peers(self) -> list:
        """Sorted ids of the peers that are alive. This node is not included."""
        with self._lock:
            now = self._clock.monotonic_ms()  # one time for the whole list
            return sorted(peer_id for peer_id in self._last_heard_ms
                          if self._is_recent(peer_id, now))

    def _record_reply(self, peer_id: str) -> None:
        """Call when a peer has answered a ping."""
        with self._lock:
            self._last_heard_ms[peer_id] = self._clock.monotonic_ms()

    def _is_recent(self, peer_id: str, now: int) -> bool:
        """The caller must hold the lock."""
        return now - self._last_heard_ms[peer_id] <= self._timeout_ms
