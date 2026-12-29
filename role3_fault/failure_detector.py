"""Failure detector: pings every peer and decides which ones are alive from how
long they were silent. Logging of state changes is not there yet.
"""
import threading
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc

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
        self._last_heard_ms = self._all_just_heard()
        self._thread = None  # the ping loop, while it is running
        self._stop_event = None  # set it to end that loop

    def start(self) -> None:
        """Start pinging in the background. Does nothing if already started."""
        with self._lock:
            if self._thread is not None:
                return
            stubs = {
                peer_id: kv_pb2_grpc.HealthServiceStub(
                    self._fault_injector.channel(peer_id, address))
                for peer_id, address in self._peers.items()
            }
            # Nobody was pinged until now, so that silence must not count.
            self._last_heard_ms = self._all_just_heard()
            # Each loop gets its own event, so a new start() cannot wake up a
            # loop that was told to stop.
            self._stop_event = threading.Event()
            self._thread = threading.Thread(
                target=self._ping_loop, args=(stubs, self._stop_event),
                name="failure-detector", daemon=True)
            self._thread.start()

    def stop(self) -> None:
        """Stop pinging. Does nothing if not running. Does not wait for pings
        that are still on their way; they end at their deadline."""
        with self._lock:
            thread, self._thread = self._thread, None
            if thread is None:
                return
            self._stop_event.set()
        thread.join()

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

    def _ping_loop(self, stubs: dict, stop_event: threading.Event) -> None:
        """Ping all peers every interval_ms until stop_event is set."""
        # One worker per peer, so a slow peer cannot delay the others. The pool
        # does not accept 0 workers, which a node without peers would give.
        pool = ThreadPoolExecutor(max_workers=max(1, len(stubs)),
                                  thread_name_prefix="ping")
        pings = {}  # peer_id -> Future of its last ping
        while not stop_event.is_set():
            for peer_id, stub in stubs.items():
                # Do not pile up pings for a peer that has not answered yet.
                if peer_id not in pings or pings[peer_id].done():
                    pings[peer_id] = pool.submit(self._ping, peer_id, stub)
            # Unlike time.sleep(), this returns as soon as stop() is called.
            stop_event.wait(self._interval_ms / 1000)
        pool.shutdown(wait=False, cancel_futures=True)

    def _ping(self, peer_id: str, stub) -> None:
        # Lamport rules: sending the ping and receiving the reply are events.
        request = kv_pb2.PingRequest(sender_id=self._node_id,
                                     lamport_ts=self._clock.tick())
        try:
            reply = stub.Ping(request, timeout=self._ping_timeout_ms / 1000)
        except grpc.RpcError:
            return  # one lost ping is not a failure, only a long silence is
        self._clock.update(reply.lamport_ts)
        self._record_reply(peer_id)

    def _all_just_heard(self) -> dict:
        """Grace period: every peer starts as just heard from. Otherwise all
        peers would look DOWN until the first pings are answered."""
        now = self._clock.monotonic_ms()
        return {peer_id: now for peer_id in self._peers}

    def _record_reply(self, peer_id: str) -> None:
        """Call when a peer has answered a ping."""
        with self._lock:
            self._last_heard_ms[peer_id] = self._clock.monotonic_ms()

    def _is_recent(self, peer_id: str, now: int) -> bool:
        """The caller must hold the lock."""
        return now - self._last_heard_ms[peer_id] <= self._timeout_ms
