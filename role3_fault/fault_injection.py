"""Fault injection for node-to-node gRPC traffic.

Every outgoing call says which node sent it, and clock skew works. The other
faults are stored, but blocking, delays and drops are not applied to calls yet.
"""
import random
import threading
from typing import NamedTuple, Optional

import grpc
import kv_pb2

# Metadata key that carries the sender's node id. gRPC needs it in lower case.
NODE_ID_HEADER = "x-node-id"

# While a peer is down, gRPC waits longer and longer between attempts to
# reconnect: up to 2 minutes by default. A restarted node would then look dead
# long after it is back. These options keep the wait at about 1 second.
RECONNECT_OPTIONS = (
    ("grpc.max_reconnect_backoff_ms", 1000),  # longest wait between attempts
    ("grpc.min_reconnect_backoff_ms", 1000),  # time one attempt gets (default 20 s)
)


class Faults(NamedTuple):
    """The faults for node-to-node calls. It cannot be changed, only replaced as
    a whole, so nobody can see half of an old config and half of a new one."""

    blocked_peers: frozenset = frozenset()
    delay_ms: int = 0
    drop_rate: float = 0.0  # 0 = drop nothing, 1 = drop every call


class _CallDetails(NamedTuple):
    """The fields of grpc.ClientCallDetails. gRPC has no public class that can
    be created with new values, so interceptors have to bring their own."""

    method: str
    timeout: Optional[float]
    metadata: Optional[tuple]
    credentials: Optional[grpc.CallCredentials]
    wait_for_ready: Optional[bool]
    compression: Optional[grpc.Compression]


class _NodeIdInterceptor(grpc.UnaryUnaryClientInterceptor):
    """Adds x-node-id to every call. All RPCs in kv.proto are unary-unary
    (one request, one reply), so this one interceptor type covers them all."""

    def __init__(self, node_id: str):
        self._node_id = node_id

    def intercept_unary_unary(self, continuation, client_call_details, request):
        # The details belong to the caller, so change a copy. Metadata is None
        # when the caller passed none.
        metadata = tuple(client_call_details.metadata or ())
        details = _CallDetails(
            method=client_call_details.method,
            timeout=client_call_details.timeout,
            metadata=metadata + ((NODE_ID_HEADER, self._node_id),),
            credentials=client_call_details.credentials,
            wait_for_ready=client_call_details.wait_for_ready,
            compression=client_call_details.compression,
        )
        return continuation(details, request)


class _PassThroughInterceptor(grpc.ServerInterceptor):
    """Placeholder: lets every incoming call through. Calls from blocked peers
    will be rejected here."""

    def intercept_service(self, continuation, handler_call_details):
        return continuation(handler_call_details)


class FaultInjector:
    """Creates the channels for all node-to-node calls (Raft and pings), and
    holds the faults that this node should inject."""

    def __init__(self, node_id: str, clock, logger=None, rng=None):
        self._node_id = node_id
        self._clock = clock
        self._logger = logger
        # Will decide which calls to drop. Tests pass a random.Random with a
        # fixed seed, so that they always get the same drops.
        self._rng = rng if rng is not None else random.Random()
        self._lock = threading.Lock()
        self._channels = {}  # peer_id -> (address, grpc.Channel)
        self._faults = Faults()  # none

    def channel(self, peer_id: str, address: str) -> grpc.Channel:
        """Use for EVERY node-to-node channel (Raft and failure-detector pings).

        Calling it again for the same peer returns the same channel. Raft and
        the failure detector share it, so callers must not close it.

        Peer addresses are fixed (env PEERS), so a different address for a
        known peer is a mistake in the caller and raises ValueError.
        """
        with self._lock:
            if peer_id not in self._channels:
                channel = grpc.intercept_channel(
                    grpc.insecure_channel(address, options=RECONNECT_OPTIONS),
                    _NodeIdInterceptor(self._node_id),
                )
                self._channels[peer_id] = (address, channel)
            known_address, channel = self._channels[peer_id]
            if address != known_address:
                raise ValueError(
                    f"{peer_id} already has a channel to {known_address}, got {address}")
            return channel

    def server_interceptors(self) -> list:
        """Pass to grpc.server(..., interceptors=fault_injector.server_interceptors())."""
        return [_PassThroughInterceptor()]

    def set_fault(self, config) -> None:
        """Apply a kv FaultConfig. Called by AdminService.SetFault.

        It replaces the whole previous config, so an empty one heals everything.
        An impossible value raises ValueError and changes nothing.
        """
        if config.delay_ms < 0:
            raise ValueError(f"delay_ms must not be negative, got {config.delay_ms}")
        if not 0 <= config.drop_rate <= 1:
            raise ValueError(f"drop_rate must be from 0 to 1, got {config.drop_rate}")
        # Copy the values: the caller may change its config object later.
        faults = Faults(frozenset(config.blocked_peers), config.delay_ms, config.drop_rate)
        offset_ms = config.clock_offset_ms
        with self._lock:
            # Both under one lock, so that with two calls at the same time the
            # faults and the clock offset come from the same config.
            self._faults = faults
            self._clock.set_offset_ms(offset_ms)
        self._log(faults, offset_ms)  # without the lock: logging can be slow

    def faults(self) -> Faults:
        """The current faults. Read them once per call and use that result."""
        with self._lock:
            return self._faults

    def _log(self, faults: Faults, offset_ms: int) -> None:
        if faults == Faults() and offset_ms == 0:
            message = "faults cleared"
        else:
            blocked = ",".join(sorted(faults.blocked_peers)) or "none"
            message = (f"faults set: blocked={blocked} delay={faults.delay_ms} ms "
                       f"drop={faults.drop_rate} skew={offset_ms} ms")
        if self._logger is not None:
            self._logger.log(message)
        else:
            print(message, flush=True)
