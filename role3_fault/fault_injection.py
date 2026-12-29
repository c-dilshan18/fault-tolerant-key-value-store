"""Fault injection for node-to-node gRPC traffic.

Every outgoing call says which node sent it, and can be blocked, dropped or
delayed. Incoming calls from blocked peers are rejected, so blocking a peer on
one node cuts the traffic in both directions. Clock skew is passed to the clock.
"""
import random
import threading
import time
from typing import NamedTuple, Optional

import grpc
import kv_pb2

# Metadata key that carries the sender's node id. gRPC needs it in lower case.
NODE_ID_HEADER = "x-node-id"

# Calls to these services are never blocked: clients must be able to reach every
# node, and an admin must always be able to send "heal".
NEVER_BLOCKED = ("/kv.ClientService/", "/kv.AdminService/")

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


class InjectedRpcError(grpc.RpcError):
    """Raised instead of making the call. It has code() and details() like a real
    gRPC error, so callers do not need to know about fault injection."""

    def __init__(self, code: grpc.StatusCode, details: str):
        super().__init__(f"{code.name}: {details}")
        self._code = code
        self._details = details

    def code(self) -> grpc.StatusCode:
        return self._code

    def details(self) -> str:
        return self._details


class _OutgoingInterceptor(grpc.UnaryUnaryClientInterceptor):
    """Applies the faults to every call to one peer, and adds x-node-id. All RPCs
    in kv.proto are unary-unary (one request, one reply), so this one interceptor
    type covers them all."""

    def __init__(self, node_id: str, peer_id: str, get_faults, rng):
        self._node_id = node_id
        self._peer_id = peer_id
        self._get_faults = get_faults
        self._rng = rng

    def intercept_unary_unary(self, continuation, client_call_details, request):
        timeout = self._apply_faults(client_call_details.timeout)
        # The details belong to the caller, so change a copy. Metadata is None
        # when the caller passed none.
        metadata = tuple(client_call_details.metadata or ())
        details = _CallDetails(
            method=client_call_details.method,
            timeout=timeout,
            metadata=metadata + ((NODE_ID_HEADER, self._node_id),),
            credentials=client_call_details.credentials,
            wait_for_ready=client_call_details.wait_for_ready,
            compression=client_call_details.compression,
        )
        return continuation(details, request)

    def _apply_faults(self, timeout: Optional[float]) -> Optional[float]:
        """Raise InjectedRpcError or wait, as the faults say. Returns the time in
        seconds that is left for the call (None = no deadline)."""
        faults = self._get_faults()
        if self._peer_id in faults.blocked_peers:
            raise InjectedRpcError(grpc.StatusCode.UNAVAILABLE,
                                   f"fault injection: {self._peer_id} is blocked")
        # random() is at least 0 and below 1, so rate 0 never drops and 1 always.
        if self._rng.random() < faults.drop_rate:
            raise InjectedRpcError(grpc.StatusCode.UNAVAILABLE,
                                   f"fault injection: call to {self._peer_id} dropped")
        if faults.delay_ms == 0:
            return timeout
        # The delay plays a slow network, so it uses up the caller's deadline.
        delay = faults.delay_ms / 1000
        if timeout is None:
            time.sleep(delay)
            return None
        if delay >= timeout:
            time.sleep(max(0, timeout))  # the caller waits until its deadline
            raise InjectedRpcError(grpc.StatusCode.DEADLINE_EXCEEDED,
                                   f"fault injection: call to {self._peer_id} delayed too long")
        time.sleep(delay)
        return timeout - delay


class _IncomingInterceptor(grpc.ServerInterceptor):
    """Rejects node-to-node calls from blocked peers. Drops and delays are not
    applied here: the sender does that, and doing it twice would double them."""

    def __init__(self, node_id: str, get_faults):
        self._node_id = node_id
        self._get_faults = get_faults

    def intercept_service(self, continuation, handler_call_details):
        """Returns the handler that will answer this call."""
        if handler_call_details.method.startswith(NEVER_BLOCKED):
            return continuation(handler_call_details)
        # A call without the header did not come from a node, so let it through.
        sender = dict(handler_call_details.invocation_metadata).get(NODE_ID_HEADER)
        if sender not in self._get_faults().blocked_peers:
            return continuation(handler_call_details)

        def reject(request, context):
            context.abort(grpc.StatusCode.UNAVAILABLE,
                          f"fault injection: {self._node_id} blocks {sender}")

        return grpc.unary_unary_rpc_method_handler(reject)


class FaultInjector:
    """Creates the channels for all node-to-node calls (Raft and pings), and
    holds the faults that this node should inject."""

    def __init__(self, node_id: str, clock, logger=None, rng=None):
        self._node_id = node_id
        self._clock = clock
        self._logger = logger
        # Decides which calls to drop. Tests pass a random.Random with a
        # fixed seed, so that they always get the same drops.
        self._rng = rng if rng is not None else random.Random()
        self._lock = threading.Lock()
        self._channels = {}  # peer_id -> (address, grpc.Channel)
        self._faults = Faults()  # none

    def channel(self, peer_id: str, address: str) -> grpc.Channel:
        """Use for EVERY node-to-node channel (Raft and failure-detector pings).

        Calling it again for the same peer returns the same channel. Raft and
        the failure detector share it, so callers must not close it.

        A blocked, dropped or too long delayed call raises InjectedRpcError. With
        stub.X.future(), result() raises it. A delay holds up the thread that
        makes the call, also with .future(), so call each peer from its own thread.

        Peer addresses are fixed (env PEERS), so a different address for a
        known peer is a mistake in the caller and raises ValueError.
        """
        with self._lock:
            if peer_id not in self._channels:
                channel = grpc.intercept_channel(
                    grpc.insecure_channel(address, options=RECONNECT_OPTIONS),
                    _OutgoingInterceptor(self._node_id, peer_id, self.faults, self._rng),
                )
                self._channels[peer_id] = (address, channel)
            known_address, channel = self._channels[peer_id]
            if address != known_address:
                raise ValueError(
                    f"{peer_id} already has a channel to {known_address}, got {address}")
            return channel

    def server_interceptors(self) -> list:
        """Pass to grpc.server(..., interceptors=fault_injector.server_interceptors())."""
        return [_IncomingInterceptor(self._node_id, self.faults)]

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
