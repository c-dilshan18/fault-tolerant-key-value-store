"""Temporary stand-ins so the 5-node cluster can run end to end before the
real parts exist. Each fake is replaced by the real implementation of the
same interface (see docs/CONTRACT.md, "Constructors and start-up order").

    FakeClock          -> role1_time NodeClock       (Siluni)
    FakeStateMachine   -> role4_replication KVStateMachine (Chathuka)
    FakeConsensus      -> role2_consensus RaftNode   (Dilshan)
    FakeHealthServicer -> role3_fault HealthServicer (Pasindu)
    FakeAdminServicer  -> role3_fault AdminServicer  (Pasindu)
"""
import hashlib
import threading
import time

import kv_pb2
import kv_pb2_grpc

from common.errors import NotLeader
from common.interfaces import Clock, Consensus, StateMachine


class FakeClock(Clock):
    def __init__(self):
        self._lock = threading.Lock()
        self._lamport = 0
        self._offset_ms = 0

    def now_ms(self) -> int:
        return int(time.time() * 1000) + self._offset_ms

    def monotonic_ms(self) -> int:
        return int(time.monotonic() * 1000)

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
        return self._lamport


class FakeStateMachine(StateMachine):
    """A dict with PUT, GET, DELETE and CAS. Deterministic (no time, no randomness)."""

    def __init__(self):
        self._data = {}
        self._seen = {}  # request_id -> Reply, so a retried request applies once

    def apply(self, command):
        if command.request_id and command.request_id in self._seen:
            return self._seen[command.request_id]
        reply = self._execute(command)
        if command.request_id:
            self._seen[command.request_id] = reply
        return reply

    def _execute(self, c):
        op = c.op.upper()
        if op == "PUT":
            self._data[c.key] = c.value
            return kv_pb2.Reply(status="OK", value=c.value)
        if op == "GET":
            if c.key not in self._data:
                return kv_pb2.Reply(status="NOT_FOUND")
            return kv_pb2.Reply(status="OK", value=self._data[c.key])
        if op == "DELETE":
            if c.key not in self._data:
                return kv_pb2.Reply(status="NOT_FOUND")
            del self._data[c.key]
            return kv_pb2.Reply(status="OK")
        if op == "CAS":
            current = self._data.get(c.key, "")
            if current == c.expected_value:
                self._data[c.key] = c.value
                return kv_pb2.Reply(status="OK", value=c.value)
            return kv_pb2.Reply(status="CAS_FAILED", value=current)
        raise ValueError("unknown op: %r" % c.op)

    def digest(self) -> str:
        items = "|".join("%s=%s" % (k, self._data[k]) for k in sorted(self._data))
        return hashlib.sha256(items.encode()).hexdigest()[:16]


class FakeConsensus(Consensus):
    """node1 is always the leader and applies commands straight away.
    Every other node answers NOT_LEADER, so clients can practise redirects."""

    def __init__(self, node_id, state_machine):
        self._node_id = node_id
        self._sm = state_machine
        self._index = 0
        self._lock = threading.Lock()

    def start(self) -> None:
        pass

    def stop(self) -> None:
        pass

    def propose(self, command, timeout_s: float = 2.0):
        if not self.is_leader():
            raise NotLeader("node1")
        with self._lock:
            self._index += 1
            return self._sm.apply(command)

    def is_leader(self) -> bool:
        return self._node_id == "node1"

    def leader_id(self):
        return "node1"

    def current_term(self) -> int:
        return 1

    def role(self) -> str:
        return "leader" if self.is_leader() else "follower"

    def commit_index(self) -> int:
        return self._index

    def last_log_index(self) -> int:
        return self._index


class FakeHealthServicer(kv_pb2_grpc.HealthServiceServicer):
    def __init__(self, node_id, clock):
        self._node_id = node_id
        self._clock = clock

    def Ping(self, request, context):
        self._clock.update(request.lamport_ts)
        return kv_pb2.PingReply(node_id=self._node_id, lamport_ts=self._clock.tick())


class FakeAdminServicer(kv_pb2_grpc.AdminServiceServicer):
    """GetStatus reports the node's state; SetFault passes every fault on to the
    FaultInjector."""

    def __init__(self, node_id, clock, consensus, state_machine, fault_injector):
        self._node_id = node_id
        self._clock = clock
        self._consensus = consensus
        self._sm = state_machine
        self._fault_injector = fault_injector

    def SetFault(self, request, context):
        self._fault_injector.set_fault(request)
        return kv_pb2.Empty()

    def GetStatus(self, request, context):
        return kv_pb2.NodeStatus(
            node_id=self._node_id,
            role=self._consensus.role(),
            term=self._consensus.current_term(),
            leader_id=self._consensus.leader_id() or "",
            commit_index=self._consensus.commit_index(),
            last_log_index=self._consensus.last_log_index(),
            lamport=self._clock.current(),
            clock_offset_ms=self._clock.offset_ms(),
            alive_peers=[],
            digest=self._sm.digest(),
        )
