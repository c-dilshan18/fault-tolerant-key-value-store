"""Integration test: a real HeartbeatFailureDetector pings real gRPC servers, and
one of them is stopped and started again."""
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2_grpc
import pytest
from fakes_role3 import FakeClock, FakeLogger, RealtimeClock, wait_until

from role3_fault.failure_detector import HeartbeatFailureDetector
from role3_fault.fault_injection import FaultInjector
from role3_fault.health_service import HealthServicer

INTERVAL_MS = 50
TIMEOUT_MS = 300
PING_TIMEOUT_MS = 40


class LocalNode:
    """The part of a node that answers pings. It can be stopped and started
    again on the same port, like a container after docker kill and start."""

    def __init__(self, node_id):
        self._node_id = node_id
        self._server = None
        self._port = 0  # 0 = any free port, chosen at the first start
        self.start()

    @property
    def address(self):
        return f"127.0.0.1:{self._port}"

    def start(self):
        clock = FakeClock()
        self._server = grpc.server(
            ThreadPoolExecutor(max_workers=4),
            interceptors=FaultInjector(self._node_id, clock).server_interceptors())
        kv_pb2_grpc.add_HealthServiceServicer_to_server(
            HealthServicer(self._node_id, clock), self._server)
        self._port = self._server.add_insecure_port(self.address)
        self._server.start()

    def stop(self):
        self._server.stop(grace=None).wait()


@pytest.fixture
def nodes():
    nodes = {"node2": LocalNode("node2"), "node3": LocalNode("node3")}
    yield nodes
    for node in nodes.values():
        node.stop()


def test_stopped_peer_goes_down_and_comes_back_after_a_restart(nodes):
    """The waits are longer than a normal detection (about 400 ms), because a busy
    computer can delay pings and make a healthy peer look DOWN for a moment."""
    clock, logger = RealtimeClock(), FakeLogger()
    detector = HeartbeatFailureDetector(
        "node1", {node_id: node.address for node_id, node in nodes.items()},
        clock, FaultInjector("node1", clock),
        interval_ms=INTERVAL_MS, timeout_ms=TIMEOUT_MS,
        ping_timeout_ms=PING_TIMEOUT_MS, logger=logger)

    def last_state(peer_id):
        """The newest recorded state, or None if the peer never changed."""
        return next((t.state for t in reversed(detector.transitions())
                     if t.peer == peer_id), None)

    detector.start()
    try:
        # Once the grace period is over, only real replies keep a peer alive.
        grace_period_end = clock.monotonic_ms() + TIMEOUT_MS
        wait_until(lambda: clock.monotonic_ms() > grace_period_end
                   and detector.alive_peers() == ["node2", "node3"])

        nodes["node2"].stop()
        wait_until(lambda: last_state("node2") == "DOWN")
        wait_until(lambda: detector.alive_peers() == ["node3"])

        nodes["node2"].start()
        # gRPC tries to reconnect about once per second (RECONNECT_OPTIONS).
        wait_until(lambda: last_state("node2") == "UP", timeout_s=10)
        wait_until(lambda: detector.alive_peers() == ["node2", "node3"])
    finally:
        detector.stop()

    assert any(m.startswith("peer node2 DOWN (silent ") for m in logger.messages)
    assert "peer node2 UP (rejoined)" in logger.messages
