"""Tests for HealthServicer."""
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest
from fakes_role3 import FakeClock

from role3_fault.fault_injection import FaultInjector
from role3_fault.health_service import HealthServicer


@pytest.mark.parametrize("local, received, expected_reply", [
    (0, 0, 2),  # +1 for receiving the ping, +1 for sending the reply
    (0, 10, 12),  # the sender is ahead: jump past its value
    (20, 10, 22),  # this node is ahead: keep its own value
])
def test_ping_moves_the_lamport_clock(local, received, expected_reply):
    clock = FakeClock()
    for _ in range(local):
        clock.tick()

    request = kv_pb2.PingRequest(sender_id="node1", lamport_ts=received)
    reply = HealthServicer("node2", clock).Ping(request, context=None)

    assert reply == kv_pb2.PingReply(node_id="node2", lamport_ts=expected_reply)
    assert clock.current() == expected_reply


def test_ping_over_grpc_updates_the_clocks_of_both_nodes():
    """node1 pings node2 the way the failure detector will do it."""
    clock1, clock2 = FakeClock(), FakeClock()
    server = grpc.server(
        ThreadPoolExecutor(max_workers=4),
        interceptors=FaultInjector("node2", clock2).server_interceptors(),
    )
    kv_pb2_grpc.add_HealthServiceServicer_to_server(HealthServicer("node2", clock2), server)
    port = server.add_insecure_port("127.0.0.1:0")  # 0 = any free port
    server.start()
    try:
        channel = FaultInjector("node1", clock1).channel("node2", f"127.0.0.1:{port}")
        request = kv_pb2.PingRequest(sender_id="node1", lamport_ts=clock1.tick())
        reply = kv_pb2_grpc.HealthServiceStub(channel).Ping(request, timeout=5)
        clock1.update(reply.lamport_ts)
    finally:
        server.stop(grace=None).wait()

    assert reply.node_id == "node2"
    # node1 sends at 1, node2 receives at 2 and replies at 3, node1 receives at 4.
    assert (request.lamport_ts, reply.lamport_ts) == (1, 3)
    assert (clock1.current(), clock2.current()) == (4, 3)
