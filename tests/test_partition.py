"""Partition and heal test: three nodes in this process, each with its own
FaultInjector and a real gRPC server, ping each other in every direction."""
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest
from fakes_role3 import FakeClock, FakeLogger

from role3_fault.fault_injection import FaultInjector
from role3_fault.health_service import HealthServicer

NODE_IDS = ["node1", "node2", "node3"]
ALL_LINKS = {(a, b) for a in NODE_IDS for b in NODE_IDS if a != b}


class Node:
    """A node with only the parts that this test needs."""

    def __init__(self, node_id):
        clock = FakeClock()
        self.injector = FaultInjector(node_id, clock, FakeLogger())
        self._server = grpc.server(ThreadPoolExecutor(max_workers=4),
                                   interceptors=self.injector.server_interceptors())
        kv_pb2_grpc.add_HealthServiceServicer_to_server(
            HealthServicer(node_id, clock), self._server)
        port = self._server.add_insecure_port("127.0.0.1:0")  # 0 = any free port
        self.address = f"127.0.0.1:{port}"
        self._server.start()

    def can_ping(self, peer_id, address):
        stub = kv_pb2_grpc.HealthServiceStub(self.injector.channel(peer_id, address))
        try:
            reply = stub.Ping(kv_pb2.PingRequest(), timeout=5)
        except grpc.RpcError as error:
            # Any other error would mean that the test itself is broken.
            assert error.code() == grpc.StatusCode.UNAVAILABLE
            assert error.details().startswith("fault injection: ")
            return False
        assert reply.node_id == peer_id
        return True

    def stop(self):
        self._server.stop(grace=None).wait()


@pytest.fixture
def nodes():
    nodes = {node_id: Node(node_id) for node_id in NODE_IDS}
    yield nodes
    for node in nodes.values():
        node.stop()


def working_links(nodes):
    """Every (sender, receiver) pair whose ping is answered."""
    return {(a, b) for a, b in ALL_LINKS if nodes[a].can_ping(b, nodes[b].address)}


@pytest.mark.parametrize("blocked", [
    {"node1": ["node2", "node3"]},  # set only on the node that is cut off
    {"node2": ["node1"], "node3": ["node1"]},  # set only on the other side
    {"node1": ["node2", "node3"], "node2": ["node1"], "node3": ["node1"]},  # on both
], ids=["one_side", "other_side", "both_sides"])
def test_partition_cuts_node1_off_in_both_directions_until_healed(nodes, blocked):
    assert working_links(nodes) == ALL_LINKS

    for node_id, peers in blocked.items():
        nodes[node_id].injector.set_fault(kv_pb2.FaultConfig(blocked_peers=peers))
    # node1 reaches nobody and nobody reaches node1. The others are not affected.
    assert working_links(nodes) == {("node2", "node3"), ("node3", "node2")}

    for node_id in blocked:
        nodes[node_id].injector.set_fault(kv_pb2.FaultConfig())
    assert working_links(nodes) == ALL_LINKS
