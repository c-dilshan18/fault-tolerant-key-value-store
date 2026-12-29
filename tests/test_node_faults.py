"""SetFault on running nodes: three nodes built by node/main.py, with real gRPC.

The faults are set and their effect is read the way a script does it: with
SetFault and GetStatus. Each node reports which peers it finds alive."""
import socket

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest
from fakes_role3 import wait_until

from node.main import build_server

NODE_IDS = ["node1", "node2", "node3"]
EVERYONE = {"node1": ["node2", "node3"], "node2": ["node1", "node3"],
            "node3": ["node1", "node2"]}


def free_ports(count):
    """The nodes need each other's ports before any of them is started."""
    sockets = [socket.create_server(("127.0.0.1", 0)) for _ in range(count)]
    ports = [s.getsockname()[1] for s in sockets]
    for s in sockets:
        s.close()
    return ports


class Cluster:
    def __init__(self):
        addresses = {node_id: f"127.0.0.1:{port}"
                     for node_id, port in zip(NODE_IDS, free_ports(len(NODE_IDS)))}
        self._servers, self._detectors, self._channels = [], [], {}
        for node_id, address in addresses.items():
            peers = {p: a for p, a in addresses.items() if p != node_id}
            server, _, _, detector, _ = build_server(
                node_id, int(address.split(":")[1]), peers)
            server.start()
            self._servers.append(server)
            self._detectors.append(detector)
            self._channels[node_id] = grpc.insecure_channel(address)
        for detector in self._detectors:
            detector.start()

    def set_fault(self, node_id, **faults):
        stub = kv_pb2_grpc.AdminServiceStub(self._channels[node_id])
        stub.SetFault(kv_pb2.FaultConfig(**faults), timeout=5)

    def status(self, node_id):
        stub = kv_pb2_grpc.AdminServiceStub(self._channels[node_id])
        return stub.GetStatus(kv_pb2.Empty(), timeout=5)

    def put(self, node_id):
        stub = kv_pb2_grpc.ClientServiceStub(self._channels[node_id])
        return stub.Execute(kv_pb2.Command(op="PUT", key="a", value="1"), timeout=5).status

    def wait_until_alive(self, expected):
        """Wait until every node reports exactly the expected peers."""
        wait_until(lambda: {node_id: list(self.status(node_id).alive_peers)
                            for node_id in NODE_IDS} == expected, timeout_s=15)

    def stop(self):
        for detector in self._detectors:
            detector.stop()
        for server in self._servers:
            server.stop(grace=None).wait()
        for channel in self._channels.values():
            channel.close()


@pytest.fixture
def cluster(monkeypatch):
    monkeypatch.setenv("HEARTBEAT_INTERVAL_MS", "50")
    monkeypatch.setenv("PING_TIMEOUT_MS", "40")
    monkeypatch.setenv("FAILURE_TIMEOUT_MS", "500")
    cluster = Cluster()
    yield cluster
    cluster.stop()


def test_blocked_peers_partitions_a_running_node_until_it_is_healed(cluster):
    cluster.set_fault("node1", blocked_peers=["node2", "node3"])
    # Only node1 was told, but the others cannot reach it either.
    cluster.wait_until_alive({"node1": [], "node2": ["node3"], "node3": ["node2"]})
    assert cluster.put("node1") == "OK"  # clients are never blocked

    cluster.set_fault("node1")
    cluster.wait_until_alive(EVERYONE)


@pytest.mark.parametrize("fault", [
    {"drop_rate": 1.0},
    {"delay_ms": 60},  # longer than a ping may take
], ids=["drop", "delay"])
def test_drop_and_delay_apply_to_the_outgoing_calls_of_a_running_node(cluster, fault):
    cluster.set_fault("node1", **fault)
    # The other nodes' own pings to node1 are not affected.
    cluster.wait_until_alive({**EVERYONE, "node1": []})

    cluster.set_fault("node1")
    cluster.wait_until_alive(EVERYONE)


def test_get_status_reports_the_state_of_a_running_node(cluster):
    before = cluster.status("node1")
    assert cluster.put("node1") == "OK"
    cluster.set_fault("node1", clock_offset_ms=5000)

    status = cluster.status("node1")
    assert (status.node_id, status.role, status.leader_id) == ("node1", "leader", "node1")
    assert status.commit_index == before.commit_index + 1
    assert status.digest != before.digest
    assert status.clock_offset_ms == 5000
    assert cluster.status("node2").clock_offset_ms == 0
