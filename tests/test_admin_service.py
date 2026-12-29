"""Tests for AdminServicer."""
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest
from fakes_role3 import (FakeClock, FakeConsensus, FakeFailureDetector, FakeLogger,
                         FakeStateMachine)

from role3_fault.admin_service import AdminServicer
from role3_fault.fault_injection import FaultInjector, Faults

CONFIG = kv_pb2.FaultConfig(
    blocked_peers=["node2", "node3"], delay_ms=50, drop_rate=0.25, clock_offset_ms=5000)


class FakeFaultInjector:
    """Remembers the configs it was given."""

    def __init__(self):
        self.configs = []

    def set_fault(self, config):
        self.configs.append(config)


def make_servicer(clock, fault_injector, consensus=None, alive=("node2", "node3")):
    return AdminServicer("node1", consensus or FakeConsensus(), clock,
                         FakeFailureDetector(alive), FakeStateMachine(), fault_injector)


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def injector(clock):
    return FaultInjector("node1", clock, FakeLogger())


@pytest.fixture
def stub(clock, injector):
    """Calls node1 over gRPC the way a fault script does: with a plain channel."""
    server = grpc.server(ThreadPoolExecutor(max_workers=4),
                         interceptors=injector.server_interceptors())
    kv_pb2_grpc.add_AdminServiceServicer_to_server(make_servicer(clock, injector), server)
    port = server.add_insecure_port("127.0.0.1:0")  # 0 = any free port
    server.start()
    with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
        yield kv_pb2_grpc.AdminServiceStub(channel)
    server.stop(grace=None).wait()


def test_set_fault_passes_the_config_to_the_fault_injector(clock):
    fault_injector = FakeFaultInjector()
    reply = make_servicer(clock, fault_injector).SetFault(CONFIG, context=None)
    assert reply == kv_pb2.Empty()
    assert fault_injector.configs == [CONFIG]


def test_set_fault_over_grpc_sets_and_heals_the_faults(stub, injector, clock):
    assert stub.SetFault(CONFIG, timeout=5) == kv_pb2.Empty()
    assert injector.faults() == Faults(frozenset({"node2", "node3"}), 50, 0.25)
    assert clock.offset_ms() == 5000

    stub.SetFault(kv_pb2.FaultConfig(), timeout=5)
    assert injector.faults() == Faults()
    assert clock.offset_ms() == 0


def test_an_impossible_config_is_answered_with_invalid_argument(stub, injector, clock):
    stub.SetFault(CONFIG, timeout=5)
    before = injector.faults()

    with pytest.raises(grpc.RpcError) as error:
        stub.SetFault(kv_pb2.FaultConfig(drop_rate=20), timeout=5)
    assert error.value.code() == grpc.StatusCode.INVALID_ARGUMENT
    assert error.value.details() == "drop_rate must be from 0 to 1, got 20.0"
    # The old faults stay in place.
    assert injector.faults() == before
    assert clock.offset_ms() == 5000


def test_get_status_over_grpc_fills_every_field(stub, clock):
    clock.update(41)  # the Lamport clock jumps to 42
    clock.set_offset_ms(-300)

    status = stub.GetStatus(kv_pb2.Empty(), timeout=5)
    assert status == kv_pb2.NodeStatus(
        node_id="node1", role="follower", term=4, leader_id="node3",
        commit_index=17, last_log_index=19, lamport=42, clock_offset_ms=-300,
        alive_peers=["node2", "node3"], digest="abc123")
    # A field added to the proto later must not be forgotten here. ListFields()
    # leaves out fields that still have their default value.
    assert len(status.ListFields()) == len(kv_pb2.NodeStatus.DESCRIPTOR.fields)
    assert clock.current() == 42  # asking for the status is not an event


def test_get_status_without_a_leader_and_alive_peers(clock, injector):
    """For example a node that is cut off from all others."""
    servicer = make_servicer(clock, injector, FakeConsensus(leader=None), alive=())
    status = servicer.GetStatus(kv_pb2.Empty(), context=None)
    assert status.leader_id == ""
    assert status.alive_peers == []


def test_get_status_shows_the_skew_from_set_fault(stub):
    stub.SetFault(CONFIG, timeout=5)
    assert stub.GetStatus(kv_pb2.Empty(), timeout=5).clock_offset_ms == 5000
