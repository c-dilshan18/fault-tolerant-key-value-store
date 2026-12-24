"""Tests for FaultInjector, using real gRPC calls to a server in this process."""
import socket
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest

from role3_fault.fault_injection import FaultInjector


class RecordingHealthServicer(kv_pb2_grpc.HealthServiceServicer):
    """Answers pings and remembers what arrived with each one."""

    def __init__(self):
        self.metadata = []  # one list of (key, value) pairs per ping
        self.time_remaining = []  # seconds left until the caller's deadline

    def Ping(self, request, context):
        self.metadata.append([(key, value) for key, value in context.invocation_metadata()])
        self.time_remaining.append(context.time_remaining())
        return kv_pb2.PingReply(node_id="node2", lamport_ts=request.lamport_ts + 1)

    def sender_ids(self):
        """The x-node-id values of each ping."""
        return [
            [value for key, value in metadata if key == "x-node-id"]
            for metadata in self.metadata
        ]


@pytest.fixture
def health():
    return RecordingHealthServicer()


@pytest.fixture
def address(health):
    """Address of a running server that plays node2."""
    server = grpc.server(ThreadPoolExecutor(max_workers=4))
    kv_pb2_grpc.add_HealthServiceServicer_to_server(health, server)
    port = server.add_insecure_port("127.0.0.1:0")  # 0 = any free port
    server.start()
    yield f"127.0.0.1:{port}"
    server.stop(grace=None).wait()


@pytest.fixture
def injector():
    return FaultInjector("node1", clock=None)  # channel() does not use the clock


PING = kv_pb2.PingRequest(sender_id="node1", lamport_ts=7)


def test_call_carries_the_senders_node_id(injector, health, address):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    reply = stub.Ping(PING, timeout=5)
    assert reply == kv_pb2.PingReply(node_id="node2", lamport_ts=8)
    assert health.sender_ids() == [["node1"]]


def test_future_call_carries_the_node_id(injector, health, address):
    """Raft may call all peers at once with .future() instead of waiting."""
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    reply = stub.Ping.future(PING, timeout=5).result()
    assert reply.node_id == "node2"
    assert health.sender_ids() == [["node1"]]


def test_callers_metadata_and_timeout_are_kept(injector, health, address):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    stub.Ping(PING, timeout=5, metadata=(("x-test", "kept"),))
    assert ("x-test", "kept") in health.metadata[0]
    assert health.sender_ids() == [["node1"]]
    assert 0 < health.time_remaining[0] <= 5


def test_node_id_is_sent_once_on_every_call(injector, health, address):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    for _ in range(3):
        stub.Ping(PING, timeout=5)
    assert health.sender_ids() == [["node1"]] * 3


def test_one_channel_per_peer(injector):
    # No server needed: gRPC only connects when the first call is made.
    channel = injector.channel("node2", "localhost:50052")
    assert injector.channel("node2", "localhost:50052") is channel
    assert injector.channel("node3", "localhost:50053") is not channel


def test_threads_get_the_same_channel(injector):
    with ThreadPoolExecutor(max_workers=8) as pool:
        channels = list(pool.map(
            lambda _: injector.channel("node2", "localhost:50052"), range(50)))
    assert all(channel is channels[0] for channel in channels)


def test_keeps_retrying_a_dead_peer_about_every_second(injector):
    """A listener that hangs up plays the dead peer, so every accept() is one
    attempt to connect. With gRPC's default settings the fifth attempt comes
    more than 3 seconds after the fourth, and accept() times out."""
    with socket.create_server(("127.0.0.1", 0)) as listener:
        listener.settimeout(2.5)
        address = f"127.0.0.1:{listener.getsockname()[1]}"
        stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
        # wait_for_ready keeps this one call waiting while gRPC reconnects.
        call = stub.Ping.future(PING, timeout=30, wait_for_ready=True)
        for _ in range(5):
            connection, _ = listener.accept()
            connection.close()
        call.cancel()
