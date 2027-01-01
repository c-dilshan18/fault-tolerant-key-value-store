"""Tests for FaultInjector, using real gRPC calls to a server in this process."""
import random
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest
from fakes_role3 import FakeClock, FakeLogger

from role3_fault.fault_injection import FaultInjector, Faults, InjectedRpcError


class RecordingHealthServicer(kv_pb2_grpc.HealthServiceServicer):
    """Answers pings and remembers what arrived with each one."""

    def __init__(self):
        self.metadata = []  # one list of (key, value) pairs per ping

    def Ping(self, request, context):
        self.metadata.append([(key, value) for key, value in context.invocation_metadata()])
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


class FakeClientServicer(kv_pb2_grpc.ClientServiceServicer):
    def Execute(self, request, context):
        return kv_pb2.Reply(status="OK")


class FakeAdminServicer(kv_pb2_grpc.AdminServiceServicer):
    """Applies the config like the real one, so that tests can send "heal"."""

    def __init__(self, fault_injector):
        self._fault_injector = fault_injector

    def SetFault(self, request, context):
        self._fault_injector.set_fault(request)
        return kv_pb2.Empty()


@pytest.fixture
def node2_injector():
    """The FaultInjector of the node behind address."""
    return FaultInjector("node2", FakeClock())


@pytest.fixture
def address(health, node2_injector):
    """Address of a running server that plays node2, built like a real node:
    with the interceptors of its own FaultInjector."""
    server = grpc.server(
        ThreadPoolExecutor(max_workers=4),
        interceptors=node2_injector.server_interceptors(),
    )
    kv_pb2_grpc.add_HealthServiceServicer_to_server(health, server)
    kv_pb2_grpc.add_ClientServiceServicer_to_server(FakeClientServicer(), server)
    kv_pb2_grpc.add_AdminServiceServicer_to_server(FakeAdminServicer(node2_injector), server)
    port = server.add_insecure_port("127.0.0.1:0")  # 0 = any free port
    server.start()
    yield f"127.0.0.1:{port}"
    server.stop(grace=None).wait()


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def injector(clock):
    return FaultInjector("node1", clock)


class TimeoutRecorder(grpc.UnaryUnaryClientInterceptor):
    """Remembers the timeout of each call, then makes the call."""

    def __init__(self):
        self.timeouts = []

    def intercept_unary_unary(self, continuation, client_call_details, request):
        self.timeouts.append(client_call_details.timeout)
        return continuation(client_call_details, request)


@pytest.fixture
def sent_timeouts(monkeypatch):
    """The timeouts that FaultInjector passes on to gRPC. The server's
    context.time_remaining() is no use for this: it can be more than the timeout
    of the call, also on a plain gRPC channel."""
    recorder = TimeoutRecorder()
    plain_channel = grpc.insecure_channel
    monkeypatch.setattr(grpc, "insecure_channel", lambda *args, **kwargs:
                        grpc.intercept_channel(plain_channel(*args, **kwargs), recorder))
    return recorder.timeouts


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


def test_callers_metadata_and_timeout_are_kept(injector, health, address, sent_timeouts):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    stub.Ping(PING, timeout=5, metadata=(("x-test", "kept"),))
    assert ("x-test", "kept") in health.metadata[0]
    assert health.sender_ids() == [["node1"]]
    assert sent_timeouts == [5]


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


def test_a_different_address_for_a_known_peer_is_rejected(injector):
    channel = injector.channel("node2", "localhost:50052")
    with pytest.raises(ValueError, match="node2.*localhost:50052.*localhost:60000"):
        injector.channel("node2", "localhost:60000")
    # The first channel stays in use.
    assert injector.channel("node2", "localhost:50052") is channel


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


def test_server_with_interceptors_still_answers(injector, address):
    interceptors = injector.server_interceptors()
    assert len(interceptors) == 1
    assert isinstance(interceptors[0], grpc.ServerInterceptor)

    channel = injector.channel("node2", address)  # this server uses them
    assert kv_pb2_grpc.HealthServiceStub(channel).Ping(PING, timeout=5).node_id == "node2"

    # A service the server does not have still gives the normal gRPC error.
    with pytest.raises(grpc.RpcError) as error:
        kv_pb2_grpc.RaftServiceStub(channel).RequestVote(kv_pb2.VoteRequest(), timeout=5)
    assert error.value.code() == grpc.StatusCode.UNIMPLEMENTED


def test_set_fault_skews_the_clock_and_an_empty_config_heals_it(injector, clock):
    wall, monotonic = clock.now_ms(), clock.monotonic_ms()

    injector.set_fault(kv_pb2.FaultConfig(clock_offset_ms=5000))
    assert clock.offset_ms() == 5000
    assert clock.now_ms() == wall + 5000
    assert clock.monotonic_ms() == monotonic  # timeouts must not notice the skew

    injector.set_fault(kv_pb2.FaultConfig(clock_offset_ms=-300))
    assert clock.offset_ms() == -300  # replaced, not added

    injector.set_fault(kv_pb2.FaultConfig())
    assert clock.offset_ms() == 0


PARTITION = kv_pb2.FaultConfig(
    blocked_peers=["node3", "node2"], delay_ms=50, drop_rate=0.25, clock_offset_ms=5000)


def test_faults_are_stored_and_an_empty_config_heals_them(injector):
    assert injector.faults() == Faults()  # no faults at the start

    injector.set_fault(PARTITION)
    assert injector.faults() == Faults(frozenset({"node2", "node3"}), 50, 0.25)

    injector.set_fault(kv_pb2.FaultConfig())
    assert injector.faults() == Faults()


def test_a_new_config_replaces_the_old_one(injector, clock):
    injector.set_fault(PARTITION)
    injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node4"]))
    assert injector.faults() == Faults(blocked_peers=frozenset({"node4"}))
    assert clock.offset_ms() == 0


def test_changing_the_config_object_later_has_no_effect(injector):
    config = kv_pb2.FaultConfig(blocked_peers=["node2"])
    injector.set_fault(config)
    config.blocked_peers.append("node3")
    assert injector.faults().blocked_peers == {"node2"}


@pytest.mark.parametrize("bad_values, field", [
    ({"delay_ms": -1}, "delay_ms"),
    ({"drop_rate": -0.1}, "drop_rate"),
    ({"drop_rate": 20}, "drop_rate"),  # meant as a percentage
    ({"drop_rate": float("nan")}, "drop_rate"),
])
def test_an_impossible_config_is_rejected_and_changes_nothing(clock, bad_values, field):
    logger = FakeLogger()
    injector = FaultInjector("node1", clock, logger)
    injector.set_fault(PARTITION)
    before = injector.faults()
    logger.messages.clear()

    with pytest.raises(ValueError, match=field):
        injector.set_fault(kv_pb2.FaultConfig(clock_offset_ms=1, **bad_values))
    assert injector.faults() == before
    assert clock.offset_ms() == 5000
    assert logger.messages == []


@pytest.mark.parametrize("drop_rate", [0, 1])
def test_drop_rate_limits_are_allowed(injector, drop_rate):
    injector.set_fault(kv_pb2.FaultConfig(drop_rate=drop_rate))
    assert injector.faults().drop_rate == drop_rate


def test_each_change_is_logged_once(clock):
    logger = FakeLogger()
    injector = FaultInjector("node1", clock, logger)
    injector.set_fault(PARTITION)
    injector.set_fault(kv_pb2.FaultConfig(clock_offset_ms=-300))  # only skew
    injector.set_fault(kv_pb2.FaultConfig())
    assert logger.messages == [
        "faults set: blocked=node2,node3 delay=50 ms drop=0.25 skew=5000 ms",
        "faults set: blocked=none delay=0 ms drop=0.0 skew=-300 ms",
        "faults cleared",
    ]


def test_without_a_logger_changes_are_printed(injector, capsys):
    injector.set_fault(kv_pb2.FaultConfig())
    assert capsys.readouterr().out == "faults cleared\n"


def test_threads_never_see_a_mix_of_two_configs():
    """Every value of config number i is made from i, so a mix would show."""
    def config(i):
        return kv_pb2.FaultConfig(blocked_peers=[f"node{i}"], delay_ms=i, drop_rate=i / 100)

    def expected(i):
        return Faults(frozenset({f"node{i}"}), i, i / 100)

    injector = FaultInjector("node1", FakeClock(), FakeLogger())
    injector.set_fault(config(1))
    with ThreadPoolExecutor(max_workers=8) as pool:
        changes = [pool.submit(injector.set_fault, config(i)) for i in range(1, 101)]
        while not all(change.done() for change in changes):
            seen = injector.faults()
            assert seen == expected(seen.delay_ms)
    for change in changes:
        change.result()  # raises if set_fault() failed


def test_faults_and_clock_offset_come_from_the_same_config():
    """The first set_fault() is held up inside the clock while a second one
    starts. The second must wait, or the first would overwrite its offset."""
    first_is_in, second_is_done = threading.Event(), threading.Event()

    class HoldingClock(FakeClock):
        def set_offset_ms(self, offset_ms):
            if offset_ms == 1:
                first_is_in.set()
                second_is_done.wait(0.3)  # runs out when the lock works
            super().set_offset_ms(offset_ms)
            if offset_ms == 2:
                second_is_done.set()

    clock = HoldingClock()
    injector = FaultInjector("node1", clock, FakeLogger())
    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(injector.set_fault, kv_pb2.FaultConfig(delay_ms=1, clock_offset_ms=1))
        assert first_is_in.wait(5)
        second = pool.submit(injector.set_fault, kv_pb2.FaultConfig(delay_ms=2, clock_offset_ms=2))
        first.result()
        second.result()
    assert (injector.faults().delay_ms, clock.offset_ms()) == (2, 2)


def test_blocked_call_fails_and_never_reaches_the_peer(injector, health, address):
    # The channel exists before the fault, as in a running node.
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node2"]))
    with pytest.raises(grpc.RpcError) as error:
        stub.Ping(PING, timeout=5)
    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
    assert error.value.details() == "fault injection: node2 is blocked"
    assert health.metadata == []

    injector.set_fault(kv_pb2.FaultConfig())
    assert stub.Ping(PING, timeout=5).node_id == "node2"


def test_only_the_blocked_peer_is_cut_off(injector, address):
    # The same server plays both peers. Only the peer id counts for blocking.
    node2 = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    node3 = kv_pb2_grpc.HealthServiceStub(injector.channel("node3", address))
    injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node3"]))
    node2.Ping(PING, timeout=5)
    with pytest.raises(InjectedRpcError):
        node3.Ping(PING, timeout=5)


def test_blocked_future_call_raises_from_result(injector, health, address):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node2"]))
    call = stub.Ping.future(PING, timeout=5)  # does not raise yet
    with pytest.raises(grpc.RpcError) as error:
        call.result()
    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
    assert health.metadata == []


def count_dropped(stub, calls):
    dropped = 0
    for _ in range(calls):
        try:
            stub.Ping(PING, timeout=5)
        except InjectedRpcError as error:
            assert error.code() == grpc.StatusCode.UNAVAILABLE
            dropped += 1
    return dropped


@pytest.mark.parametrize("drop_rate, expected", [(0, 0), (1, 20)])
def test_drop_rate_0_drops_nothing_and_1_drops_all(injector, health, address, drop_rate, expected):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    injector.set_fault(kv_pb2.FaultConfig(drop_rate=drop_rate))
    assert count_dropped(stub, 20) == expected
    assert len(health.metadata) == 20 - expected


def test_drop_rate_between_0_and_1_drops_some_calls(clock, health, address):
    injector = FaultInjector("node1", clock, rng=random.Random(1))
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    injector.set_fault(kv_pb2.FaultConfig(drop_rate=0.3))
    same_numbers = random.Random(1)
    expected = sum(same_numbers.random() < 0.3 for _ in range(50))
    assert 0 < expected < 50
    assert count_dropped(stub, 50) == expected
    assert len(health.metadata) == 50 - expected


@pytest.mark.parametrize("timeout, expected", [(5, 4.8), (None, None)])
def test_delay_adds_its_time_to_the_call(injector, address, sent_timeouts, timeout, expected):
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    injector.set_fault(kv_pb2.FaultConfig(delay_ms=200))
    before = time.perf_counter()
    assert stub.Ping(PING, timeout=timeout).node_id == "node2"
    assert time.perf_counter() - before >= 0.19  # sleep() may be slightly early
    # The delay was taken from the caller's deadline.
    assert sent_timeouts == [pytest.approx(expected)]


def test_delay_longer_than_the_timeout_ends_at_the_deadline(injector, health, address):
    """Otherwise the failure detector's pings would survive any delay."""
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    injector.set_fault(kv_pb2.FaultConfig(delay_ms=60_000))
    before = time.perf_counter()
    with pytest.raises(grpc.RpcError) as error:
        stub.Ping(PING, timeout=0.1)
    assert 0.09 <= time.perf_counter() - before < 5
    assert error.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED
    assert health.metadata == []


def test_incoming_call_from_a_blocked_peer_is_rejected(
        injector, node2_injector, health, address):
    """Only node2 has the fault, so node1 does send the call."""
    channel = injector.channel("node2", address)
    stub = kv_pb2_grpc.HealthServiceStub(channel)
    node2_injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node1"]))
    with pytest.raises(grpc.RpcError) as error:
        stub.Ping(PING, timeout=5)
    assert error.value.code() == grpc.StatusCode.UNAVAILABLE
    assert error.value.details() == "fault injection: node2 blocks node1"
    assert health.metadata == []  # the servicer never saw the ping

    # Raft calls are rejected too, before gRPC looks for their handler.
    with pytest.raises(grpc.RpcError) as error:
        kv_pb2_grpc.RaftServiceStub(channel).AppendEntries(kv_pb2.AppendRequest(), timeout=5)
    assert error.value.code() == grpc.StatusCode.UNAVAILABLE

    node2_injector.set_fault(kv_pb2.FaultConfig())
    assert stub.Ping(PING, timeout=5).node_id == "node2"


def test_incoming_calls_from_other_peers_still_work(injector, node2_injector, address):
    node2_injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node3"]))
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    assert stub.Ping(PING, timeout=5).node_id == "node2"


def test_incoming_call_without_the_header_passes(node2_injector, health, address):
    node2_injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node1"]))
    with grpc.insecure_channel(address) as channel:  # not made by a FaultInjector
        kv_pb2_grpc.HealthServiceStub(channel).Ping(PING, timeout=5)
    assert health.sender_ids() == [[]]


def test_client_and_admin_calls_are_never_blocked(injector, node2_injector, address):
    """Even with the header of a blocked peer. Otherwise nobody could heal it."""
    node2_injector.set_fault(kv_pb2.FaultConfig(blocked_peers=["node1"]))
    channel = injector.channel("node2", address)
    reply = kv_pb2_grpc.ClientServiceStub(channel).Execute(kv_pb2.Command(), timeout=5)
    assert reply.status == "OK"

    kv_pb2_grpc.AdminServiceStub(channel).SetFault(kv_pb2.FaultConfig(), timeout=5)
    assert node2_injector.faults() == Faults()
    kv_pb2_grpc.HealthServiceStub(channel).Ping(PING, timeout=5)


def test_drop_and_delay_are_not_applied_to_incoming_calls(injector, node2_injector, address):
    node2_injector.set_fault(kv_pb2.FaultConfig(drop_rate=1, delay_ms=60_000))
    stub = kv_pb2_grpc.HealthServiceStub(injector.channel("node2", address))
    assert stub.Ping(PING, timeout=5).node_id == "node2"


def test_fake_clock_moves_only_by_hand_and_counts_lamport_time(clock):
    wall = clock.now_ms()
    assert clock.monotonic_ms() == 0
    clock.advance(250)
    assert (clock.now_ms(), clock.monotonic_ms()) == (wall + 250, 250)

    assert clock.tick() == 1
    assert clock.update(10) == 11  # the received value is ahead
    assert clock.update(3) == 12  # the local value is ahead
    assert clock.current() == 12
