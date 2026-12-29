"""Tests for HeartbeatFailureDetector's background ping loop.

Most tests use a fake channel, so each test decides how a peer behaves. One test
uses real gRPC and real timeouts.
"""
import socket
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import grpc
import kv_pb2
import kv_pb2_grpc
import pytest
from fakes_role3 import FakeClock, RealtimeClock

from role3_fault.failure_detector import HeartbeatFailureDetector
from role3_fault.fault_injection import FaultInjector
from role3_fault.health_service import HealthServicer

PEERS = {"node2": "localhost:50052", "node3": "localhost:50053"}


class FakePeer:
    """Plays the channel to one peer, and remembers the pings sent to it."""

    def __init__(self):
        self.pings = []  # one (request, timeout) per ping
        self.reachable = True
        self.may_answer = threading.Event()  # clear it to make the peer hang
        self.may_answer.set()

    def unary_unary(self, method, **kwargs):
        """Called by the generated stub, once for each RPC of the service."""
        assert method == "/kv.HealthService/Ping"
        return self._ping

    def _ping(self, request, timeout=None):
        self.pings.append((request, timeout))
        self.may_answer.wait(10)
        if not self.reachable:
            raise grpc.RpcError()
        return kv_pb2.PingReply(node_id="peer", lamport_ts=100)


class FakeInjector:
    """Hands out FakePeers instead of real channels."""

    def __init__(self):
        self.peers = {peer_id: FakePeer() for peer_id in PEERS}

    def channel(self, peer_id, address):
        assert address == PEERS[peer_id]
        return self.peers[peer_id]


def wait_until(condition, timeout_s=5):
    """Wait for something another thread does. Fails if it never happens."""
    deadline = time.monotonic() + timeout_s
    while not condition():
        assert time.monotonic() < deadline, "waited too long"
        time.sleep(0.005)


@pytest.fixture
def clock():
    return FakeClock()


@pytest.fixture
def injector():
    return FakeInjector()


@pytest.fixture
def make_detector(clock, injector):
    """Creates detectors, and stops them when the test is over."""
    detectors = []

    def make(interval_ms=10, peers=PEERS):
        detector = HeartbeatFailureDetector(
            "node1", peers, clock, injector,
            interval_ms=interval_ms, timeout_ms=1000, ping_timeout_ms=150)
        detectors.append(detector)
        return detector

    yield make
    for peer in injector.peers.values():
        peer.may_answer.set()
    for detector in detectors:
        detector.stop()


def test_only_the_unreachable_peer_goes_down():
    """Real gRPC and real time: node2 answers, nobody listens for node3."""
    server = grpc.server(ThreadPoolExecutor(max_workers=4))
    kv_pb2_grpc.add_HealthServiceServicer_to_server(
        HealthServicer("node2", FakeClock()), server)
    port = server.add_insecure_port("127.0.0.1:0")  # 0 = any free port
    server.start()
    clock = RealtimeClock()
    # Bound but not listening: the port is taken, yet connecting to it fails.
    with socket.socket() as nobody:
        nobody.bind(("127.0.0.1", 0))
        detector = HeartbeatFailureDetector(
            "node1",
            {"node2": f"127.0.0.1:{port}", "node3": f"127.0.0.1:{nobody.getsockname()[1]}"},
            clock, FaultInjector("node1", clock),
            interval_ms=50, timeout_ms=500, ping_timeout_ms=40)
        detector.start()
        try:
            wait_until(lambda: not detector.is_alive("node3"))
            # The grace period is over, so only real replies can keep node2 up.
            # Wait for it: on a busy computer it may look DOWN for a moment.
            wait_until(lambda: detector.alive_peers() == ["node2"])
        finally:
            detector.stop()
            server.stop(grace=None).wait()


def test_ping_has_sender_deadline_and_lamport_time(make_detector, injector, clock):
    make_detector(interval_ms=60_000, peers={"node2": PEERS["node2"]}).start()
    # tick() gives 1 for the ping, then the reply's 100 moves the clock to 101.
    wait_until(lambda: clock.current() == 101)
    assert injector.peers["node2"].pings == [
        (kv_pb2.PingRequest(sender_id="node1", lamport_ts=1), 0.15)]


def test_peer_goes_down_and_comes_back(make_detector, injector, clock):
    node2 = injector.peers["node2"]
    node2.reachable = False
    detector = make_detector()
    detector.start()
    clock.advance(1001)
    wait_until(lambda: detector.alive_peers() == ["node3"])
    seen = len(node2.pings)
    wait_until(lambda: len(node2.pings) >= seen + 3)  # still pinged while DOWN
    assert not detector.is_alive("node2")

    node2.reachable = True
    wait_until(lambda: detector.is_alive("node2"))


def test_the_loop_records_each_change_once(make_detector, injector, clock):
    node2 = injector.peers["node2"]
    node2.reachable = False
    detector = make_detector()
    detector.start()

    def states():
        return [t.state for t in detector.transitions() if t.peer == "node2"]

    clock.advance(1001)
    wait_until(lambda: states() == ["DOWN"])
    seen = len(node2.pings)
    wait_until(lambda: len(node2.pings) >= seen + 5)  # several more rounds
    assert states() == ["DOWN"]

    node2.reachable = True
    wait_until(lambda: states() == ["DOWN", "UP"])
    seen = len(node2.pings)
    wait_until(lambda: len(node2.pings) >= seen + 5)
    assert states() == ["DOWN", "UP"]


def test_a_slow_start_up_is_not_recorded_as_down(make_detector, clock):
    detector = make_detector()
    clock.advance(1001)
    detector.start()
    detector.stop()
    assert detector.transitions() == []


def test_a_hanging_peer_gets_one_ping_and_does_not_delay_the_others(make_detector, injector):
    node2, node3 = injector.peers["node2"], injector.peers["node3"]
    node2.may_answer.clear()
    make_detector().start()
    wait_until(lambda: len(node3.pings) >= 5)
    assert len(node2.pings) == 1

    node2.may_answer.set()
    wait_until(lambda: len(node2.pings) >= 3)


def test_stop_returns_at_once_and_ends_the_pings(make_detector, injector):
    node2, node3 = injector.peers["node2"], injector.peers["node3"]
    node2.may_answer.clear()  # stop() must not wait for this ping
    detector = make_detector(interval_ms=60_000)  # nor for the next round
    detector.start()
    wait_until(lambda: node2.pings and node3.pings)

    before = time.monotonic()
    detector.stop()
    # Far less than the 10 s of the hanging ping, but enough for a busy computer.
    assert time.monotonic() - before < 5
    detector.stop()  # a second stop() is fine


def test_no_pings_after_stop(make_detector, injector):
    detector = make_detector()
    detector.start()
    wait_until(lambda: len(injector.peers["node2"].pings) >= 2)
    detector.stop()
    sent = {peer_id: len(peer.pings) for peer_id, peer in injector.peers.items()}
    time.sleep(0.2)  # twenty intervals
    for peer_id, peer in injector.peers.items():
        # One ping may have been on its way already when stop() was called.
        assert len(peer.pings) <= sent[peer_id] + 1


def test_stop_before_start_is_fine(make_detector):
    make_detector().stop()


def test_starting_twice_runs_one_loop(make_detector):
    def loops():
        return [t for t in threading.enumerate() if t.name == "failure-detector"]

    detector = make_detector()
    detector.start()
    detector.start()
    assert len(loops()) == 1
    detector.stop()
    assert loops() == []


def test_start_begins_a_new_grace_period(make_detector, injector, clock):
    for peer in injector.peers.values():
        peer.reachable = False
    detector = make_detector()
    clock.advance(1001)  # a slow start-up, for example a long log to load
    assert detector.alive_peers() == []
    detector.start()
    assert detector.alive_peers() == ["node2", "node3"]

    clock.advance(1001)
    detector.start()  # already running: must not hide that the peers are DOWN
    assert detector.alive_peers() == []


def test_can_be_started_again_after_stop(make_detector, injector):
    detector = make_detector()
    detector.start()
    detector.stop()
    sent = len(injector.peers["node2"].pings)
    detector.start()
    wait_until(lambda: len(injector.peers["node2"].pings) >= sent + 3)


def test_a_node_without_peers_can_start(make_detector):
    detector = make_detector(peers={})
    detector.start()
    assert detector.alive_peers() == []
    detector.stop()
