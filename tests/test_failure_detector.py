"""Tests for HeartbeatFailureDetector's peer table. FakeClock moves the time, so
nothing here sleeps or uses the network."""
import pytest
from fakes_role3 import FakeClock

from role3_fault.failure_detector import HeartbeatFailureDetector
from role3_fault.fault_injection import FaultInjector

TIMEOUT_MS = 1000

# Not in sorted order, to show that alive_peers() sorts.
PEERS = {
    "node3": "localhost:50053",
    "node2": "localhost:50052",
    "node4": "localhost:50054",
}


@pytest.fixture
def clock():
    # Real monotonic time does not start at 0 either.
    return FakeClock(monotonic_ms=5_000_000)


@pytest.fixture
def detector(clock):
    return HeartbeatFailureDetector(
        "node1", PEERS, clock, FaultInjector("node1", clock),
        interval_ms=200, timeout_ms=TIMEOUT_MS, ping_timeout_ms=150)


def test_every_peer_is_alive_at_the_start(detector):
    assert all(detector.is_alive(peer_id) for peer_id in PEERS)
    assert detector.alive_peers() == ["node2", "node3", "node4"]


def test_peer_is_down_only_after_the_timeout_has_passed(detector, clock):
    clock.advance(TIMEOUT_MS)
    assert detector.is_alive("node2")  # silent for exactly the timeout
    assert detector.alive_peers() == ["node2", "node3", "node4"]

    clock.advance(1)
    assert not detector.is_alive("node2")
    assert detector.alive_peers() == []


def test_a_reply_brings_only_that_peer_back(detector, clock):
    clock.advance(TIMEOUT_MS + 1)
    detector._record_reply("node3")
    assert detector.is_alive("node3")
    assert not detector.is_alive("node2")
    assert detector.alive_peers() == ["node3"]


def test_each_reply_restarts_the_timeout(detector, clock):
    for _ in range(5):
        clock.advance(TIMEOUT_MS - 1)
        detector._record_reply("node2")
    assert detector.alive_peers() == ["node2"]  # the others never answered

    clock.advance(TIMEOUT_MS)
    assert detector.is_alive("node2")
    clock.advance(1)
    assert not detector.is_alive("node2")


def test_unknown_peers_and_the_node_itself_are_not_alive(detector):
    assert not detector.is_alive("node9")
    assert not detector.is_alive("node1")


@pytest.mark.parametrize("offset_ms", [3_600_000, -3_600_000])
def test_clock_skew_does_not_change_who_is_alive(detector, clock, offset_ms):
    clock.set_offset_ms(offset_ms)
    assert detector.alive_peers() == ["node2", "node3", "node4"]

    clock.advance(TIMEOUT_MS + 1)
    assert detector.alive_peers() == []
