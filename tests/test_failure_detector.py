"""Tests for HeartbeatFailureDetector's peer table and its DOWN and UP records.
FakeClock moves the time, so nothing here sleeps or uses the network."""
import threading

import pytest
from fakes_role3 import FakeClock, FakeLogger, wait_until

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
def logger():
    return FakeLogger()


@pytest.fixture
def detector(clock, logger):
    return HeartbeatFailureDetector(
        "node1", PEERS, clock, FaultInjector("node1", clock),
        interval_ms=200, timeout_ms=TIMEOUT_MS, ping_timeout_ms=150, logger=logger)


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


def test_nothing_is_recorded_while_all_peers_answer(detector, clock, logger):
    for _ in range(5):
        clock.advance(TIMEOUT_MS)
        for peer_id in PEERS:
            detector._record_reply(peer_id)
        detector._record_silent_peers()
    assert detector.transitions() == []
    assert logger.messages == []


def test_down_and_up_are_recorded_exactly_once(detector, clock, logger):
    clock.set_offset_ms(5000)  # shows which of the two times is the skewed one
    start_ms, start_wall_ms = clock.monotonic_ms(), clock.now_ms()
    clock.advance(500)
    detector._record_reply("node2")
    detector._record_reply("node4")
    clock.advance(512)  # node3 is now silent for 1012 ms, the others for 512
    for _ in range(3):
        detector._record_silent_peers()
    down = ("node3", "DOWN", start_ms + 1012, start_wall_ms + 1012)
    assert detector.transitions() == [down]

    clock.advance(100)
    for _ in range(3):
        detector._record_reply("node3")
        detector._record_silent_peers()
    up = ("node3", "UP", start_ms + 1112, start_wall_ms + 1112)
    assert detector.transitions() == [down, up]
    assert logger.messages == ["peer node3 DOWN (silent 1012 ms)", "peer node3 UP (rejoined)"]


def test_a_peer_can_go_down_again(detector, clock):
    for _ in range(2):
        clock.advance(TIMEOUT_MS + 1)
        detector._record_silent_peers()
        detector._record_reply("node2")
    states = [t.state for t in detector.transitions() if t.peer == "node2"]
    assert states == ["DOWN", "UP", "DOWN", "UP"]


def test_a_late_reply_records_the_silence_that_was_not_noticed_yet(detector, clock, logger):
    clock.advance(TIMEOUT_MS + 1)
    assert not detector.is_alive("node2")
    detector._record_reply("node2")  # before the ping loop checked again
    assert [(t.peer, t.state) for t in detector.transitions()] == [
        ("node2", "DOWN"), ("node2", "UP")]
    assert logger.messages == ["peer node2 DOWN (silent 1001 ms)", "peer node2 UP (rejoined)"]


def test_transitions_returns_a_copy(detector, clock):
    clock.advance(TIMEOUT_MS + 1)
    detector._record_silent_peers()
    detector.transitions().clear()
    assert [t.peer for t in detector.transitions()] == ["node2", "node3", "node4"]


def test_logging_does_not_hold_the_lock(detector, clock, logger):
    """A slow logger must not block Raft, which calls alive_peers()."""
    lock_was_held = []
    logger.log = lambda message: lock_was_held.append(detector._lock.locked())
    clock.advance(TIMEOUT_MS + 1)
    detector._record_silent_peers()
    detector._record_reply("node2")
    assert lock_was_held == [False] * 4  # three DOWN, one UP


def test_changes_are_logged_in_the_order_they_happened(detector, clock, logger):
    """A reply that arrives while a DOWN is still being logged must not get its
    UP into the log first."""
    writing, may_write = threading.Event(), threading.Event()
    write = logger.log

    def slow_log(message):
        if not writing.is_set():  # only the first message is slow
            writing.set()
            may_write.wait(10)
        write(message)

    logger.log = slow_log
    clock.advance(TIMEOUT_MS + 1)
    silence = threading.Thread(target=detector._record_silent_peers)
    silence.start()
    assert writing.wait(10)  # the DOWN of node2 is recorded, but not logged yet
    reply = threading.Thread(target=detector._record_reply, args=("node2",))
    reply.start()
    # The UP is recorded without waiting for the slow logger.
    wait_until(lambda: detector.transitions()[-1].state == "UP")
    reply.join(0.2)  # enough time to log the UP too early, if that were possible
    may_write.set()
    silence.join(10)
    reply.join(10)

    recorded = [f"peer {t.peer} {t.state}" for t in detector.transitions()]
    assert recorded == ["peer node2 DOWN", "peer node3 DOWN", "peer node4 DOWN",
                        "peer node2 UP"]
    assert [message.split(" (")[0] for message in logger.messages] == recorded


def test_without_a_logger_changes_are_printed(clock, capsys):
    detector = HeartbeatFailureDetector(
        "node1", {"node2": "localhost:50052"}, clock, FaultInjector("node1", clock),
        interval_ms=200, timeout_ms=TIMEOUT_MS, ping_timeout_ms=150)
    clock.advance(TIMEOUT_MS + 1)
    detector._record_silent_peers()
    assert capsys.readouterr().out == "peer node2 DOWN (silent 1001 ms)\n"
