from role1_time.clock import NodeClock
from role1_time.logger import NodeLogger


def test_logger_format(capsys):
    clock = NodeClock()
    logger = NodeLogger("node1", clock)

    logger.log("Server started", term=2, role="leader")

    captured = capsys.readouterr()

    assert "[node1]" in captured.out
    assert "[1]" in captured.out
    assert "[2]" in captured.out
    assert "[leader]" in captured.out
    assert "Server started" in captured.out


def test_logger_increments_lamport_clock(capsys):
    clock = NodeClock()
    logger = NodeLogger("node1", clock)

    logger.log("First message")
    logger.log("Second message")

    captured = capsys.readouterr()

    assert "[1]" in captured.out
    assert "[2]" in captured.out
    assert clock.current() == 2