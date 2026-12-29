import time

from common.interfaces import Clock


class NodeClock(Clock):
    """Provides wall-clock, monotonic and Lamport clock functionality."""

    def __init__(self):
        self._offset_ms = 0
        self._lamport = 0

    def now_ms(self) -> int:
        """Return wall-clock time in milliseconds, including injected offset."""
        return int(time.time() * 1000) + self._offset_ms

    def monotonic_ms(self) -> int:
        """Return monotonic time in milliseconds."""
        return int(time.monotonic() * 1000)

    def set_offset_ms(self, offset_ms: int) -> None:
        """Set the injected clock offset."""
        self._offset_ms = offset_ms

    def offset_ms(self) -> int:
        """Return the current injected clock offset."""
        return self._offset_ms

    def tick(self) -> int:
        """Increment and return the Lamport clock."""
        self._lamport += 1
        return self._lamport

    def update(self, received: int) -> int:
        """Update Lamport clock after receiving a message."""
        self._lamport = max(self._lamport, received) + 1
        return self._lamport

    def current(self) -> int:
        """Return current Lamport clock without changing it."""
        return self._lamport