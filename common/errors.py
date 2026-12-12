class NotLeader(Exception):
    """Raised when a non-leader node is asked to propose a command."""

    def __init__(self, leader_hint: str = ""):
        super().__init__(f"not leader, try {leader_hint or 'unknown'}")
        self.leader_hint = leader_hint


class ProposeTimeout(Exception):
    """Raised when a command was not committed in time."""