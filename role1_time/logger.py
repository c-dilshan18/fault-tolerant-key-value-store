class NodeLogger:
    """Creates consistently formatted log messages for a node."""

    def __init__(self, node_id, clock):
        self.node_id = node_id
        self.clock = clock

    def log(self, message, term=0, role="-"):
        wall_time = self.clock.now_ms()
        lamport = self.clock.tick()

        log_message = (
            f"[{wall_time}]"
            f"[{self.node_id}]"
            f"[{lamport}]"
            f"[{term}]"
            f"[{role}] "
            f"{message}"
        )

        print(log_message)