from threading import RLock

from common.interfaces import Consensus


class RaftNode(Consensus):

    def __init__(
        self,
        node_id,
        peers,
        clock,
        logger,
        storage,
        state_machine,
        failure_detector,
        fault_injector,
        heartbeat_ms,
        election_min_ms,
        election_max_ms
    ):
        # Node information
        self.node_id = node_id
        self.peers = peers

        # Shared components
        self.clock = clock
        self.logger = logger
        self.storage = storage
        self.state_machine = state_machine
        self.failure_detector = failure_detector
        self.fault_injector = fault_injector

        # Timing configuration
        self.heartbeat_ms = heartbeat_ms
        self.election_min_ms = election_min_ms
        self.election_max_ms = election_max_ms

        # Thread synchronization
        self.lock = RLock()

        # Load persistent Raft state
        self.term, self.voted_for, self.log = storage.load()

        # Volatile Raft state
        self.node_role = "follower"
        self.current_leader = None
        self.commit_idx = 0
        self.last_applied = 0

        self.running = False

    def start(self):
        raise NotImplementedError

    def stop(self):
        raise NotImplementedError

    def propose(self, command, timeout_s=2.0):
        raise NotImplementedError

    def is_leader(self):
        with self.lock:
            return self.node_role == "leader"

    def leader_id(self):
        with self.lock:
            return self.current_leader

    def current_term(self):
        with self.lock:
            return self.term

    def role(self):
        with self.lock:
            return self.node_role

    def commit_index(self):
        with self.lock:
            return self.commit_idx

    def last_log_index(self):
        with self.lock:
            return len(self.log)