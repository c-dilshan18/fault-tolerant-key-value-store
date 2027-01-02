from threading import RLock

import kv_pb2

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

        # Counts how often the election timer was reset. The real timer
        # arrives in the next task; until then the tests read this counter.
        self.election_resets = 0

    def start(self):
        raise NotImplementedError

    def stop(self):
        raise NotImplementedError

    def propose(self, command, timeout_s=2.0):
        raise NotImplementedError

    # ------------------------------------------------------------------
    # Small helpers. Log indexes are 1-based: entry i is self.log[i - 1].
    # Call them with self.lock held.
    # ------------------------------------------------------------------

    def _last_log_index(self):
        return len(self.log)

    def _term_at(self, index):
        """Term of the log entry at `index`. Index 0 means 'no entry': term 0."""
        if index == 0:
            return 0
        return self.log[index - 1].term

    def _last_log_term(self):
        return self._term_at(self._last_log_index())

    def _become_follower(self, term, leader=None):
        """Step down. A higher term is saved BEFORE we answer anyone, and it
        clears our vote (we have not voted yet in the new term)."""
        if term > self.term:
            self.term = term
            self.voted_for = None
            self.storage.save_term_and_vote(self.term, None)
        self.node_role = "follower"
        self.current_leader = leader

    def _reset_election_timer(self):
        self.election_resets += 1

    def _log(self, message):
        if self.logger is not None:
            self.logger.log(message, term=self.term, role=self.node_role)

    # ------------------------------------------------------------------
    # RequestVote: a candidate asks for our vote.
    # ------------------------------------------------------------------

    def handle_request_vote(self, request):
        self.clock.update(request.lamport_ts)
        with self.lock:
            if request.term < self.term:
                return self._vote_reply(False)

            if request.term > self.term:
                self._become_follower(request.term)

            # The candidate's log must be at least as up to date as ours:
            # a later last term wins; with equal terms the longer log wins.
            candidate_log_ok = (
                request.last_log_term > self._last_log_term()
                or (request.last_log_term == self._last_log_term()
                    and request.last_log_index >= self._last_log_index())
            )
            can_vote = self.voted_for in (None, request.candidate_id)

            if can_vote and candidate_log_ok:
                self.voted_for = request.candidate_id
                # Save the vote BEFORE replying, or a crash could let us
                # vote twice in one term.
                self.storage.save_term_and_vote(self.term, self.voted_for)
                self._reset_election_timer()
                self._log("voted for %s" % request.candidate_id)
                return self._vote_reply(True)

            return self._vote_reply(False)

    def _vote_reply(self, granted):
        return kv_pb2.VoteReply(
            term=self.term,
            vote_granted=granted,
            lamport_ts=self.clock.tick(),
        )

    # ------------------------------------------------------------------
    # AppendEntries: the leader sends entries (or an empty heartbeat).
    # ------------------------------------------------------------------

    def handle_append_entries(self, request):
        self.clock.update(request.lamport_ts)
        with self.lock:
            if request.term < self.term:
                return self._append_reply(False, 0)

            # A valid leader exists for this term: follow it (this also
            # makes a candidate in the same term give up).
            self._become_follower(request.term, leader=request.leader_id)
            self._reset_election_timer()

            entries = list(request.entries)

            # Reject malformed batches before touching the log.
            for offset, entry in enumerate(entries):
                if entry.index != request.prev_log_index + 1 + offset:
                    return self._append_reply(False, self._last_log_index())

            # Consistency check: we must hold the entry just before the new ones.
            if request.prev_log_index > self._last_log_index():
                return self._append_reply(False, self._last_log_index())
            if self._term_at(request.prev_log_index) != request.prev_log_term:
                return self._append_reply(False, request.prev_log_index - 1)

            self._merge_entries(entries)

            last_new = request.prev_log_index + len(entries)
            if request.leader_commit > self.commit_idx:
                self.commit_idx = min(request.leader_commit, last_new)

            return self._append_reply(True, last_new)

    def _merge_entries(self, entries):
        """Add the leader's entries to our log.
        - Entries we already have (same index and term) are skipped: a delayed
          duplicate message must not delete anything.
        - On a conflict (same index, different term) we drop that entry and
          everything after it, then take the leader's version.
        """
        to_append = []
        for entry in entries:
            if entry.index <= len(self.log):
                if self.log[entry.index - 1].term == entry.term:
                    continue
                self._log("conflict at index %d: truncating" % entry.index)
                self.storage.truncate_from(entry.index)
                del self.log[entry.index - 1:]
            copy = kv_pb2.LogEntry()
            copy.CopyFrom(entry)
            to_append.append(copy)

        if to_append:
            self.storage.append_entries(to_append)
            self.log.extend(to_append)

    def _append_reply(self, success, match_index):
        return kv_pb2.AppendReply(
            term=self.term,
            success=success,
            match_index=match_index,
            lamport_ts=self.clock.tick(),
        )

    # ------------------------------------------------------------------
    # Read-only views used by the admin status and the client service.
    # ------------------------------------------------------------------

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
