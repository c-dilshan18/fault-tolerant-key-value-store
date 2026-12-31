"""Tests for the RequestVote and AppendEntries handlers (no threads, no network)."""
from unittest.mock import Mock, patch

import kv_pb2

from node.fakes import FakeClock
from role2_consensus.raft import RaftNode
from role3_fault.storage import FileStorage

PEERS = {
    "node2": "node2:50052",
    "node3": "node3:50053",
    "node4": "node4:50054",
    "node5": "node5:50055",
}


def entry(index, term):
    command = kv_pb2.Command(op="PUT", key="k%d" % index, value="v", request_id="r%d" % index)
    return kv_pb2.LogEntry(term=term, index=index, command=command)


def make_node(data_dir, terms=(), term=0, voted_for=None):
    """A node whose saved log has one entry per item in `terms` (the term of each)."""
    storage = FileStorage(str(data_dir))
    if term or voted_for:
        storage.save_term_and_vote(term, voted_for)
    if terms:
        storage.append_entries([entry(i + 1, t) for i, t in enumerate(terms)])
    return RaftNode(
        node_id="node1", peers=PEERS, clock=FakeClock(), logger=Mock(),
        storage=storage, state_machine=Mock(), failure_detector=None,
        fault_injector=None, heartbeat_ms=100, election_min_ms=1500, election_max_ms=3000,
    )


def vote_request(term, candidate="node2", last_index=0, last_term=0, lamport=0):
    return kv_pb2.VoteRequest(term=term, candidate_id=candidate, last_log_index=last_index,
                              last_log_term=last_term, lamport_ts=lamport)


def append_request(term, prev_index=0, prev_term=0, entries=(), commit=0, leader="node2", lamport=0):
    return kv_pb2.AppendRequest(term=term, leader_id=leader, prev_log_index=prev_index,
                                prev_log_term=prev_term, entries=list(entries),
                                leader_commit=commit, lamport_ts=lamport)


# ---------------------------------------------------------------- RequestVote

def test_fresh_node_grants_vote(tmp_path):
    node = make_node(tmp_path)
    reply = node.handle_request_vote(vote_request(term=1))
    assert reply.vote_granted is True
    assert reply.term == 1
    assert node.voted_for == "node2"


def test_second_candidate_in_same_term_is_refused(tmp_path):
    node = make_node(tmp_path)
    node.handle_request_vote(vote_request(term=1, candidate="node2"))
    reply = node.handle_request_vote(vote_request(term=1, candidate="node3"))
    assert reply.vote_granted is False
    assert node.voted_for == "node2"


def test_same_candidate_asking_again_is_granted(tmp_path):
    node = make_node(tmp_path)
    node.handle_request_vote(vote_request(term=1, candidate="node2"))
    reply = node.handle_request_vote(vote_request(term=1, candidate="node2"))
    assert reply.vote_granted is True


def test_stale_term_is_refused_and_reply_shows_our_term(tmp_path):
    node = make_node(tmp_path, term=5)
    reply = node.handle_request_vote(vote_request(term=3))
    assert reply.vote_granted is False
    assert reply.term == 5


def test_higher_term_makes_node_step_down_and_clears_vote(tmp_path):
    node = make_node(tmp_path, term=2, voted_for="node3")
    node.node_role = "leader"
    reply = node.handle_request_vote(vote_request(term=4, candidate="node2"))
    assert node.current_term() == 4
    assert node.role() == "follower"
    assert reply.vote_granted is True   # vote from term 2 does not count in term 4


def test_candidate_with_older_last_term_is_refused(tmp_path):
    node = make_node(tmp_path, terms=[1, 2])           # our last entry: term 2
    reply = node.handle_request_vote(vote_request(term=3, last_index=5, last_term=1))
    assert reply.vote_granted is False                 # longer log but older term


def test_candidate_with_shorter_log_same_term_is_refused(tmp_path):
    node = make_node(tmp_path, terms=[1, 1, 1])
    reply = node.handle_request_vote(vote_request(term=2, last_index=2, last_term=1))
    assert reply.vote_granted is False


def test_candidate_with_newer_or_equal_log_is_granted(tmp_path):
    node = make_node(tmp_path, terms=[1, 1])
    assert node.handle_request_vote(vote_request(term=2, candidate="node2", last_index=2, last_term=1)).vote_granted
    node2 = make_node(tmp_path / "other", terms=[1, 1])
    assert node2.handle_request_vote(vote_request(term=2, candidate="node3", last_index=1, last_term=2)).vote_granted


def test_vote_survives_a_restart(tmp_path):
    node = make_node(tmp_path)
    node.handle_request_vote(vote_request(term=3, candidate="node4"))
    restarted = make_node(tmp_path)                    # new object, same data directory
    assert restarted.current_term() == 3
    assert restarted.voted_for == "node4"
    assert restarted.handle_request_vote(vote_request(term=3, candidate="node5")).vote_granted is False


def test_granting_a_vote_resets_the_election_timer(tmp_path):
    node = make_node(tmp_path)
    node.handle_request_vote(vote_request(term=1))
    assert node.election_resets == 1


def test_vote_reply_carries_a_larger_lamport_value(tmp_path):
    node = make_node(tmp_path)
    reply = node.handle_request_vote(vote_request(term=1, lamport=40))
    assert reply.lamport_ts > 40


# -------------------------------------------------------------- AppendEntries

def test_stale_append_is_refused(tmp_path):
    node = make_node(tmp_path, term=5)
    reply = node.handle_append_entries(append_request(term=3, entries=[entry(1, 3)]))
    assert reply.success is False
    assert reply.term == 5
    assert node.last_log_index() == 0


def test_append_with_missing_previous_entry_is_refused_with_a_hint(tmp_path):
    node = make_node(tmp_path, terms=[1, 1])
    reply = node.handle_append_entries(append_request(term=1, prev_index=5, prev_term=1, entries=[entry(6, 1)]))
    assert reply.success is False
    assert reply.match_index == 2


def test_append_with_wrong_previous_term_is_refused(tmp_path):
    node = make_node(tmp_path, terms=[1, 1, 1])
    reply = node.handle_append_entries(append_request(term=2, prev_index=3, prev_term=2, entries=[entry(4, 2)]))
    assert reply.success is False
    assert reply.match_index == 2
    assert node.last_log_index() == 3


def test_new_entries_are_added_and_saved(tmp_path):
    node = make_node(tmp_path)
    reply = node.handle_append_entries(append_request(term=1, entries=[entry(1, 1), entry(2, 1)]))
    assert reply.success is True
    assert reply.match_index == 2
    assert node.last_log_index() == 2
    assert make_node(tmp_path).last_log_index() == 2   # reload from disk


def test_sending_the_same_append_twice_changes_nothing(tmp_path):
    node = make_node(tmp_path)
    message = append_request(term=1, entries=[entry(1, 1), entry(2, 1)])
    node.handle_append_entries(message)
    with patch.object(node.storage, "truncate_from") as truncate:
        reply = node.handle_append_entries(message)
    assert reply.success is True
    assert node.last_log_index() == 2
    assert not truncate.called


def test_delayed_shorter_duplicate_does_not_delete_newer_entries(tmp_path):
    node = make_node(tmp_path)
    node.handle_append_entries(append_request(term=1, entries=[entry(1, 1), entry(2, 1), entry(3, 1)]))
    node.handle_append_entries(append_request(term=1, entries=[entry(1, 1)]))
    assert node.last_log_index() == 3


def test_conflicting_entry_replaces_it_and_everything_after(tmp_path):
    node = make_node(tmp_path, terms=[1, 1, 1])
    reply = node.handle_append_entries(append_request(term=2, prev_index=1, prev_term=1, entries=[entry(2, 2)]))
    assert reply.success is True
    assert node.last_log_index() == 2
    assert [e.term for e in node.log] == [1, 2]
    assert [e.term for e in make_node(tmp_path).log] == [1, 2]   # disk agrees


def test_commit_index_follows_leader_but_not_past_last_new_entry(tmp_path):
    node = make_node(tmp_path)
    node.handle_append_entries(append_request(term=1, entries=[entry(1, 1), entry(2, 1)], commit=10))
    assert node.commit_index() == 2


def test_commit_index_never_moves_backwards(tmp_path):
    node = make_node(tmp_path)
    node.handle_append_entries(append_request(term=1, entries=[entry(1, 1), entry(2, 1)], commit=2))
    node.handle_append_entries(append_request(term=1, entries=[], prev_index=2, prev_term=1, commit=1))
    assert node.commit_index() == 2


def test_heartbeat_sets_leader_and_resets_timer(tmp_path):
    node = make_node(tmp_path)
    reply = node.handle_append_entries(append_request(term=1, leader="node3"))
    assert reply.success is True
    assert node.leader_id() == "node3"
    assert node.election_resets == 1


def test_candidate_gives_up_when_a_leader_appears_in_its_term(tmp_path):
    node = make_node(tmp_path, term=2)
    node.node_role = "candidate"
    node.handle_append_entries(append_request(term=2, leader="node4"))
    assert node.role() == "follower"
    assert node.leader_id() == "node4"


def test_higher_term_append_updates_term_and_saves_it(tmp_path):
    node = make_node(tmp_path, term=1, voted_for="node3")
    node.handle_append_entries(append_request(term=4))
    assert node.current_term() == 4
    restarted = make_node(tmp_path)
    assert restarted.current_term() == 4
    assert restarted.voted_for is None


def test_malformed_batch_is_rejected_without_touching_the_log(tmp_path):
    node = make_node(tmp_path)
    reply = node.handle_append_entries(append_request(term=1, entries=[entry(1, 1), entry(3, 1)]))
    assert reply.success is False
    assert node.last_log_index() == 0
