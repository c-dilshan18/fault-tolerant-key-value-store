from unittest.mock import Mock

from role2_consensus.raft import RaftNode


def test_initial_raft_state():
    storage = Mock()
    storage.load.return_value = (0, None, [])

    node = RaftNode(
        node_id="node1",
        peers={
            "node2": "node2:50052",
            "node3": "node3:50053",
            "node4": "node4:50054",
            "node5": "node5:50055"
        },
        clock=Mock(),
        logger=Mock(),
        storage=storage,
        state_machine=Mock(),
        failure_detector=Mock(),
        fault_injector=Mock(),
        heartbeat_ms=100,
        election_min_ms=300,
        election_max_ms=600
    )

    assert node.role() == "follower"
    assert node.current_term() == 0
    assert node.leader_id() is None
    assert node.is_leader() is False
    assert node.commit_index() == 0
    assert node.last_log_index() == 0

    storage.load.assert_called_once()