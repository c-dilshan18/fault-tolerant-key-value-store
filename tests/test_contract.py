"""Checks that the shared contract (proto + interfaces) is importable and has
what docs/CONTRACT.md v0.2 promises. Fails fast if someone breaks it."""
import inspect

import kv_pb2
import kv_pb2_grpc  # noqa: F401  (import must work: needs pytest.ini pythonpath)

from common.interfaces import Clock, Consensus, FailureDetector, StateMachine, Storage


def abstract_methods(cls):
    return {name for name, _ in inspect.getmembers(cls) if getattr(_, "__isabstractmethod__", False)}


def test_clock_has_monotonic_ms():
    assert "monotonic_ms" in abstract_methods(Clock)
    assert "now_ms" in abstract_methods(Clock)


def test_storage_interface():
    assert abstract_methods(Storage) == {
        "load", "save_term_and_vote", "append_entries", "truncate_from",
    }


def test_failure_detector_interface_unchanged():
    assert abstract_methods(FailureDetector) == {"start", "stop", "is_alive", "alive_peers"}


def test_other_interfaces_importable():
    assert abstract_methods(Consensus)
    assert abstract_methods(StateMachine) == {"apply", "digest"}


def test_node_status_has_new_fields():
    status = kv_pb2.NodeStatus(node_id="node1", alive_peers=["node2", "node3"], digest="abc")
    copy = kv_pb2.NodeStatus.FromString(status.SerializeToString())
    assert list(copy.alive_peers) == ["node2", "node3"]
    assert copy.digest == "abc"


def test_fault_config_fields():
    cfg = kv_pb2.FaultConfig(blocked_peers=["node4"], delay_ms=50, drop_rate=0.2, clock_offset_ms=5000)
    assert list(cfg.blocked_peers) == ["node4"]
    assert cfg.clock_offset_ms == 5000
