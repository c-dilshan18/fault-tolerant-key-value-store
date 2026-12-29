"""Tests for the walking skeleton: fakes + ClientServicer."""
import grpc
import pytest

import kv_pb2

from common.errors import NotLeader
from node.client_service import ClientServicer
from node.fakes import FakeAdminServicer, FakeClock, FakeConsensus, FakeStateMachine
from node.main import parse_peers
from role3_fault.fault_injection import FaultInjector


class AbortCalled(Exception):
    pass


class FakeContext:
    def abort(self, code, details):
        raise AbortCalled((code, details))


def cmd(op, key="k", value="", expected="", request_id=""):
    return kv_pb2.Command(op=op, key=key, value=value, expected_value=expected, request_id=request_id)


def make_servicer(node_id="node1"):
    clock = FakeClock()
    sm = FakeStateMachine()
    return ClientServicer(FakeConsensus(node_id, sm), clock), clock, sm


def test_put_then_get():
    s, _, _ = make_servicer()
    assert s.Execute(cmd("PUT", "a", "1"), FakeContext()).status == "OK"
    r = s.Execute(cmd("GET", "a"), FakeContext())
    assert (r.status, r.value) == ("OK", "1")


def test_get_missing_and_delete():
    s, _, _ = make_servicer()
    assert s.Execute(cmd("GET", "x"), FakeContext()).status == "NOT_FOUND"
    s.Execute(cmd("PUT", "x", "1"), FakeContext())
    assert s.Execute(cmd("DELETE", "x"), FakeContext()).status == "OK"
    assert s.Execute(cmd("GET", "x"), FakeContext()).status == "NOT_FOUND"


def test_cas_success_and_failure():
    s, _, _ = make_servicer()
    s.Execute(cmd("PUT", "a", "1"), FakeContext())
    assert s.Execute(cmd("CAS", "a", "2", expected="1"), FakeContext()).status == "OK"
    assert s.Execute(cmd("CAS", "a", "3", expected="1"), FakeContext()).status == "CAS_FAILED"


def test_same_request_id_applies_once():
    s, _, sm = make_servicer()
    s.Execute(cmd("CAS", "a", "1", expected="", request_id="r1"), FakeContext())
    again = s.Execute(cmd("CAS", "a", "1", expected="", request_id="r1"), FakeContext())
    assert again.status == "OK"  # a retry gets the original answer, not CAS_FAILED


def test_follower_answers_not_leader_with_hint():
    s, _, _ = make_servicer("node2")
    r = s.Execute(cmd("PUT", "a", "1"), FakeContext())
    assert (r.status, r.leader_hint) == ("NOT_LEADER", "node1")


def test_lamport_clock_moves_forward():
    s, clock, _ = make_servicer()
    r = s.Execute(kv_pb2.Command(op="GET", key="a", lamport_ts=50), FakeContext())
    assert r.lamport_ts > 50


def test_unknown_op_aborts_with_invalid_argument():
    s, _, _ = make_servicer()
    with pytest.raises(AbortCalled) as e:
        s.Execute(cmd("EXPLODE"), FakeContext())
    assert e.value.args[0][0] == grpc.StatusCode.INVALID_ARGUMENT


def test_digest_equal_for_equal_state():
    a, b = FakeStateMachine(), FakeStateMachine()
    for sm in (a, b):
        sm.apply(cmd("PUT", "x", "1"))
        sm.apply(cmd("PUT", "y", "2"))
    assert a.digest() == b.digest()


def test_parse_peers():
    assert parse_peers("node2=node2:50052, node3=node3:50053") == {"node2": "node2:50052", "node3": "node3:50053"}
    assert parse_peers("") == {}


def test_admin_status_and_skew():
    clock, sm = FakeClock(), FakeStateMachine()
    consensus = FakeConsensus("node1", sm)
    admin = FakeAdminServicer("node1", clock, consensus, sm, FaultInjector("node1", clock))
    admin.SetFault(kv_pb2.FaultConfig(clock_offset_ms=5000), FakeContext())
    status = admin.GetStatus(kv_pb2.Empty(), FakeContext())
    assert (status.node_id, status.role, status.clock_offset_ms) == ("node1", "leader", 5000)
    assert status.digest == sm.digest()
