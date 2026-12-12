import kv_pb2

print(kv_pb2.Command(op="PUT", key="a", value="1"))

from common.interfaces import Clock, Consensus, FailureDetector, StateMachine  # noqa: F401

print("interfaces OK")