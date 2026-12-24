"""Temporary dev helper (the real client tool is Chathuka's).
Sends a few requests to one node and prints the replies.

    python scripts/dev_put_get.py            # node1 on localhost:50051
    python scripts/dev_put_get.py 50052      # node2: expect NOT_LEADER
"""
import os
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path[:0] = [ROOT, os.path.join(ROOT, "common", "generated")]

import grpc  # noqa: E402

import kv_pb2  # noqa: E402
import kv_pb2_grpc  # noqa: E402

port = sys.argv[1] if len(sys.argv) > 1 else "50051"
stub = kv_pb2_grpc.ClientServiceStub(grpc.insecure_channel("localhost:" + port))

steps = [
    ("PUT", "name", "Kamal", ""),
    ("GET", "name", "", ""),
    ("CAS", "name", "Nimal", "Kamal"),
    ("CAS", "name", "Sunil", "wrong"),
    ("GET", "name", "", ""),
    ("DELETE", "name", "", ""),
    ("GET", "name", "", ""),
]
for i, (op, key, value, expected) in enumerate(steps, 1):
    command = kv_pb2.Command(op=op, key=key, value=value, expected_value=expected,
                             request_id="dev-%d" % i, client_id="dev")
    reply = stub.Execute(command, timeout=3)
    print("%-6s %-5s -> %-10s value=%r hint=%r lamport=%d"
          % (op, key, reply.status, reply.value, reply.leader_hint, reply.lamport_ts))

status = kv_pb2_grpc.AdminServiceStub(grpc.insecure_channel("localhost:" + port)).GetStatus(kv_pb2.Empty(), timeout=3)
print("STATUS node=%s role=%s term=%d leader=%s commit=%d digest=%s"
      % (status.node_id, status.role, status.term, status.leader_id, status.commit_index, status.digest))
