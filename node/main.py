"""Entry point of one node: python -m node.main

Reads its configuration from environment variables (docs/CONTRACT.md) and
starts the gRPC server. Fault injection, failure detection and AdminService are
real; the other parts are still fakes from node/fakes.py. The real parts replace
them one at a time, in the start-up order written in the contract."""
import os
import signal
from concurrent import futures

import grpc

import kv_pb2_grpc

from node.client_service import ClientServicer
from node.fakes import FakeClock, FakeConsensus, FakeHealthServicer, FakeStateMachine
from role3_fault.admin_service import AdminServicer
from role3_fault.failure_detector import HeartbeatFailureDetector
from role3_fault.fault_injection import FaultInjector


def parse_peers(text):
    """'node2=node2:50052,node3=node3:50053' -> {'node2': 'node2:50052', ...}"""
    peers = {}
    for item in text.split(","):
        item = item.strip()
        if item:
            peer_id, address = item.split("=", 1)
            peers[peer_id.strip()] = address.strip()
    return peers


def log(clock, node_id, role, message, term=0):
    print("[%d][%s][%d][%d][%s] %s" % (clock.now_ms(), node_id, clock.current(), term, role, message), flush=True)


def env_ms(name, default):
    return int(os.environ.get(name, default))


def build_server(node_id, port, peers):
    clock = FakeClock()
    fault_injector = FaultInjector(node_id, clock)
    failure_detector = HeartbeatFailureDetector(
        node_id, peers, clock, fault_injector,
        interval_ms=env_ms("HEARTBEAT_INTERVAL_MS", 200),
        timeout_ms=env_ms("FAILURE_TIMEOUT_MS", 1000),
        ping_timeout_ms=env_ms("PING_TIMEOUT_MS", 150))
    state_machine = FakeStateMachine()
    consensus = FakeConsensus(node_id, state_machine)

    # Without the interceptors, calls from blocked peers would still get in.
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10),
                         interceptors=fault_injector.server_interceptors())
    kv_pb2_grpc.add_ClientServiceServicer_to_server(ClientServicer(consensus, clock), server)
    kv_pb2_grpc.add_HealthServiceServicer_to_server(FakeHealthServicer(node_id, clock), server)
    kv_pb2_grpc.add_AdminServiceServicer_to_server(
        AdminServicer(node_id, consensus, clock, failure_detector, state_machine,
                      fault_injector), server)
    bound = server.add_insecure_port("[::]:%d" % port)
    return server, clock, consensus, failure_detector, bound


def main():
    node_id = os.environ.get("NODE_ID", "node1")
    port = int(os.environ.get("NODE_PORT", "50051"))
    peers = parse_peers(os.environ.get("PEERS", ""))

    server, clock, consensus, failure_detector, _ = build_server(node_id, port, peers)
    server.start()
    failure_detector.start()
    consensus.start()
    log(clock, node_id, consensus.role(),
        "listening on port %d, peers: %s (clock, consensus and state machine are FAKES)" % (port, ", ".join(sorted(peers)) or "none"))

    def stop(*_):
        log(clock, node_id, consensus.role(), "stopping")
        server.stop(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    server.wait_for_termination()
    failure_detector.stop()


if __name__ == "__main__":
    main()
