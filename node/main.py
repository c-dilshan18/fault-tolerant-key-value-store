"""Entry point of one node: python -m node.main

Reads its configuration from environment variables (docs/CONTRACT.md) and
starts the gRPC server. Right now every part is a fake from node/fakes.py;
the real parts replace them one at a time, in the start-up order written in
the contract."""
import os
import signal
from concurrent import futures

import grpc

import kv_pb2_grpc

from node.client_service import ClientServicer
from node.fakes import (FakeAdminServicer, FakeClock, FakeConsensus, FakeHealthServicer,
                        FakeStateMachine)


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


def build_server(node_id, port):
    clock = FakeClock()
    state_machine = FakeStateMachine()
    consensus = FakeConsensus(node_id, state_machine)

    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    kv_pb2_grpc.add_ClientServiceServicer_to_server(ClientServicer(consensus, clock), server)
    kv_pb2_grpc.add_HealthServiceServicer_to_server(FakeHealthServicer(node_id, clock), server)
    kv_pb2_grpc.add_AdminServiceServicer_to_server(
        FakeAdminServicer(node_id, clock, consensus, state_machine), server)
    bound = server.add_insecure_port("[::]:%d" % port)
    return server, clock, consensus, bound


def main():
    node_id = os.environ.get("NODE_ID", "node1")
    port = int(os.environ.get("NODE_PORT", "50051"))
    peers = parse_peers(os.environ.get("PEERS", ""))

    server, clock, consensus, _ = build_server(node_id, port)
    server.start()
    consensus.start()
    log(clock, node_id, consensus.role(),
        "listening on port %d, peers: %s (all parts are FAKES)" % (port, ", ".join(sorted(peers)) or "none"))

    def stop(*_):
        log(clock, node_id, consensus.role(), "stopping")
        server.stop(0)

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    server.wait_for_termination()


if __name__ == "__main__":
    main()
