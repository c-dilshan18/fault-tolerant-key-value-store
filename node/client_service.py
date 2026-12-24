"""ClientService: the gRPC entry point for clients. Owner: wiring (Dilshan).

ClientServicer(consensus, clock) as agreed in docs/CONTRACT.md."""
import grpc

import kv_pb2
import kv_pb2_grpc

from common.errors import NotLeader, ProposeTimeout


class ClientServicer(kv_pb2_grpc.ClientServiceServicer):
    def __init__(self, consensus, clock):
        self._consensus = consensus
        self._clock = clock

    def Execute(self, request, context):
        self._clock.update(request.lamport_ts)  # receive event
        try:
            result = self._consensus.propose(request)
        except NotLeader as e:
            result = kv_pb2.Reply(status="NOT_LEADER", leader_hint=e.leader_hint)
        except ProposeTimeout:
            result = kv_pb2.Reply(status="UNAVAILABLE")
        except ValueError as e:
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(e))

        reply = kv_pb2.Reply()
        reply.CopyFrom(result)  # never change an object the state machine may keep
        reply.lamport_ts = self._clock.tick()  # send event
        return reply
