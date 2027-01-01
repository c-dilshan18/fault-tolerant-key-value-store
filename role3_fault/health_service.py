"""HealthService: answers the heartbeat pings of the other nodes."""
import kv_pb2
import kv_pb2_grpc


class HealthServicer(kv_pb2_grpc.HealthServiceServicer):
    """Any answer tells the caller's failure detector that this node is alive."""

    def __init__(self, node_id: str, clock):
        self._node_id = node_id
        self._clock = clock

    def Ping(self, request, context):
        # Lamport rules: receiving the ping is one event, sending the reply is
        # the next one. So the reply is always later than the ping.
        self._clock.update(request.lamport_ts)
        return kv_pb2.PingReply(node_id=self._node_id, lamport_ts=self._clock.tick())
