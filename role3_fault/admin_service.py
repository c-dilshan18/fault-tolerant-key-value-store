"""AdminService: lets an operator or a script inject faults into this node and
read its status."""
import grpc
import kv_pb2
import kv_pb2_grpc


class AdminServicer(kv_pb2_grpc.AdminServiceServicer):
    """Holds no state of its own. The FaultInjector stores and applies the faults,
    and the status is read from the other parts through their interfaces."""

    def __init__(self, node_id: str, consensus, clock, failure_detector,
                 state_machine, fault_injector):
        self._node_id = node_id
        self._consensus = consensus
        self._clock = clock
        self._failure_detector = failure_detector
        self._state_machine = state_machine
        self._fault_injector = fault_injector

    def SetFault(self, request, context):
        """Replaces this node's whole fault config, so an empty one heals it."""
        try:
            self._fault_injector.set_fault(request)
        except ValueError as error:
            # Without this the caller would get UNKNOWN, as if the node had a
            # bug. abort() raises, so nothing after it runs.
            context.abort(grpc.StatusCode.INVALID_ARGUMENT, str(error))
        return kv_pb2.Empty()

    def GetStatus(self, request, context):
        """What this node believes right now. Other nodes may see it differently.

        The values are read one after another while the node keeps working, so
        they can be from slightly different moments. For example, the digest may
        not include the newest committed entry yet.
        """
        return kv_pb2.NodeStatus(
            node_id=self._node_id,
            role=self._consensus.role(),
            term=self._consensus.current_term(),
            # None means no known leader, but a proto string cannot be None.
            leader_id=self._consensus.leader_id() or "",
            commit_index=self._consensus.commit_index(),
            last_log_index=self._consensus.last_log_index(),
            # current(), not tick(): looking at a node must not change it.
            lamport=self._clock.current(),
            clock_offset_ms=self._clock.offset_ms(),
            alive_peers=self._failure_detector.alive_peers(),
            digest=self._state_machine.digest(),
        )
