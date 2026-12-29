"""AdminService: lets an operator or a script inject faults into this node."""
import grpc
import kv_pb2
import kv_pb2_grpc


class AdminServicer(kv_pb2_grpc.AdminServiceServicer):
    """Only passes requests on: the FaultInjector stores and applies the faults.

    GetStatus is not implemented yet, so gRPC answers it with UNIMPLEMENTED.
    """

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
