# Role 3 - Fault Tolerance

Name: Pasindu Nethara

Responsibilities:
- Failure detection with heartbeats (HealthService.Ping) and timeouts.
- Durable Raft state (Storage) so a restarted node rejoins and catches up.
- Fault injection: gRPC interceptors and AdminService.SetFault.
- Node status for the dashboard (AdminService.GetStatus).
- Fault scripts: kill, restart, partition, heal, delay, drop, skew.
- Measurements: detection, failover and catch-up times.

## Classes other roles use

Status: planned, unless a class below says implemented. Names and arguments are
agreed here first so the wiring (node/) can be written in parallel. Rules for
each class are in docs/CONTRACT.md.

### FileStorage (storage.py) - implements Storage
Status: implemented.
```python
FileStorage(data_dir: str)
```
- `data_dir`: folder for the saved term, vote and log (env DATA_DIR, e.g. /data).
- Called by Raft: `load()`, `save_term_and_vote(term, voted_for)`,
  `append_entries(entries)`, `truncate_from(index)`.
- Safe to call from several threads.
- Env STORAGE_FSYNC=false skips fsync. Use it for latency measurements only:
  saved data can then be lost in a power cut.

### FaultInjector (fault_injection.py)
Status: implemented.
```python
FaultInjector(node_id: str, clock, logger=None, rng=None)
```
- `node_id`: this node's name (env NODE_ID), sent as x-node-id on every call.
- `clock`: Role 1 Clock; SetFault's clock_offset_ms goes to `clock.set_offset_ms()`.
- `logger`: Role 1 NodeLogger. Each `set_fault()` is logged through `logger.log(...)`,
  or printed without a logger.
- `rng`: a `random.Random` that decides which calls to drop. Only tests need it.
- `channel(peer_id, address) -> grpc.Channel`: use for EVERY node-to-node channel.
  The same peer always gets the same shared channel, so do not close it.
  A different address for a known peer raises ValueError.
- Calls through these channels can raise `InjectedRpcError`, a `grpc.RpcError`:
  UNAVAILABLE when blocked or dropped, DEADLINE_EXCEEDED when the delay is as long
  as the timeout. The delay counts towards the timeout of the call.
- With `stub.X.future(...)`: catch the error from `result()` and use its `code()`,
  because `code()` of the future itself says INTERNAL for an injected error. A
  delay also blocks the thread that calls `.future()`, so use one thread per peer.
- `server_interceptors() -> list`: pass to `grpc.server(..., interceptors=...)`.
  They reject calls from blocked peers with UNAVAILABLE, so blocking a peer on one
  node cuts both directions. ClientService and AdminService are never blocked.
- `set_fault(config)`: apply a kv FaultConfig (called by AdminServicer). It
  replaces the previous config, so an empty one heals everything. A negative
  delay_ms or a drop_rate outside 0 to 1 raises ValueError and changes nothing.
- `faults()`: the current `(blocked_peers, delay_ms, drop_rate)`.

### HeartbeatFailureDetector (failure_detector.py) - implements FailureDetector
Status: implemented.
```python
HeartbeatFailureDetector(node_id: str, peers: dict, clock, fault_injector,
                         interval_ms: int, timeout_ms: int, ping_timeout_ms: int,
                         logger=None)
```
- `peers`: other nodes, e.g. `{"node2": "node2:50052", ...}` (from env PEERS).
- `clock`: Role 1 Clock; timeouts use `clock.monotonic_ms()`.
- `fault_injector`: pings use `fault_injector.channel(...)`, so partitions block them.
- `interval_ms`, `timeout_ms`, `ping_timeout_ms`: env HEARTBEAT_INTERVAL_MS,
  FAILURE_TIMEOUT_MS, PING_TIMEOUT_MS.
- `logger`: Role 1 NodeLogger. Each change is logged once through `logger.log(...)`:
  `peer node3 DOWN (silent 1012 ms)` or `peer node3 UP (rejoined)`. Without a
  logger they are printed.
- Called by Raft and AdminServicer: `start()`, `stop()`, `is_alive(peer_id)`,
  `alive_peers()`.
- `transitions()`: every change so far as `(peer, state, monotonic_ms, now_ms)`,
  for measurements.

### HealthServicer (health_service.py) - HealthService
Status: implemented.
```python
HealthServicer(node_id: str, clock)
```
- Answers Ping from other nodes' failure detectors.

### AdminServicer (admin_service.py) - AdminService
Status: implemented.
```python
AdminServicer(node_id: str, consensus, clock, failure_detector, state_machine, fault_injector)
```
- `SetFault`: passes the config to `fault_injector.set_fault()`. An impossible
  config is answered with INVALID_ARGUMENT and changes nothing.
- `GetStatus`: reads role, term, leader, commit and log index from `consensus`,
  Lamport value and offset from `clock`, `alive_peers()` from
  `failure_detector` and `digest()` from `state_machine`. `leader_id` is "" when no
  leader is known. The values are read one after another, so on a busy node the
  digest can be slightly older or newer than the commit index.

## Creation order in node/

Each object needs the ones above it:

1. clock (Role 1)
2. `FileStorage`
3. `FaultInjector`
4. `HeartbeatFailureDetector`
5. state machine (Role 4)
6. consensus (Role 2)
7. `HealthServicer`, `AdminServicer`, then the gRPC server with
   `fault_injector.server_interceptors()`
