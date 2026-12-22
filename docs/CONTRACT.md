# Project Contract v0.3

Any change to this file, proto/kv.proto or common/interfaces.py needs a pull
request that all four members have seen.

## Fixed choices
- Language: Python (local 3.11+, Docker image python:3.13-slim)
- Communication: gRPC; proto/kv.proto is the single source of truth
- Cluster: 5 nodes, node1..node5, gRPC ports 50051..50055
- Install packages with: python -m pip (never plain pip)

## Team
| Role              | Member   | Folder             |
|-------------------|----------|--------------------|
| 1 Time/ordering   | Siluni   | role1_time/        |
| 2 Consensus       | Dilshan  | role2_consensus/   |
| 3 Fault tolerance | Pasindu  | role3_fault/       |
| 4 Replication     | Chathuka | role4_replication/ |

## Boundaries between roles
common/interfaces.py defines Clock, Consensus, FailureDetector, StateMachine
and Storage. Each role implements its own interfaces and nothing else.

|   Role                | Folder             | Implements                                        |
|-----------------------|--------------------|---------------------------------------------------|
| 1 Time/ordering       | role1_time/        | Clock + logger                                    |
| 2 Consensus           | role2_consensus/   | Consensus                                         |
| 3 Fault tolerance     | role3_fault/       | FailureDetector, Storage, HealthService, AdminService, fault-injection interceptors + fault scripts |
| 4 Replication         | role4_replication/ | StateMachine                                      |
| Client and smoke test | scripts/           | Chathuka                                          |
| Wiring and Docker     | node/, Dockerfile, docker-compose.yml | Dilshan                        |

## Rules
1. Never call time.time() or time.monotonic() directly.
   - Timestamps (logs, data, events): use clock.now_ms(). It includes injected skew.
   - Durations and timeouts (heartbeats, election timeouts, failure detection):
     use clock.monotonic_ms(). It is never skewed and never jumps.
2. StateMachine.apply() must be deterministic (no time, no randomness).
3. All GET/PUT/DELETE/CAS go through the Raft log (GET included).
4. Timestamps and timeouts are in milliseconds unless the name ends in _s.
5. Node ID, peers and ports come from environment variables, never hard-coded
   (see "Environment variables" below).
6. Everyone uses the shared logger. Format:
   [wall_time][node][lamport][term][role] message
7. Use only the status codes defined in the proto.

## How the roles connect

### Failure detection and check-quorum (Role 3 -> Role 2)
- Every node runs a FailureDetector that pings each peer (HealthService.Ping)
  every HEARTBEAT_INTERVAL_MS. A peer is DOWN when nothing has been heard from
  it for FAILURE_TIMEOUT_MS, and UP again on the next successful ping.
- Consensus receives the FailureDetector when the node starts.
- Check-quorum: the leader checks failure_detector.alive_peers() on every
  heartbeat round. If fewer than a majority (counting itself) have been alive
  for longer than FAILURE_TIMEOUT_MS, it steps down to follower. A leader cut
  off in a minority partition therefore answers NOT_LEADER instead of timing out.
- Raft keeps sending AppendEntries to every peer whatever the detector says.
  The detector informs; it never blocks traffic. (Retrying is how a restarted
  node catches up.)

### Persistence and recovery (Role 3 -> Role 2)
- Raft must save currentTerm, votedFor and the log before replying to any RPC
  that changed them. Without this a restarted node can vote twice in one term
  or lose committed entries.
- Role 3 implements the Storage interface (role3_fault/storage.py). Role 2
  calls it: load() at start-up, save_term_and_vote() when the term or vote
  changes, append_entries() and truncate_from() when the log changes.
- Files live in DATA_DIR. Each node mounts its own named Docker volume there.
- The key-value state is not saved. On restart it is rebuilt by re-applying the
  committed log (this is why apply() must be deterministic). No snapshots.

Storage rules:
- Log indexes start at 1. Index 0 means "no entry" and has term 0, so the
  first AppendEntries uses prev_log_index = 0, prev_log_term = 0.
  truncate_from(i) deletes entry i and every entry after it.
- append_entries() only accepts entries that continue the saved log
  (first new index = last saved index + 1); anything else raises ValueError.
- Durable means flush + os.fsync() before the method returns. fsync makes each
  write slower; STORAGE_FSYNC=false turns it off for latency measurements only.
- Each log record is written as (length, CRC32 checksum, data). If a node is
  killed mid-write, load() keeps every complete record, drops the incomplete
  or corrupt last record, and cuts the file there. It never crashes on it.
- save_term_and_vote() writes to a temporary file and then renames it over the
  old one (os.replace), so the file always holds a matching term and vote.
- Storage is thread-safe: every method takes an internal lock, because gRPC
  runs handlers on several threads.

### Fault injection (Role 3 -> wiring)
- Role 3 owns AdminService: SetFault (inject faults) and GetStatus (reads
  Consensus, Clock, FailureDetector and StateMachine through their interfaces).
- Faults are applied by gRPC interceptors from role3_fault/:
  - The node's gRPC server is created with Role 3's server interceptor.
  - Every node-to-node channel is created through Role 3's channel helper.
    A channel created any other way bypasses fault injection.
  - Each outgoing node-to-node call carries metadata x-node-id = NODE_ID so
    that blocked_peers cuts traffic in both directions.
- blocked_peers, delay_ms and drop_rate apply only to node-to-node traffic
  (RaftService, HealthService). ClientService and AdminService are never
  blocked, so the client keeps working and "heal" can always be sent.
- clock_offset_ms is passed to clock.set_offset_ms().
- Crashes and restarts use docker kill / docker start. Partitions, delays and
  drops use SetFault.

Fault-injection API (role3_fault/fault_injection.py):
```python
class FaultInjector:
    def __init__(self, node_id: str, clock): ...
    def channel(self, peer_id: str, address: str) -> grpc.Channel:
        """Use for EVERY node-to-node channel (Raft and failure-detector pings)."""
    def server_interceptors(self) -> list:
        """Pass to grpc.server(..., interceptors=fault_injector.server_interceptors())."""
    def set_fault(self, config) -> None:
        """Apply a kv FaultConfig. Called by AdminService.SetFault."""
```
- A first version that only adds x-node-id (no faults yet) is delivered early,
  so wiring and Raft can use the final signatures straight away.

## Constructors and start-up order (node/main.py)

Every object receives what it needs as constructor arguments. Nothing creates
its own dependencies, so tests can pass in fakes.

| Role | Class (file) | Constructor | Implements |
|---|---|---|---|
| 1 | NodeClock (role1_time/clock.py) | NodeClock() | Clock |
| 1 | NodeLogger (role1_time/logger.py) | NodeLogger(node_id, clock); log(message, term=0, role="-") | logging |
| 3 | FileStorage (role3_fault/storage.py) | FileStorage(data_dir) | Storage |
| 3 | FaultInjector (role3_fault/fault_injection.py) | FaultInjector(node_id, clock) | - |
| 3 | HeartbeatFailureDetector (role3_fault/failure_detector.py) | see role3_fault/README.md | FailureDetector |
| 4 | KVStateMachine (role4_replication/state_machine.py) | KVStateMachine() | StateMachine |
| 2 | RaftNode (role2_consensus/raft.py) | RaftNode(node_id, peers, clock, logger, storage, state_machine, failure_detector, fault_injector, heartbeat_ms, election_min_ms, election_max_ms) | Consensus |
| 2 | RaftServicer (role2_consensus/raft_service.py) | RaftServicer(raft_node) | RaftService |
| wiring | ClientServicer (node/client_service.py) | ClientServicer(consensus, clock) | ClientService |
| 3 | HealthServicer, AdminServicer | see role3_fault/README.md | HealthService, AdminService |

`peers` is a dict such as {"node2": "node2:50052", ...} built from env PEERS.
`heartbeat_ms`, `election_min_ms` and `election_max_ms` come from env
RAFT_HEARTBEAT_MS, ELECTION_TIMEOUT_MIN_MS and ELECTION_TIMEOUT_MAX_MS.

Start-up order in node/main.py (each step needs the ones above it):
1. Read the environment variables
2. NodeClock, then NodeLogger
3. FileStorage(DATA_DIR)
4. FaultInjector
5. HeartbeatFailureDetector
6. KVStateMachine
7. RaftNode
8. RaftServicer, ClientServicer, HealthServicer, AdminServicer
9. gRPC server, created with fault_injector.server_interceptors()
10. failure_detector.start(), then raft_node.start()

Rules:
- RaftNode creates every node-to-node channel with fault_injector.channel(...).
- RaftNode uses clock.monotonic_ms() for timers and clock.now_ms() for timestamps.
- ClientServicer calls clock.update(command.lamport_ts) on every request and
  puts clock.tick() in every reply.
- ClientServicer turns NotLeader into a Reply with status NOT_LEADER and the
  leader_hint, and ProposeTimeout into a Reply with status UNAVAILABLE.

## Environment variables
| Variable                | Default                                   | Used by    | Meaning                                    |
|-------------------------|-------------------------------------------|------------|--------------------------------------------|
| NODE_ID                 | node1                                     | all        | This node's name                           |
| NODE_PORT               | 50051                                     | wiring     | Port this node listens on                  |
| PEERS                   | node2=node2:50052,node3=node3:50053,...   | all        | Other nodes as id=host:port, comma-separated |
| DATA_DIR                | /data                                     | Role 3     | Where Raft state is saved                  |
| STORAGE_FSYNC           | true                                      | Role 3     | fsync every write (false only for tests)   |
| RAFT_HEARTBEAT_MS       | 100                                       | Role 2     | Leader AppendEntries interval              |
| ELECTION_TIMEOUT_MIN_MS | 1500                                      | Role 2     | Shortest random election timeout           |
| ELECTION_TIMEOUT_MAX_MS | 3000                                      | Role 2     | Longest random election timeout            |
| HEARTBEAT_INTERVAL_MS   | 200                                       | Role 3     | Failure-detector ping interval             |
| PING_TIMEOUT_MS         | 150                                       | Role 3     | Deadline of one ping                       |
| FAILURE_TIMEOUT_MS      | 1000                                      | Role 3     | Silence longer than this means DOWN        |

Constraints between the values:
- PING_TIMEOUT_MS < HEARTBEAT_INTERVAL_MS (one slow peer cannot delay the others).
- FAILURE_TIMEOUT_MS is several ping intervals (a few lost pings are not a failure).
- RAFT_HEARTBEAT_MS is much smaller than ELECTION_TIMEOUT_MIN_MS.
- FAILURE_TIMEOUT_MS < ELECTION_TIMEOUT_MIN_MS (a cut-off leader steps down at
  about the time the majority elects a new one).

## Generated gRPC code
- common/generated/kv_pb2_grpc.py contains `import kv_pb2`, so both the repo
  root and common/generated must be on PYTHONPATH.
  - Docker: `ENV PYTHONPATH=/app:/app/common/generated`
  - pytest: handled by pytest.ini
  - By hand: see the README
- After changing proto/kv.proto, regenerate with scripts/gen_proto.sh and
  commit the generated files in the same pull request. Never edit them by hand.

## Git workflow
1. Nobody commits directly to main.
2. Branch names: role1/..., role2/..., role3/..., role4/..., setup/...
3. Small pull requests (one feature). A teammate reviews before merge.
4. Commit under your own name. Pull main every day.
5. "Done" means it runs and has a test.

## AI usage
Start every AI session by pasting proto/kv.proto, common/interfaces.py and
this file. Tell the AI not to modify them and to work only in your folder.

## Changes in v0.3
- Constructors and start-up order for node/main.py.

## Changes in v0.2
- Rule 1: clock.monotonic_ms() for durations and timeouts (clock skew must not
  cause false failure detection or elections).
- New Storage interface (Role 3) so Raft state survives a restart.
- Check-quorum: the leader steps down when it cannot see a majority.
- Fault-injection rules: interceptors, x-node-id metadata, what is never blocked.
- AdminService owned by Role 3; NodeStatus gains alive_peers and digest.
- Environment variable names and defaults.
- PYTHONPATH note, pytest.ini and scripts/gen_proto.sh.
- After review: Storage rules (1-based indexes, fsync, crash-safe records,
  atomic term/vote, thread safety) and the FaultInjector API.
