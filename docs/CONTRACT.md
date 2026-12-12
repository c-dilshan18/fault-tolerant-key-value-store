# Project Contract v0.1

Any change to this file, proto/kv.proto or common/interfaces.py needs a pull
request that all four members have seen.

## Fixed choices
- Language: Python (local 3.11+, Docker image python:3.13-slim)
- Communication: gRPC; proto/kv.proto is the single source of truth
- Cluster: 5 nodes, node1..node5, gRPC ports 50051..50055
- Install packages with: python -m pip (never plain pip)

## Boundaries between roles
common/interfaces.py defines Clock, Consensus, FailureDetector, StateMachine.
Each role implements its own interface and nothing else.

| Role | Folder | Implements |
|---|---|---|
| 1 Time/ordering | role1_time/ | Clock + logger |
| 2 Consensus | role2_consensus/ | Consensus |
| 3 Fault tolerance | role3_fault/ | FailureDetector + fault scripts |
| 4 Replication | role4_replication/ | StateMachine |
| Wiring | node/ | main.py assembling all four (owner: group leader) |

## Rules
1. Never call time.time() directly; use clock.now_ms().
2. StateMachine.apply() must be deterministic (no time, no randomness).
3. All GET/PUT/DELETE/CAS go through the Raft log (GET included).
4. Timestamps and timeouts are in milliseconds unless the name ends in _s.
5. Node ID, peers and ports come from environment variables, never hard-coded.
6. Everyone uses the shared logger. Format:
   [wall_time][node][lamport][term][role] message
7. Use only the status codes defined in the proto.

## Git workflow
1. Nobody commits directly to main.
2. Branch names: role1/..., role2/..., role3/..., role4/..., setup/...
3. Small pull requests (one feature). A teammate reviews before merge.
4. Commit under your own name. Pull main every day.
5. "Done" means it runs and has a test.

## AI usage
Start every AI session by pasting proto/kv.proto, common/interfaces.py and
this file. Tell the AI not to modify them and to work only in your folder.