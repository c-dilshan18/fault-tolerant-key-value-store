# Role 2 - Consensus

Name: Dilshan

Responsibilities:
- Raft leader election: terms, votes, random election timeouts.
- Raft log replication and commit rules.
- Saving term, vote and log through the Storage interface before replying.
- Stepping down when the leader cannot see a majority (check-quorum).
- Measurements: election time, one leader per term, no committed write lost.