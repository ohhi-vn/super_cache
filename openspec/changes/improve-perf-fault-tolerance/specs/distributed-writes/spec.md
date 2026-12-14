# Spec Delta

## ADDED Requirements

### Requirement: Replica push retries are bounded and accounted

Asynchronous replica delivery SHALL retry transient failures only within a bounded attempt count, backoff schedule, and overall deadline. Deliveries that still fail MUST be counted as failures with exact delivered/failed accounting, and a dead replica MUST NOT stall delivery to healthy replicas or block the write path unboundedly.

#### Scenario: Replica dies during async push

- **WHEN** a replica node stops while async pushes to it are in flight
- **THEN** pushes to that node exhaust their bounded retries, are counted as failures, and pushes to surviving replicas continue

#### Scenario: Transient replica failure recovers

- **WHEN** a replica misses one push attempt but accepts the retry
- **THEN** the record is delivered exactly once and no failure is counted for the recovered delivery

#### Scenario: Handoff accounting stays exact under loss

- **WHEN** a bounded handoff streams batches while the target node dies mid-stream
- **THEN** reported transferred and failed counts sum to the partition size and the failure is visible to operators

### Requirement: Write paths keep single-commit semantics under fault injection

Under node kill, partition, and retry pressure, batched writes SHALL keep the single-commit-per-partition invariant in every replication mode, and a write reported successful MUST be present on a majority of copies (or the Raft majority in `:raft` mode).

#### Scenario: Node killed mid batched write

- **WHEN** a control node is killed while a batched strong-mode write is committing
- **THEN** the write either commits exactly once per affected partition or reports the documented failure, never a partial duplicate

#### Scenario: Partitioned minority write rejected

- **WHEN** a write is attempted from a minority partition in `:strong` or `:raft` mode
- **THEN** the write is rejected with the documented error and no majority copy is modified
