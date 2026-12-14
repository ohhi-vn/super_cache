# Spec Delta

## ADDED Requirements

### Requirement: Fault tests are seed- and order-independent

Fault-path and health tests SHALL pass regardless of the randomized test seed and execution order. Tests MUST NOT leak persistent-term state, ETS rows, topology status, replication mode, or registered processes that alter later tests' outcomes.

#### Scenario: Suite passes under multiple seeds

- **WHEN** the unit suite runs under several different ExUnit seeds
- **THEN** fault-path and health tests pass under every seed with no order-dependent failures

#### Scenario: Raft-mode test does not pollute later health tests

- **WHEN** a test exercises raft mode with a single live node and a later test checks local node health in a non-Raft mode
- **THEN** the later health result reflects its own seeded checks, not the earlier raft topology status

### Requirement: Kill and partition fault scenarios are covered

The cluster suite SHALL cover, per replication mode where applicable: a node killed during in-flight writes, a network partition healed after writes on both sides, and leader loss during Raft commits — asserting committed-data durability, documented minority rejection, and convergence after heal.

#### Scenario: Kill mid-write preserves committed data

- **WHEN** a node is killed while writes are in flight and the write was reported successful before the kill
- **THEN** the committed record is readable from a surviving majority holder after failover

#### Scenario: Partition heals to single history

- **WHEN** the cluster partitions, writes succeed only on the majority side, and the partition heals
- **THEN** all surviving holders converge to the majority-side history and minority-side writes remain rejected, not silently merged
