# Spec Delta

## ADDED Requirements

### Requirement: Quorum reads terminate under replica loss

When a replica becomes unreachable while a quorum or primary read is in flight, the read SHALL either complete from reachable copies within the configured timeout or fail with the documented distributed error. It MUST NOT wait beyond the configured deadline, hang on a dead task, or return an empty result indistinguishable from missing data.

#### Scenario: Replica dies mid quorum-read

- **WHEN** one replica of a partition stops responding during a quorum read and a majority of copies remain reachable
- **THEN** the read completes within the configured timeout with the surviving copies' data or the documented fallback behavior

#### Scenario: All copies unreachable

- **WHEN** every copy holder for a quorum read is unreachable
- **THEN** the read fails with the documented error inside the configured timeout and returns no data

#### Scenario: Slow replica does not stall the fan-out

- **WHEN** one partition in a multi-partition fan-out read responds only after the per-call timeout
- **THEN** the read fails or completes by the overall deadline instead of waiting for the slow partition indefinitely

### Requirement: Read performance does not regress under optimization

Optimized read paths SHALL preserve every existing read guarantee: primary-read failover, quorum completeness, read-your-writes, and the read error contract. A measured latency improvement MUST NOT be claimed from runs whose cluster did not converge before measurement.

#### Scenario: Optimized quorum read keeps completeness

- **WHEN** a quorum read runs against a converged cluster holding divergent stale copies
- **THEN** the result matches the pre-optimization quorum semantics for the same data

#### Scenario: Benchmark-grade read after node loss

- **WHEN** a read that previously succeeded is repeated after a non-holder node leaves
- **THEN** the read returns the same result as before the departure
