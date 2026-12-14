# Spec Delta

## ADDED Requirements

### Requirement: Staged query failures keep the consistent-read failure contract

Raft-native query barriers SHALL classify staged RPC and transport-call failures exactly like their predecessors: a failed primary or consistent-read barrier fails the read with the documented distributed error, and a transport failure MUST NOT be reported as a successful barrier.

#### Scenario: Consistent barrier fails in staged form

- **WHEN** a consistent-read barrier receives a staged engine failure instead of a quorum-confirmed reply
- **THEN** the read fails with the documented error carrying the bare cause and returns no data

#### Scenario: Transport failure is not a successful barrier

- **WHEN** the transport to the queried server fails during a leader or consistent barrier
- **THEN** the barrier reports failure rather than confirming ordering, including when the failure arrives as a staged transport-call error

#### Scenario: Timeout barrier still fails as timeout

- **WHEN** a query barrier exceeds its timeout against a Raft-managed partition
- **THEN** the read fails with the documented timeout error and the caller receives no stale-as-confirmed result
