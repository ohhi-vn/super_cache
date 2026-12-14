# Spec Delta

## ADDED Requirements

### Requirement: Reconciliation converges within bounded waits

Membership reconciliation after joins, departures, and ownership moves SHALL converge to the current partition map within bounded waits, including on loaded hosts. Polling loops MUST have deadlines; a reconcile that cannot converge MUST report failure instead of looping or silently leaving stale membership.

#### Scenario: Member departs and spare joins under load

- **WHEN** a cluster member leaves and a spare node joins while the host is loaded
- **THEN** old membership is removed, the spare receives ownership per the partition map, and writes resume on the new majority within the reconcile deadline

#### Scenario: Reconcile deadline exceeded

- **WHEN** the desired membership cannot be reached before the reconcile deadline
- **THEN** reconciliation reports failure with the documented error and does not leave half-applied membership half-tracked

### Requirement: Health status reflects current topology only

Local health degradation derived from Raft topology SHALL be based on the topology status for the currently active replication mode. A stale `:underprovisioned` status left by a previous mode, test, or membership view MUST NOT degrade health once the mode or membership has changed.

#### Scenario: Mode change clears stale topology degradation

- **WHEN** a node previously ran `:raft` under-provisioned and then runs a non-Raft mode
- **THEN** local health is derived from current checks only and is not forced to `:degraded` by the stale Raft status

#### Scenario: Current under-provisioned raft remains visible

- **WHEN** a node currently runs `:raft` below the recommended node count
- **THEN** local health reports the advisory degradation and cluster statistics expose the under-provisioned status
