# Spec Delta

## ADDED Requirements

### Requirement: Staged engine errors keep bare public reasons

When the Raft engine reports a failure in its staged `{:error, {stage, cause}}` encoding, the system SHALL normalize it to the documented distributed error with the bare cause as the public reason, preserving reasons existing callers match on (for example `:wal_down`, `:backpressure`, `:no_leader`, `:not_appended`). The engine stage MUST NOT replace the bare reason in the public error shape, and raw staged tuples MUST NOT escape to callers.

#### Scenario: Durable-write failure under staged encoding

- **WHEN** the engine reports a durable-write failure as `{:error, {:wal_append, :wal_down}}` during a raft-mode write
- **THEN** the caller receives the documented error with reason `:wal_down` and the write is not reported as committed

#### Scenario: Backpressure under staged encoding

- **WHEN** the engine rejects a write as `{:error, {:command_append, :backpressure}}` because the pending-command bound is reached
- **THEN** the caller receives the documented backpressure error with reason `:backpressure` through the same bang/non-bang contract

#### Scenario: Staged tuple never leaks raw

- **WHEN** a raft-mode operation fails with any staged engine error
- **THEN** bang APIs raise the documented error and non-bang APIs return `{:error, exception}`, with no raw staged tuple, exit, or transport wrapper escaping

### Requirement: Staged leader-placement errors retain routing classification

Leader-placement failures reported in staged form SHALL be classified exactly like their bare forms: a redirected leader hint retries against the new leader within the same deadline, leader-absence and missing-process outcomes trigger bounded reconcile/retry, and ambiguous or terminal staged failures are never resubmitted.

#### Scenario: Staged not-leader hint retries on the hinted leader

- **WHEN** a write receives `{:error, {:command_append, {:not_leader, leader}}}` and a majority is reachable
- **THEN** the write is retried against the hinted leader within the same deadline and returns the same success shape as a write sent to the leader

#### Scenario: Staged no-leader triggers reconcile then retry

- **WHEN** a write receives a staged no-leader result on the partition primary and attempts remain
- **THEN** the group is reconciled once and the write is retried, failing with the documented no-leader error when the deadline expires

#### Scenario: Terminal staged failures are not retried

- **WHEN** a write receives a staged backpressure or durable-write failure
- **THEN** the write fails immediately without resubmission, so committed entries are never duplicated by a retry

### Requirement: Staged startup and formation failures fail loudly

Engine startup and group-formation failures reported in staged startup form SHALL fail bootstrap or group start with the documented error instead of being treated as success, partial formation, or a caller-visible raw tuple. A formation result that reports failure while the local server is verifiably running MAY be tolerated only under the existing registration check.

#### Scenario: Formation genuinely fails

- **WHEN** group formation reports a staged startup failure and no local server registers
- **THEN** group start reports failure and no write is accepted against the unformed group

#### Scenario: Formation reports failure but server is running

- **WHEN** a restart-based formation path reports a staged not-formed result yet the local server is registered and running
- **THEN** the group is tracked as started, matching the existing registration-is-truth behavior
