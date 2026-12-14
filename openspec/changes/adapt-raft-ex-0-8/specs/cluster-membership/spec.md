# Spec Delta

## ADDED Requirements

### Requirement: Staged membership outcomes are classified like bare outcomes

Membership operations reported in staged form SHALL be classified exactly like their bare forms during reconciliation: already-member and already-voter results are idempotent successes, not-caught-up results retry promotion until the deadline, and catch-up timeouts route to the existing safe-repair guard instead of destructive reformation.

#### Scenario: Staged already-member join is idempotent

- **WHEN** reconciliation adds a member and receives a staged already-member result
- **THEN** reconciliation treats the join as successful and continues toward the configured voting set

#### Scenario: Staged already-voter promotion is idempotent

- **WHEN** reconciliation promotes a member and receives a staged already-voter result
- **THEN** reconciliation treats the promotion as successful without another add or promote cycle

#### Scenario: Staged not-caught-up promotion retries to deadline

- **WHEN** promotion receives staged not-caught-up results while the member replays the committed log
- **THEN** promotion is retried until the deadline instead of failing on the first attempt, and succeeds once the member catches up

#### Scenario: Staged catch-up failure never discards committed log

- **WHEN** a joining member fails to catch up while committed entries exist and the failure arrives in staged form
- **THEN** reconciliation reports failure instead of rebuilding the group from scratch with an empty log

### Requirement: Staged missing-leader-process routes to reformation wait

A membership read that fails because the leader process is gone, reported in staged RPC form, SHALL route reconciliation through the existing leader-wait path before any reformation, preserving an election that is still in progress.

#### Scenario: Leader process gone during reconcile

- **WHEN** reconciliation reads members from a leader that has exited and receives the staged missing-process result
- **THEN** reconciliation waits briefly for a leader to appear and only reforms if none emerges within the wait

### Requirement: Formation waits tolerate staged wait errors

Group formation and restart paths that wait on the engine SHALL treat staged cluster-wait and startup results according to the same outcomes as their bare predecessors: verified member registration means the group formed, and absence of registration after the wait means formation failed.

#### Scenario: Formation converges under deadline waits

- **WHEN** a group is formed after a member departure using current partition-map membership
- **THEN** every desired member registers and subsequent writes commit once a majority exists

#### Scenario: Formation does not converge

- **WHEN** the formation wait expires without registering the desired members
- **THEN** formation reports the member-start failures instead of hanging or reporting success
