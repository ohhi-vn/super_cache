# Spec Delta

## ADDED Requirements

### Requirement: Formation and failover resume writes in bounded time

After group formation, restart, member departure, or leader loss, a Raft partition group with an available majority SHALL elect a leader and resume commits within bounded time. Formation waits MUST be deadline-based; a group that cannot form MUST fail loudly rather than accepting writes against a leaderless group or reporting success.

#### Scenario: Write after peer joins and catches up

- **WHEN** a new peer joins a partition group, catches up from the committed log, and becomes a voter
- **THEN** writes routed to any member commit successfully once a leader exists and a majority is reachable

#### Scenario: Leader stops, survivors elect and commit

- **WHEN** the leader of a three-member group stops while two members remain
- **THEN** a new leader is elected and a subsequent write commits without operator action

#### Scenario: Majority unavailable after departure

- **WHEN** departures leave a group without a majority
- **THEN** writes fail with the documented error inside the configured deadline and no success is reported

### Requirement: Membership changes are reconciled on every member

When cache membership changes, every surviving Raft group SHALL be reconciled to the current partition map: departed members are removed, replacement members are added and promoted only after catch-up, and no group keeps a departed voter counting toward quorum.

#### Scenario: Departed member removed from live group

- **WHEN** a voting member leaves the cache cluster and a majority of the group remains
- **THEN** the live group's membership no longer contains the departed node and commits continue with the reconciled voter set

#### Scenario: Replacement promoted only after catch-up

- **WHEN** a spare node replaces a departed member
- **THEN** the spare replays the committed log, is promoted only once caught up, and previously committed data reads back identically on the replacement
