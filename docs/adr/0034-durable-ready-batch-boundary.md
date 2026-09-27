# ADR 0034: Use a Durable Ready-Batch Boundary for G2.1

## Status

Proposed for review.

## Problem

`etcd/raft` returns a `Ready` batch. The batch can contain:

- new log entries;
- new hard state;
- a snapshot;
- messages for other replicas;
- entries that are ready to apply.

The host must process these parts in a safe order.

If the host sends a success message before the related data is durable, a power
failure can lose data that another node already counted toward a majority.

## Decision

For G2.1, use one durable WAL frame for each `Ready` batch that changes stored
Raft state.

Process the batch in this order:

```text
persist snapshot, entries, and hard state
    -> sync the durable file
    -> send dependent Raft messages
    -> apply committed queue commands
    -> complete client proposals
    -> advance RawNode
```

The first version syncs every durable batch. We will not add group commit until
the baseline is measured.

One goroutine owns each `RawNode`. Other goroutines send bounded events to that
owner.

## Why one batch frame

A checksum protects the whole batch. After a crash, recovery accepts the full
batch or drops an incomplete final batch.

This is easier to reason about than writing entries and hard state as unrelated
records and then guessing which combination was complete.

## Why sync every batch first

This is not expected to be the fastest design. It is the easiest durability
contract to test:

> If a replica sends a dependent Raft response, the related entry is already on
> durable storage under the documented filesystem assumptions.

Later, a group-commit writer may sync several batches together. It must preserve
the same completion rule.

## Why one RawNode owner

`RawNode` is not thread-safe. A single owner avoids locks around Raft state and
makes event order explicit.

The owner handles proposals, peer messages, ticks, reads, `Ready` processing,
and shutdown.

## Snapshot decision

G2.1 creates and restores local snapshots. It does not transfer snapshots to a
remote follower.

Because transfer is missing, G2.1 does not delete old WAL history. This avoids
making a slow or restarted follower impossible to repair.

## Index decision

Raft indexes and queue command indexes are different.

The Raft snapshot envelope stores the Raft index and term. The domain snapshot
stores the last applied queue command index. The implementation must not use one
as the other.

## Consequences

### Benefits

- simple persistence ordering;
- clear client success boundary;
- safe torn-tail handling;
- deterministic recovery;
- easy failure injection;
- a clean performance baseline.

### Costs

- one sync per durable batch can be slow;
- one group can block on its disk write;
- WAL files grow because reclamation is disabled;
- remote snapshot installation remains future work;
- shared scheduling and shared fsync remain future work.

## Rejected choices

### Send messages before persistence

Rejected because another replica could count data that this replica loses after
a crash.

### Complete the client after `RawNode.Propose`

Rejected because proposal acceptance does not mean majority commit.

### Apply entries before they commit

Rejected because a future leader may replace an uncommitted suffix.

### Add group commit now

Rejected for this milestone. We need a correct measured baseline before adding
cross-request or cross-group batching.

### Delete WAL history after a local snapshot

Rejected until remote followers can install that snapshot safely.

## Follow-up

After G2.1, measure the durable path. G3 may then add:

- shared per-volume WAL writers;
- cross-group fsync batching;
- shared tick and Ready schedulers;
- remote snapshot installation;
- safe WAL reclamation.

## References

- [G2.1 design](../design/g2.1-durable-single-group-host.md)
- [ADR 0033](0033-accept-etcd-raft-core.md)
- [G1.1 proof](../../tools/etcd-raft-proof/README.md)
