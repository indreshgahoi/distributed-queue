# AGENTS.md

This file tells coding agents how to work in this repository.

## Project goal

Build a real, multi-tenant distributed queue one safe step at a time.

The project exists to:

1. learn durable distributed-system design;
2. show Principal Engineer-level reasoning, testing, and operations.

Do not add a feature only because Kafka, SQS, or Pulsar has it. Every milestone
must answer:

> What real limitation of the current system does this solve?

Prefer a small, proven milestone over many unfinished features.

The repository name is **distributed-queue**. Do not reintroduce the old
Java-specific repository name.

## Read before changing the system

Read these files when they are relevant:

1. `README.md`
2. `docs/distributed-queue-delivery-plan.md`
3. `docs/engineering-guidelines.md`
4. `docs/design/Data_Plane_Architecture_RFC.md`
5. `docs/architecture/Control_Plane_Architecture_RFC.md`
6. the ADR and design document for the active milestone

The delivery plan defines the current milestone.

At the time this file was written, G2.1 is next:

- `docs/design/g2.1-durable-single-group-host.md`
- `docs/adr/0034-durable-ready-batch-boundary.md`

## Current implementation direction

All new target-runtime work is written in Go.

The Java 21 code remains temporarily as:

- a queue-semantics reference;
- a source of durability and recovery tests;
- historical benchmark evidence.

Do not add new distributed features to Java. Do not remove the Java baseline
without a separate approved migration decision.

The accepted consensus core is `go.etcd.io/raft/v3 v3.7.0`.

Dragonboat code under `tools/consensus-proof` is experimental evidence. It is
not the target runtime.

## Authority boundaries

Keep these roles separate:

```text
PostgreSQL
  durable metadata authority

PostgreSQL outbox + CDC projector
  publishes metadata changes without polling

etcd
  rebuildable coordination and routing view

Partition Raft group
  message ordering and commit authority
```

PostgreSQL and etcd are not message commit authorities.

The data plane follows these rules:

- one queue partition maps to one Raft group;
- a queue generation may contain several partitions;
- the default replication factor is three;
- delivery is at least once;
- there is no total order across partitions;
- `Receive` is a mutation because it creates a lease;
- publish, claim, ACK, NACK, expiry, retry, and DLQ changes go through Raft;
- only committed commands may change visible queue state;
- client success requires majority-durable commit and leader apply.

Do not implement a custom Raft algorithm. We own the host around etcd/raft:
storage, transport, snapshots, proposal tracking, lifecycle, and scheduling.

## Required workflow

For behavior-changing work, use this order:

```text
current limitation
  -> semantics and non-guarantees
  -> invariants
  -> failure scenarios
  -> ADR, HLD, and LLD when needed
  -> design review
  -> tests
  -> implementation
  -> regression tests
  -> benchmark when required
  -> documentation
  -> commit
  -> tag only when complete
```

If the user asks for design or brainstorming, stop before implementation.

Do not silently expand a milestone. Mark later work as deferred.

Before implementation, state the limitation, new invariant, durable point,
important crash cases, and out-of-scope work.

## Documentation style

Use simple and easy-to-follow English.

- Use short sentences and one main idea per paragraph.
- Define a technical term before using it heavily.
- Explain why before explaining how.
- Use small examples for difficult ideas.
- Use small ASCII or Mermaid diagrams when helpful.
- Verify Mermaid syntax.
- Separate **current**, **target**, and **deferred** behavior.
- Separate guarantees from non-guarantees.
- Link to a source document instead of copying it.
- Never describe a design as implemented before the code and tests exist.

Prefer this structure:

```text
Problem
  -> Why it matters
  -> Proposed solution
  -> How it works
  -> Rules we must preserve
  -> Failure cases
  -> Tests
  -> What is deferred
```

## Go and domain rules

- Use the Go version in `go.mod`.
- Run `gofmt` on changed Go files.
- Keep domain packages independent of HTTP, databases, etcd, filesystems, and
  Raft library types.
- Keep infrastructure behind project-owned ports.
- Do not expose `raftpb` or `RawNode` through the queue domain API.
- Bound channels, bytes, messages, retries, and concurrent work.
- Do not create unbounded work per partition.
- Pass time and random values inside replicated commands.
- The state machine must not read clocks, randomness, files, or the network.
- Sort map keys before producing deterministic output.
- Do not log payloads, credentials, receipt handles, or idempotency keys.

## Raft host rules

`etcd/raft` returns work through a `Ready` batch. Preserve this order:

```text
save snapshot, entries, and hard state
  -> sync durable data
  -> send dependent Raft messages
  -> apply committed queue commands
  -> complete matching client proposals
  -> call RawNode.Advance
```

Also preserve these rules:

- `RawNode` has one clear owner because it is not thread-safe.
- `RawNode.Propose()` returning `nil` does not mean commit.
- `Ready.Entries` may be uncommitted. Store them, but do not apply them.
- Apply only `Ready.CommittedEntries`.
- Complete a client only after its command result is applied.
- A timeout is an unknown result. The command may still commit.
- Losing the majority stops new commits.
- Raft indexes and queue command indexes are different.
- Reads that need current leader state use a safe ReadIndex flow.

## Durability and recovery rules

The recovery authority is:

```text
valid Raft snapshot
  + durable Raft hard state
  + checksum-valid Raft log suffix
  = recoverable replica
```

- Do not add a second application WAL for the same commands.
- Write durable data before publishing dependent success.
- Use checksums and versioned formats.
- Truncate only a final torn frame with a proven valid boundary.
- Fail closed on corruption before the tail.
- Poison a writer after an uncertain write or sync failure.
- Validate queue, generation, partition, group, replica, and volume identity.
- During recovery, apply only committed entries.
- Keep uncommitted suffixes invisible and replaceable.
- Publish snapshots with the required file sync, atomic rename, and directory
  sync steps.
- Do not reclaim WAL history until snapshot coverage and follower repair are
  both safe.
- Never claim stronger power-loss safety than the sync operations provide.

## Control-plane rules

- Keep PostgreSQL transactions short.
- Do not hold a transaction across network or filesystem work.
- Commit metadata and its outbox event in the same transaction.
- Use PostgreSQL logical replication. Do not add provisioning polls.
- etcd projections are monotonic by metadata version.
- Watch consumers use list-at-revision, then watch-from-next-revision.
- Leases and fencing tokens control lifecycle work, not Raft leadership.
- Existing quorate partitions continue during control-plane loss.

## Tests

Test observable guarantees, not private method structure.

Every new invariant needs a success test, a failure test, and a restart test
when durable state is involved. Add an ambiguous-result retry test when a
response can be lost.

Distributed changes should cover:

- leader failure before commit;
- leader failure after commit but before response;
- majority loss and stale leadership;
- follower restart and catch-up;
- torn final write and middle corruption;
- disk write and sync failure;
- snapshot plus retained-log recovery;
- duplicate command identity.

Do not assert ordering unless the contract guarantees it. Use deterministic
clocks and IDs.

## Verification

Run checks for every changed module.

```bash
# Root Go module
go test ./...
go vet ./...

# Accepted consensus proof
cd tools/etcd-raft-proof
go test ./...
go vet ./...

# Historical Dragonboat proof, only when changed
cd ../consensus-proof
go test ./...
go vet ./...

# Java semantic baseline for milestone changes
cd ../..
mvn clean test

git diff --check
```

State clearly when Docker or database integration tests did not run. Do not
report a skipped test as passing.

## Benchmarks

Benchmark changes to fsync, WAL layout, quorum behavior, network batching,
snapshots, recovery, group count, hot-path routing, fairness, or resource use.

Record the environment, exact command, workload, raw results, percentiles,
throughput, interpretation, and limitations under `docs/benchmarks/`.

Do not publish only the best result.

## Repository hygiene

- Preserve unrelated user changes.
- Avoid unrelated cleanup or formatting.
- Do not commit generated files, build output, local data, secrets, or IDE
  state.
- Keep commits focused on one engineering outcome.
- Do not commit, push, tag, or change GitHub state unless the user asks.
- Do not tag an incomplete milestone.
- Update README, roadmap, ADRs, runbooks, diagrams, and guarantees when behavior
  changes.

Before handoff, report changed files, decisions, verification, skipped checks,
remaining limits, and relevant working-tree state.

## Final review

Before calling work complete, answer:

1. What limitation did this solve?
2. What invariant protects correctness?
3. Where is the durable or linearization point?
4. What happens at each crash boundary?
5. What happens after an unknown client result?
6. How are stale actors fenced?
7. Are memory, disk, network, retries, and background work bounded?
8. Do tests exercise the real mechanism?
9. Do the documentation and code agree?
10. What remains deferred?
