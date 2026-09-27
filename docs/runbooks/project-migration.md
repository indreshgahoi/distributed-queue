# Machine Migration and Project Handoff

## Purpose

This guide moves the project to another machine without losing source code,
architecture decisions, milestone context, or the ability to reproduce the
development environment.

The GitHub repository is the durable handoff point:

```text
https://github.com/indreshgahoi/distributed-queue
```

The local directory name does not matter. Use `distributed-queue` on the new
machine. The old local directory may still be named `distributed-queue-java`.
That name is not the repository identity.

## 1. What GitHub preserves

After the current branch is pushed, a normal clone preserves:

- all tracked source code and tests;
- Git commit history and release tags;
- ADRs, architecture designs, diagrams, runbooks, and benchmark results;
- `AGENTS.md`, which explains how future coding agents should work;
- Maven and Go dependency versions;
- Dockerfiles and Compose definitions;
- GitHub issues and milestones because they belong to the remote repository.

Git does **not** preserve:

- Docker volumes or running containers;
- local PostgreSQL, etcd, queue-node, or experimental Raft data;
- ignored IDE files, Maven targets, Go build caches, or downloaded images;
- GitHub CLI login, Git credentials, SSH keys, or signing keys;
- environment variables, shell profiles, or machine-wide tool settings;
- Codex conversation history that is not written into repository documents.

No project secret is required from the old machine. Compose passwords in this
repository are development-only values. Do not reuse them outside local
development.

## 2. Durable project context

Read these files in this order after cloning:

1. [`AGENTS.md`](../../AGENTS.md) — project goal, workflow, and correctness
   rules for coding agents.
2. [`README.md`](../../README.md) — current capabilities, non-guarantees, and
   quick start.
3. [Delivery plan](../distributed-queue-delivery-plan.md) — completed and
   pending milestones.
4. [Target architecture](../distributed-queue-target-architecture.md) — where
   the system is going.
5. [Control-plane RFC](../architecture/Control_Plane_Architecture_RFC.md) —
   PostgreSQL, outbox CDC, and etcd responsibilities.
6. [Data-plane RFC](../design/Data_Plane_Architecture_RFC.md) — partition,
   state-machine, consensus, storage, and routing responsibilities.
7. [ADR 0033](../adr/0033-accept-etcd-raft-core.md) — why etcd/raft is the
   accepted consensus core.
8. [G2.1 design](../design/g2.1-durable-single-group-host.md) and
   [ADR 0034](../adr/0034-durable-ready-batch-boundary.md) — the proposed next
   implementation boundary.

### Project goal

Build a real, multi-tenant distributed queue one safe step at a time. The
project should teach durable distributed-system design and demonstrate
Principal Engineer-level reasoning. It should not collect features merely
because another queue product has them.

Every milestone must answer:

> What real limitation of the current system does this solve?

### Current authority model

```text
PostgreSQL
  durable metadata authority

PostgreSQL outbox + CDC projector
  publishes metadata changes without polling

etcd
  rebuildable coordination and routing view

Partition Raft group
  target message ordering and commit authority
```

PostgreSQL and etcd are not message commit authorities. A partition's Raft
group will provide that authority.

### Runtime direction

- All new target-runtime work is written in Go.
- Java 21 remains temporarily as a queue-semantics, storage, recovery, and
  benchmark reference.
- Do not add new distributed features to Java.
- Do not remove the Java baseline without a separately reviewed decision.
- The accepted consensus dependency is `go.etcd.io/raft/v3 v3.7.0`.
- Dragonboat v4 remains isolated experimental evidence. It is not the target
  production dependency.

### Current milestone boundary

G1.1 is complete. It selected etcd/raft and proved its deterministic core
behavior with memory storage.

G2.1 is the proposed next milestone. Its design exists, but implementation has
not started and is not approved merely by this handoff document.

G2.1 will build one durable Raft group on three nodes. The host must join disk,
network, committed apply, and client completion around `RawNode`.

The central order is:

```text
save snapshot, entries, and hard state
  -> sync durable data
  -> send dependent Raft messages
  -> apply committed queue commands
  -> complete client proposals
  -> call RawNode.Advance
```

The proposed design deliberately defers multi-group scheduling, group commit,
automatic provisioning, remote snapshot installation, WAL reclamation,
dynamic membership, learner promotion, and the public multi-partition gateway.

Before implementation, review these three choices:

1. Sync each durable `Ready` batch first, then optimize from benchmark data.
2. Retain all Raft WAL history until remote snapshot installation is safe.
3. Give the single G2.1 `RawNode` one owner goroutine; add shared scheduling in
   the later multi-group milestone.

## 3. Repository map

| Path | Purpose |
|---|---|
| `cmd/metadata-api` | Go metadata write API |
| `cmd/coordination-projector` | PostgreSQL logical-replication to etcd projector |
| `internal/controlplane` | Go control-plane domain, application, ports, and adapters |
| `internal/dataplane` | Deterministic Go queue state machine and consensus boundary |
| `tools/etcd-raft-proof` | Accepted etcd/raft core proof and lower-bound benchmark |
| `tools/consensus-proof` | Deferred Dragonboat experimental three-node queue |
| `queue-core` | Java local queue, WAL, snapshot, and recovery reference |
| `metadata-service` | Java metadata and placement reference |
| `queue-node` | Java queue-node and follower-storage reference |
| `queue-gateway` | Java stable customer endpoint reference |
| `queue-benchmarks` | Java JMH benchmarks and historical evidence |
| `docs/adr` | Architectural decisions |
| `docs/design` | HLD, LLD, and milestone designs |
| `docs/benchmarks` | Checked-in raw results and interpretations |
| `docs/runbooks` | Local and experimental operating instructions |

There are three Go modules:

```text
./go.mod
./tools/etcd-raft-proof/go.mod
./tools/consensus-proof/go.mod
```

Run checks in each module separately. The root `go test ./...` does not enter
the two nested tool modules.

## 4. Git and GitHub state

At the time of this handoff:

- repository: `indreshgahoi/distributed-queue`;
- default branch: `main`;
- remote name: `origin`;
- latest release tag: `v0.29.0`;
- commits after `v0.29.0` contain the Go consensus evaluation and target
  runtime decision;
- no new tag should be created for the proposed G2.1 design;
- GitHub issue
  [#8](https://github.com/indreshgahoi/distributed-queue/issues/8) is the open
  architecture delivery tracker.

The GitHub milestones named v0.30 through v0.33 describe the older Java
delivery sequence. Treat them as historical planning until they are explicitly
reconciled with the active Go G2.1 through G5 plan in the delivery document.
Do not infer the active implementation order from milestone names alone.

Useful checks:

```bash
git remote -v
git status --short --branch
git log --oneline --decorate -10
git tag --sort=-version:refname | head
gh repo view --json nameWithOwner,url,defaultBranchRef
gh issue view 8 --repo indreshgahoi/distributed-queue
```

## 5. Required software on the new machine

Install:

| Tool | Required version or rule |
|---|---|
| Git | A current supported release |
| Go | Exactly `1.27.1`, as pinned by all three `go.mod` files |
| JDK | Java 21 |
| Maven | Maven 3; use a current 3.9 release when possible |
| Docker | Docker Engine or Docker Desktop |
| Compose | Docker Compose v2, invoked as `docker compose` |
| curl | Used by smoke-test commands |
| GitHub CLI | Optional, needed for issue and repository management |

The Docker builds pin Go 1.27.1 and use Maven 3.9.11 with Temurin 21. Host Go,
Java, and Maven are needed only for direct local builds and tests.

Verify the toolchain before running tests:

```bash
git --version
go version
java -version
mvn -version
docker version
docker compose version
```

`go version` must report `go1.27.1`. Both `java -version` and the Java line in
`mvn -version` must report Java 21. It is possible for `java` to use Java 21
while Maven silently uses an older `JAVA_HOME`.

On Linux, correct Maven's JDK selection before testing if needed:

```bash
export JAVA_HOME=/path/to/jdk-21
export PATH="$JAVA_HOME/bin:$PATH"
mvn -version
```

Do not copy the old machine's Go binary, Snap installation, Maven cache, or
JDK directory. Install clean tools and let dependency managers restore caches.

### MacBook Pro M5 setup

The target machine uses Apple Silicon. Its native architecture is `arm64`.
Install ARM-native tools instead of copying Linux binaries or installing Intel
`x86_64` builds.

Confirm the machine architecture:

```bash
uname -m
```

Expected output:

```text
arm64
```

Install Apple's command-line developer tools first:

```bash
xcode-select --install
```

Install [Homebrew](https://brew.sh/) using its official instructions. Then
install the general development tools:

```bash
brew install git gh maven
brew install --cask temurin@21
```

Install the exact ARM64 Go 1.27.1 release from
[go.dev/dl](https://go.dev/dl/), or use a version manager that can select that
exact version. A normal `brew install go` may install a newer release and does
not satisfy this repository's exact toolchain check. The official installer is
named `go1.27.1.darwin-arm64.pkg` and requires macOS 13 or later.

Make Java 21 visible to Maven:

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 21)"
export PATH="$JAVA_HOME/bin:$PATH"
java -version
mvn -version
```

Add the two `export` lines to `~/.zshrc` only after the commands work in the
current terminal. Both version commands must report Java 21.

Install [Docker Desktop for Mac with Apple silicon](https://docs.docker.com/desktop/setup/install/mac-install/).
Docker Desktop includes Docker Compose v2. Start Docker Desktop once before
running repository commands, then verify:

```bash
docker version
docker compose version
docker run --rm alpine:3.22 uname -m
```

The last command should normally report `aarch64`. Rosetta is not required for
the repository's source code. Do not enable Intel emulation unless Docker
reports that a specific third-party image has no ARM64 variant.

For this multi-service project, start Docker Desktop with at least 6 CPU cores,
8 GiB of memory, and 20 GiB of free disk space when the machine has enough
resources. These are development recommendations, not runtime guarantees.

Recommended Git settings on macOS:

```bash
git config --global core.autocrlf input
git config --global init.defaultBranch main
```

The default macOS filesystem is usually case-insensitive. Do not create source
files that differ only by letter case.

### Moving data from Linux to Apple Silicon

Do not copy Linux Docker Desktop internals, Docker image layers, Maven caches,
Go caches, or installed binaries to the Mac.

Prefer a fresh local environment. If PostgreSQL data matters, use the logical
`pg_dump` files described later in this guide. A logical dump is safer across
operating systems and CPU architectures than copying a raw PostgreSQL volume.

Do not treat raw Java queue-node or experimental Dragonboat volume archives as
a portable Linux-to-Mac backup. This learning repository has no supported
cross-platform restore contract for those files. Keep the old machine until
the new environment and any required logical database restore are verified.

Historical benchmark results were captured on their recorded environments.
Do not compare an M5 result directly with an x86 Linux result and attribute the
difference only to a code change. Record `darwin/arm64`, the M5 model, Docker
Desktop mode, CPU allocation, memory allocation, filesystem, and power mode in
every new benchmark report.

## 6. Clone and restore source context

Authenticate first if the repository is private or if the new machine will
push changes:

```bash
gh auth login
gh auth status
git config --global user.name "Your Name"
git config --global user.email "your-email@example.com"
```

Clone and verify:

```bash
git clone https://github.com/indreshgahoi/distributed-queue.git
cd distributed-queue
git switch main
git pull --ff-only
git remote -v
git status --short --branch
```

Expected result: branch `main` tracks `origin/main` and the working tree is
clean.

The repository has no Git submodules and does not require Git LFS. Go and Maven
will download dependencies from their lock and build files.

## 7. Build and verification after cloning

Run the source checks first:

```bash
go test ./...
go vet ./...

cd tools/etcd-raft-proof
go test ./...
go vet ./...

cd ../consensus-proof
go test ./...
go vet ./...

cd ../..
mvn clean test
git diff --check
```

Testcontainers-based integration tests need a working Docker daemon. If Docker
is unavailable, report those tests as skipped rather than passed.

Then smoke-test the active Go control plane:

```bash
docker compose -f compose.go.yaml up --detach --build
docker compose -f compose.go.yaml ps
curl --fail http://localhost:18080/health/ready
```

Create a sample queue:

```bash
curl --request POST \
  http://localhost:18080/v1/tenants/acme/queues \
  --header 'Content-Type: application/json' \
  --header 'Idempotency-Key: migration-smoke-001' \
  --data '{"name":"migration-smoke","partitionCount":4}'
```

Inspect the etcd projection:

```bash
docker compose -f compose.go.yaml exec etcd \
  /usr/local/bin/etcdctl get /dq/v1/projections/current/queues/ --prefix
```

Stop while preserving volumes:

```bash
docker compose -f compose.go.yaml down
```

The full Java reference stack and the experimental three-node Raft proof have
separate instructions:

- [Local development runbook](local-development.md)
- [Experimental G2 cluster runbook](g2-experimental-cluster.md)

## 8. Local data: migrate or recreate

### Recommended: recreate development data

The checked-in tests, designs, and benchmark evidence are the important project
state. Local Compose data is disposable development state. The safest move is:

1. push every source change;
2. clone the repository on the new machine;
3. create fresh Compose volumes;
4. rerun smoke tests with new sample queues;
5. keep the old machine untouched until validation is complete.

This avoids carrying stale node identity, volume ownership, logical-replication
slots, or experimental Raft state into a different host.

### If local data must be retained

Treat each Compose stack independently:

| Compose file | Data |
|---|---|
| `compose.yaml` | Java PostgreSQL metadata plus three queue-node volumes |
| `compose.go.yaml` | Go PostgreSQL metadata/outbox plus etcd projection |
| `compose.g2.yaml` | Three experimental Dragonboat replica volumes |

Do not copy only one queue-node volume or only PostgreSQL and assume that the
result is a consistent distributed backup. These development stacks do not yet
provide a coordinated production backup protocol.

For the Go control plane, PostgreSQL is the durable metadata authority. etcd is
a rebuildable projection. A PostgreSQL logical backup is the most important
artifact:

```bash
mkdir -p ../distributed-queue-migration-backup

docker compose -f compose.go.yaml exec -T postgres \
  pg_dump -U queue -d distributed_queue -Fc \
  > ../distributed-queue-migration-backup/go-control-plane.dump
```

For the Java reference metadata database:

```bash
docker compose exec -T postgres \
  pg_dump -U queue -d queue_metadata -Fc \
  > ../distributed-queue-migration-backup/java-metadata.dump
```

Also record the images and volume names before leaving the old machine:

```bash
docker compose -f compose.go.yaml images
docker compose -f compose.go.yaml config --volumes
docker compose -f compose.g2.yaml config --volumes
docker compose config --volumes
docker volume ls
```

If queue or Raft volume contents matter, stop writers cleanly and archive every
related volume as one migration set. Keep that set outside the Git repository.
Raw volume restore is platform- and image-version-sensitive, so validate it on
the new machine before deleting the original host.

Never commit database dumps, Raft data, queue payloads, credentials, or volume
archives to GitHub.

## 9. Optional offline Git backup

GitHub is the primary handoff. For a second, offline copy containing all local
branches and tags:

```bash
git bundle create ../distributed-queue.bundle --all
git bundle verify ../distributed-queue.bundle
sha256sum ../distributed-queue.bundle \
  > ../distributed-queue.bundle.sha256
```

Restore it with:

```bash
git clone /path/to/distributed-queue.bundle distributed-queue
cd distributed-queue
git remote add origin https://github.com/indreshgahoi/distributed-queue.git
git fetch origin --tags
```

Store the bundle and checksum outside the repository. The bundle does not
include GitHub issues, milestones, Docker volumes, or untracked files.

## 10. IDE and Codex setup

The `.idea` directory and old `distributed-queue-java.iml` file are ignored on
purpose. Do not migrate them. Import the cloned repository as a new project.

For IntelliJ IDEA:

1. select Go SDK 1.27.1;
2. select JDK 21 for Maven and the Java modules;
3. reload all three Go modules if working in the proof directories;
4. reload the Maven parent project from `pom.xml`;
5. confirm Maven's runner JRE is JDK 21.

For a new Codex task, ask it to read `AGENTS.md` before acting. A useful resume
prompt is:

```text
Read AGENTS.md, README.md, docs/distributed-queue-delivery-plan.md,
ADR 0033, the G2.1 design, and ADR 0034. Reconstruct current versus target
behavior. G2.1 is proposed but not implemented. Continue the design review in
simple English and do not implement until I explicitly approve it.
```

Conversation memory is convenient, but repository documents and tests are the
project authority.

## 11. Migration completion checklist

Before leaving the old machine:

- [ ] `git status` contains no work that should be preserved but is untracked.
- [ ] all intended changes are committed and pushed to `origin/main`;
- [ ] `git rev-parse HEAD` equals `git rev-parse origin/main`;
- [ ] GitHub shows the latest commit, branches, tags, issues, and milestones;
- [ ] any required database or volume backup is stored outside the repository;
- [ ] no secret or customer payload was added to Git;
- [ ] the old machine remains available until the new-machine smoke test passes.

On the new machine:

- [ ] repository clone is clean and tracks `origin/main`;
- [ ] `uname -m` reports `arm64`;
- [ ] Go reports 1.27.1;
- [ ] Java and Maven both report Java 21;
- [ ] Apple Silicon Docker Desktop and Compose v2 work;
- [ ] a test container reports `aarch64` without Intel emulation;
- [ ] root Go tests and vet pass;
- [ ] etcd/raft proof tests and vet pass;
- [ ] Dragonboat experimental tests and vet pass, or the reason is recorded;
- [ ] Java regression passes, including Docker-backed tests;
- [ ] Go control-plane Compose health and projection smoke tests pass;
- [ ] the G2.1 design status is understood before new implementation begins.

Only after these checks pass should the old machine or its local volumes be
removed.
