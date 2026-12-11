# Replicated journal: design

Status: **P0, P1 and P2 done** (sections 9a-9c); P3 not started. Decisions 1-5 of section 9 were accepted. Goal: a kqm cluster that keeps working and loses no acknowledged
persistent message when a minority of nodes dies, with no shared disk. Today kqm is one writer on one directory;
active/passive failover (`--standby`) needs a shared volume and the volume is a single point of failure.

## 1. Goals and non-goals

Goals
- 3 (or 5) nodes tolerate 1 (or 2) node failures. No split brain. No data loss for acknowledged **persistent** messages.
- Clients keep one address (a load balancer), reconnect after a failover, and see the same semantics as today.
- The existing broker workflows stay as they are: replication lives under the store, not in WSL.
- A single node must keep working exactly as now (cluster mode is opt-in).

Non-goals (v1)
- Scaling writes: one leader serves everything. A cluster is for availability, not throughput (it will be slower than one node: every
  write waits for a quorum).
- Multi-datacenter / WAN tuning. Dynamic membership (nodes are listed in config). Non-persistent messages surviving failover.
- Serving reads from followers.

## 2. What we are replicating (facts from the code)

- `store.DB` is already a state machine over a log: every mutation is one `rec{O,K,V,M,S,X}` appended to a CRC-framed journal, and
  `apply(rec)` updates the in-memory index. Recovery = checkpoint + replay. Replicating that record stream is the natural fit.
- Records are small JSON. Expiry is an **absolute** unix-ms (`X`), so it is mostly deterministic. Values over `InlineMax` are offloaded
  to journal frames; the offset (`loc`) is **node-local**, so replicas cannot share locations, only commands.
- Volatile writes (`SetVolatile`, non-persistent messages) are never journalled. They are not replicated either.
- Ops that **return something derived from state**: `Del`, `Expire`, `Incr`, `LPush/RPush` (new length), `LPop/RPop` (the value),
  `SAdd/SRem/ZAdd/ZRem` (changed?). Today they read the index, then journal, all under one lock. This is the one real refactor.
- State outside kahadb: the **user store (jsondb)**, files in a local directory, used by 4 workflows (11 calls). It must be replicated too or
  users diverge after a failover.
- Broker semantics are not transactional across steps (a workflow is several store ops). A leader crash between two steps leaves a
  half-done operation exactly as a single-node crash does today. Replication adds no new failure class here.

## 3. Options considered

| | how | verdict |
|---|---|---|
| **A. Raft over the command stream** (library) | Raft log carries commands; kahadb is the state machine; snapshot = kahadb checkpoint | **chosen** |
| B. Raft log *is* the kahadb journal | one log on disk, no duplicate write | best end state, invasive; revisit after A works |
| C. Leader + followers, lease in etcd/Consul | simpler replication, external coordinator | two systems to run; 2-node sync stalls when the follower is down, async loses data |
| D. Write Raft ourselves | | no. Consensus bugs are silent data loss |

Library: `hashicorp/raft` (mature, used by Consul/Nomad/Vault; MPL-2.0, file-level copyleft, fine for linking; **confirm licence
policy**) with a WAL log store. `etcd-io/raft` is the alternative (Apache-2.0, lower level: we would own the transport and storage loop).
Recommendation: hashicorp/raft.

## 4. Architecture

```
client -> load balancer -> leader kqm  (REST + STOMP/AMQP/WS/MQTT + workflows + sweeper + bridges)
                              |  every store mutation = Apply(command)
                              v
                          raft log (quorum fsync)  ---->  followers: FSM.Apply -> their own kahadb
```

- **Only the leader runs the broker.** Followers run Raft and apply commands; they serve `/health` as 503 `standby` (the same signal
  HAProxy already uses), so no load-balancer change.
- **Write path.** `DB.write` stops appending locally; in cluster mode it submits a command to Raft and waits for the FSM result.
  Acknowledgement to the client happens after a **quorum has fsynced the Raft log**, which replaces `SyncAlways` as the durability
  rule. The FSM applies the command to the local kahadb with `SyncNever` (the Raft log is the durable copy).
- **Commands carry the leader's time `T`.** The FSM must never read the local clock when applying (expiry checks in `Incr`, `Expire`,
  TTL reads use `T`), or replicas diverge. A debug `StateHash()` over the index lets tests prove replicas are byte-for-byte equal.
- **Ops return results from the FSM** (`ApplyFuture.Response()`), so `LPop` is atomic in the state machine. Reading the head, then
  proposing, would let two concurrent pops return the same message once the lock no longer spans a network round trip.
- **Snapshots.** Raft snapshot = serialised index (strings, lists, sets, zsets) with offloaded values **inlined** (offsets are
  node-local). Reuses the checkpoint writer. A new or lagging follower installs a snapshot, then replays the log tail.
- **Reads** go to the leader only (linearizable via the leader lease / read-index). Followers never serve a read.
- **Leadership change.** The process is crash-only: a node that stops being leader **exits** (supervisor restarts it as a follower);
  a follower becomes active by running the existing startup workflow when it wins an election. This reuses the standby code path and
  avoids tearing down listeners in-process. Fencing: an ex-leader that has not noticed yet cannot commit (Raft rejects it), and its
  sockets die with the process.
- **Users** move from jsondb files into kahadb (`kqm:user:<id>` JSON plus an index set), so they ride the same log. 4 workflows change.
- **Sessions.** Connections and subscriptions are already in kahadb, so they replicate; the new leader's sweeper expires the dead
  leader's connections by missed keepalive (what happens after a restart today). Protocol sockets are lost on failover: clients reconnect.
- **JWT_SECRET** must be identical on all nodes (existing requirement of the HA compose), so tokens stay valid.

## 5. Behaviour on failure (what the operator gets)

| event | result |
|---|---|
| follower dies (3 nodes) | nothing visible; writes continue with 2/3 |
| leader dies | ~election timeout (default 1-2 s, tunable) of unavailability; a follower becomes leader and starts the broker; no acknowledged persistent message lost |
| 2 of 3 nodes down / partition | no quorum: **writes fail** (503); the broker stops serving rather than diverge. This is the price of consistency |
| old leader partitioned, then rejoins | steps down, exits, restarts as follower, catches up |
| non-persistent messages | lost on failover; their ids may remain pending and show as "body gone" (same as a restart today) |
| in flight, unacked messages | redelivered after failover (at-least-once, as today) |

## 6. Costs we accept in v1

- Two logs on disk (Raft log and the kahadb journal): about 2x write volume. Option B removes it later.
- Write latency = one network round trip plus an fsync on a quorum. Expect a few ms on a LAN, so throughput well below single-node.
- 2-node clusters are not supported (quorum is 2): use shared-volume active/passive for two nodes.
- Static membership. Replacing a node = remove/add by an admin command (phase 3).

## 7. Testing (this is most of the work)

1. **Determinism:** run the same random command stream through N FSMs; `StateHash()` equal. Extend the existing randomised model test
   (`TestRandomisedAgainstModel`) to clustered mode.
2. **In-process cluster harness** (3 nodes, fault-injecting transport): partitions, delays, duplicates, kill -9 at random points
   including mid-write and mid-snapshot, clock skew between nodes.
3. **Invariants checked after every run:** no acknowledged persistent message is missing; no message is acked and still pending; replicas
   converge; a minority partition never commits.
4. **Existing suites** (`go test -race ./...` of kahadb, gateway, `smoke.sh`, `durability.sh`) must pass unchanged in single-node mode
   and against a 3-node cluster.
5. Soak: producers and consumers over a cluster while a script kills the leader every 10 s; count loss and duplicates.

## 8. Phases and exit criteria

| phase | work | exit criterion |
|---|---|---|
| P0 | Split every state-returning op into command + deterministic apply-with-result; add `T`; add `StateHash`. Single node only | all current tests green; no behaviour change; model test proves apply determinism |
| P1 | `FSM` + snapshot/restore on hashicorp/raft; in-process 3-node harness with faults | invariants hold over thousands of randomised fault runs |
| P2 | kqm integration: cluster flags (`--cluster-id`, `--peers`, `--raft-addr`), leader-gated startup, crash-only step-down, `/health` role, users into kahadb, `docker-compose.cluster.yml` | kill the leader under load: recovery in seconds, soak test shows zero loss |
| P3 | Operations: add/remove node, snapshot tuning, metrics and a Cluster page in the console, rolling-restart procedure, migration of a single-node directory into a cluster, docs | a node can be replaced without downtime |

Rough size: P0 about 1 week, P1 1-2, P2 1-2, P3 about 1 (one engineer; the estimate carries real uncertainty, mostly in P1's fault testing).

## 9. Decisions needed before P0

1. Library: hashicorp/raft (recommended) or etcd-io/raft? Is an MPL-2.0 dependency acceptable?
2. Are 3-node minimum clusters acceptable (2-node stays shared-volume active/passive)?
3. Is losing non-persistent messages on failover acceptable? (It matches today's restart behaviour.)
4. Is the throughput trade (one leader, quorum latency) acceptable, or is write scaling a requirement? If it is, this design does not solve it.
5. Users into kahadb (4 workflows) as part of P2: agreed?

## 9a. P0 result

- Every write goes through `cmd -> eval -> effects` (`store/command.go`). `eval` is a pure function of (index, cmd); the
  proposer's clock travels in `cmd.T` and expiry is `T + Ttl`. The journal still stores the effect records, so **the on-disk format
  and recovery are unchanged**.
- Ops that return state (`Del`, `Expire`, `Incr`, `LPush/RPush`, `LPop/RPop`, `SAdd/SRem`, `ZAdd/ZRem`) take their result from `eval`.
- `DB.StateHash(now, includeVolatile)` digests the logical state (ignores offsets, journals, expired leftovers).
- `store/determinism_test.go`: two nodes with different journals, inline thresholds and wildly different local clocks run the same 700-command
  random streams (12 seeds, TTLs, volatile writes, incr, all types sharing keys) and must give identical results and hashes, and a node
  recovering from its journal must land on the same durable state. Checked for sensitivity: making `incr` read the local clock makes it fail.
- Unchanged: all earlier store and transition tests, `go test -race`, `durability.sh` (kill -9), `smoke.sh`, benchmarks about 4.2 us/op.
- Open for P1: `eval` is still called by `submit` under `d.mu`. The cluster layer replaces `submit` with propose-and-wait and calls
  `exec` from the FSM; `SetVolatile` replicates its durable `del` half but not its volatile half (decision 3).

## 9b. P1 result: `cluster` package

`cluster.Open(Config)` gives a node: hashicorp/raft v1.8 (bolt log and stable store, file snapshots, TCP transport or an injected
one) with the kahadb store as the state machine. `Node.DB` is an ordinary `*store.DB`; writes on it are proposed to the log.

- **Write path.** `DB.SetProposer` switches the store to replicated mode: `submit` marshals the command with the proposer's clock and calls
  `raft.Apply`; every node (leader included) runs `ApplyCommand` and the leader returns the state machine's own answer, so `LPop`,
  `Incr`, `Del` and the rest return what the replicated state decided. Deterministic errors (`ErrNotInteger`) survive replication.
- **Clock.** `ApplyCommand` clamps command time to the highest seen, in log order, so a new leader with a slow clock cannot resurrect
  expired keys, and all replicas compute the same value.
- **Snapshots.** `SnapshotBytes` / `RestoreFrom`: one JSON line per record, large values inlined, volatile values and entries expired as
  of the command clock left out. Verified by a round-trip test against differently laid-out nodes, including a restart of the restored node.
- **State machine directory is disposable.** `fsm/` is wiped on every start and rebuilt from the Raft snapshot plus log; replaying
  the log on a surviving copy would apply entries twice. It runs with `SyncNever`; the Raft log is the durable copy.
- **Volatile values stay on the leader.** A command touching a volatile key runs locally and is never proposed; `SetVolatile` proposes
  only the delete of a durable value it replaces (otherwise the old durable value would resurrect on failover).
- **Errors callers must distinguish.** `ErrNotLeader{Leader}`: refused, nothing written, safe to retry elsewhere. `ErrOutcomeUnknown`:
  leadership was lost while the write was in flight; it may still commit, so a caller that cannot tolerate a duplicate must check first.
- **Readiness.** After winning an election the node runs a Raft barrier before `IsLeader()` is true, so its first answer reflects every
  acknowledged write of the previous leader.

Test harness (`cluster/harness_test.go`): real Raft and bolt logs, in-memory transport that can be cut, nodes killed and restarted on
their directories. Tests (all with `-race`):

| test | shows |
|---|---|
| `TestReplicatesToAllNodes` | every data type reaches all nodes; identical state hashes |
| `TestFollowerRefusesWrites` | `ErrNotLeader` names the leader |
| `TestResultsComeFromTheStateMachine` | pop/incr/del results and deterministic errors replicate correctly |
| `TestLeaderFailoverKeepsAcknowledgedWrites` | kill the leader; the new one has all 100 acknowledged writes; the old one rejoins and converges |
| `TestMinorityPartitionCannotCommit` | a cut-off leader acknowledges nothing, the majority keeps committing, the unacknowledged write is gone after healing |
| `TestSnapshotRestartAndCatchUp` | log compaction, a follower catching up by snapshot, offloaded values, a whole-cluster restart from disk |
| `TestVolatileValuesStayOnTheLeader` | volatile values are not replicated and do not resurrect replaced durable values |
| `TestChaosKeepsAcknowledgedWrites` | random kills, restarts, partitions under concurrent producers, consumers and a counter: no acknowledged push lost, nothing delivered twice, counter exact up to unknown outcomes, replicas identical |

Sensitivity check: making the state machine drop one command in 97 fails the replication and chaos tests with "replicas diverged".

Not covered yet: message loss, duplication and reordering at the transport level (the in-memory transport only cuts links); crashes in
the middle of a disk write (a node here is shut down, not killed); clock skew between processes; large snapshots; membership changes.

## 9c. P2 result: kqm integration

- **Flags** `--cluster-id`, `--peers`, `--raft-bind`, `--cluster-dir` (env `KQM_*`). `kahadb.UseDB` hands the replicated store to every `kahadb/*` workflow step.
- **Leader gate** (`joinCluster` in `kqm/cmd/api/main.go`): 503 `standby` on the REST port until elected, then the unchanged startup workflow; leadership
  lost for 1 s means `exit(75)` and a supervisor restart (crash-only, as designed).
- **Users moved into the store** (`kqm:user:<name>`): `connection/open`, `user/password`, `bootstrap/seed_user`, `health` no longer use jsondb. `seed_user` copies an
  account from an old jsondb store when `JSONDB_PATH` is set (tested: the old hash wins over a new env password).
- **Deployment:** `docker-compose.cluster.yml` and `haproxy.cluster.cfg` (health-check based routing), port 7000 exposed.
- **Test:** `packages/broker/scripts/cluster.sh`: three processes, kill -9 the leader twice; checks election, 503 on followers, a password changed after start
  surviving both failovers (and the old one rejected), 5 then 8 acknowledged messages intact, a killed node rejoining as a follower. Single-node `durability.sh`
  and `smoke.sh` still pass.
- **Bug found by the chaos test on the way:** a `raft.Apply` future can stay unanswered if the node shuts down while the entry is queued, which hung a writer for
  minutes. `Node.wait` now bounds every wait (shutdown, or 3x ApplyTimeout) and reports `ErrOutcomeUnknown`.
- **Open for P3:** console Cluster page, `/api/admin/cluster`, adding and removing nodes, metrics, migrating a populated single-node data directory (messages, not just
  users) into a cluster, TLS on the raft port, a rolling-restart procedure.

## 9d. Operations (P3 part 1)

- **Membership:** `cluster.Node.AddNode` (non-voter) / `PromoteNode` / `RemoveNode` / `TransferLeadership`; `Config.Join` starts a node without bootstrapping. `RemoveNode`
  refuses the serving leader and shrinking below `MinVoters` (3). Tests: `TestAddPromoteRemoveNodes`, `TestTransferLeadership`; end to end over TCP with real processes.
- **Info:** `Node.Info()` and the console Cluster page (role, term, indexes, members, Raft internals). `store.Settings()` for the store's configuration.
- **Bugs found while testing this:** housekeeping (purge expired, checkpoint) used the node's wall clock, so a replica ahead of the proposer could drop an entry that was still
  live at command time and diverge; it now runs on the replicated command clock (`maxT`). `AppliedIndex` is Raft's "handed to the state machine", not "applied".
- **Still open:** per-follower replication lag (not exposed by hashicorp/raft), TLS on the raft port, a rolling-restart helper, migrating a populated single-node directory into a cluster.

## 10. Risks

- **Silent divergence** from any non-deterministic apply (clock, map iteration order, random ids generated inside the FSM). Mitigation: `StateHash`
  in every test, ids generated before the command is proposed.
- **Snapshot size and time** for a large backlog (the index is in memory). Mitigation: incremental checkpoints are phase 3 work; document a memory sizing rule.
- **Half-applied broker operations** across a failover: unchanged from today, but easier to hit; the redelivery and "body gone" handling already cover it.
- **Operational complexity**: peers, ports, certificates (Raft transport should use mTLS in anything but a trusted network).
