# std-kahadb

An embedded, crash-safe storage engine for Kuetix, modelled on ActiveMQ's **KahaDB**.
No server, no network: it lives in the process and a directory.

```
db-00000001.log   journal: checksummed frames, one per mutation, written before it is applied
db-00000002.log   ... rotated at KAHADB_MAX_FILE_MB
index.ckpt        checkpoint: the index + the journal position to replay from
LOCK              one process owns the directory (flock)
```

| KahaDB | here |
|---|---|
| Data files (journal) | `db-N.log`, CRC32C-framed records, rotation |
| BTree index | in-memory maps: strings, lists, sets, sorted sets |
| Message bodies in the journal, index holds locations | string values above 1 KiB stay **only** in the journal; the index keeps `(file, offset, len)` and reads them on demand |
| Checkpoint | `index.ckpt` written atomically (tmp + fsync + rename) every 30 s / 20 000 ops and on shutdown |
| Journal GC | a file is deleted once it is behind the checkpoint **and** no live value points into it |
| Recovery | load checkpoint, replay the tail; a torn final frame is truncated, damage in an older file is an error (never silently skipped) |
| Non-persistent messages | `kv.SetVolatile`: memory only, never journalled |

## Use from WSL

```wsl
import kahadb
action kahadb/list.LPush(key: "q:orders", value: $id) as pushed
action kahadb/list.RPop(key: "q:orders") as popped        // {found, value}; empty is not an error
action kahadb/kv.Get(key: "k") as v                       // {found, value}
```

| group | transitions |
|---|---|
| `kv` | `Set(key,value,ttlSeconds)` `SetVolatile` `Get` `Exists` `Del` `Expire` `Incr` `Decr` `IncrBy` |
| `list` | `LPush` `RPush` `LPop` `RPop` `LRange` `LLen` (`LPush`+`RPop` = FIFO queue) |
| `set` | `SAdd` `SRem` `SMembers` `SCard` `SIsMember` |
| `zset` | `ZAdd` `ZRem` `ZScore` `ZRange` `ZCard` |
| `db` | `Stats` `Checkpoint` `PurgeExpired` |

Reads of absent data answer `found: false` instead of failing the step. `LRange`, `SMembers`
and `ZRange` answer the plain list, so `foreach x in <<alias>>` works directly.
`Del` removes a key of any type.

Configuration (environment): `KAHADB_DIR` (default `./data/kahadb`), `KAHADB_SYNC`
(`interval` default | `always` | `never`), `KAHADB_MAX_FILE_MB` (default 16).
Call `modules.Shutdown()` on exit to checkpoint.

From Go: `github.com/kuetix/std-kahadb/store` (`store.Open(store.Options{Dir: …})`), no Kuetix dependency.

## Durability, precisely

- `interval` (default): every mutation reaches the OS before the call returns, and is fsync'd within
  100 ms. A **process crash or `kill -9` loses nothing**; a **power loss or kernel panic can lose the
  last ~100 ms**. Use `always` to fsync every mutation (slower, nothing acknowledged is ever lost).
- Operations are linearised by one lock; a multi-step workflow is **not** a transaction.
- One process per directory. This is a single-node store: no replication, no clustering. `Options.LockWait` / `KAHADB_LOCK_WAIT` lets a second process wait for the lock instead of failing, which is the building block of active/passive failover (see kqm's README).
- Memory holds the index (keys, list/set/zset members and values up to 1 KiB). Very large numbers of
  small keys are memory-bound.
- Cost: about 4 µs per queue push+pop on a laptop (`go test -bench . ./store`).

## Tested

`go test -race ./...` covers every type, TTL with a fake clock, reopen, crash-by-directory-copy,
a torn tail, a flipped bit in the tail and in an older file, checkpoint + GC with live references,
volatile keys, the directory lock, concurrent producers/consumers with no loss or duplication, and a
randomised model check across restarts, checkpoints and crashes.

## Replication (`cluster`)

`cluster.Open` runs a store as a Raft replica (hashicorp/raft). Design, results and limits: `DESIGN-REPLICATION.md`. Not wired into kqm yet (phase P2).
Dependencies added: `hashicorp/raft` and `raft-boltdb` (MPL-2.0), `go-hclog` and `bbolt` (MIT), others transitive; list them in a
third-party licences file before shipping a binary.
