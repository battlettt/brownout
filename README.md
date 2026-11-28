# brownout

[![ci](https://github.com/battlettt/brownout/actions/workflows/ci.yml/badge.svg)](https://github.com/battlettt/brownout/actions/workflows/ci.yml)
[![proving-ground](https://github.com/battlettt/brownout/actions/workflows/proving-ground.yml/badge.svg)](https://github.com/battlettt/brownout/actions/workflows/proving-ground.yml)

A small key-value database, written from scratch in Go, that survives being
killed or unplugged in the middle of a write.

When brownout says a write is saved, it is on disk. If the process is killed,
or the machine loses power, at any instant, the database reopens with every
saved write intact and nothing corrupt. That is the whole point of the project,
so it is tested by doing exactly that, thousands of times, and checking every
byte afterwards.

It speaks the Redis protocol, so `redis-cli`, `redis-benchmark` and any Redis
client library work against it.

```bash
go install github.com/battlettt/brownout/cmd/brownout@latest
brownout serve -dir ./data            # listens on 127.0.0.1:6380
redis-cli -p 6380 SET greeting hello  # +OK means fsynced
redis-cli -p 6380 GET greeting
```

## The proof

<!-- results:crash -->
| Harness | Crashes | Acknowledged writes checked | Lost or corrupt |
|---|---:|---:|---:|
| SIGKILL a real process (Linux, ext4) | 500 | 2,252,637 | **0** |
| Simulated power loss | 25,000 (+3,703 during recovery) | 17,899,388 | **0** |

- SIGKILL run: 212 rounds also got a torn record appended to the newest log
  (202,370 bytes of garbage in total); recovery skipped exactly the injected
  bytes every time. Recovery took 5.2 ms at the median and
  74 ms at worst. 8,112,394 table entries were
  re-checksummed after the kills.
- Power-loss run: unsynced data was dropped 4,270 times, cut short
  3,213 times and torn with garbage 2,133 times;
  61,465 unsynced directory changes were lost. Across the run the
  database did 173,924 flushes and 61,039 compactions, so cuts landed
  inside both.
- 3,577 writes that were in
  flight at the moment of the crash turned out to be on disk anyway. That is allowed (the caller never
  heard OK), and the checker then holds the database to them as well.
<!-- /results:crash -->

Every number above comes from the
[proving-ground workflow](.github/workflows/proving-ground.yml) on a GitHub
Actions Linux runner. The raw JSON is in [`docs/results/`](docs/results/), and
[`docs/crash-testing.md`](docs/crash-testing.md) explains how each check works.

Two harnesses, because "crash" means two different things:

- **SIGKILL, a real process on a real disk.** A child process writes as fast as
  it can from 8 goroutines and prints a line for every write the database
  acknowledges. The parent kills it with `SIGKILL` at a random moment, sometimes
  appends a half-written record to the newest log file (random bytes, zeros, a
  record that promises more bytes than follow, or one with a bad checksum),
  reopens the database and checks it. Then it does it again on the same
  directory.
- **Power loss, a simulated disk.** `SIGKILL` cannot lose data the kernel has
  already accepted, so it says nothing about the power going out. For that, the
  database runs on [`CrashFS`](vfs/crashfs.go), an in-memory filesystem that
  cuts the power at a random filesystem call. Afterwards, anything not fsynced
  may be gone, partly there, or there with garbage on the end, and unsynced
  directory changes (creating, renaming, deleting files) survive as a random
  subset, which is the worst case POSIX allows. The power is also cut during
  recovery itself, 15% of the time.

After every crash, the checker regenerates what each key should hold from the
workload's seed and compares byte for byte. A key may hold the result of its
last acknowledged write, or of the one write per worker that was in flight when
the crash hit. Anything else, including a missing key, an old value, or a
single wrong byte, is a failure. Then every checksum in every table file is
verified.

**A harness that never fails proves nothing**, so CI also runs
[`scripts/mutate.py`](scripts/mutate.py), which breaks the engine on purpose
eight different ways (skip the log fsync, skip a directory fsync, delete an old
log too early, and so on) and requires the crash test to catch each one.

<!-- results:mutations -->
| Deliberate bug | Result | How the harness noticed |
|---|---|---|
| commit does not fsync the log | caught | `round 1 (seed 1): key "w02/k000132": want "e=1 w=2 n=509" (296 bytes), got <absent> (worker 2 last acked n=509 in epoch 1)` |
| new log's directory entry not fsynced before use | caught | `round 17 (seed 1): key "w01/k000063": want "e=17 w=1 n=78" (124 bytes), got "e=16 w=1 n=18" (238 bytes) (worker 1 last acked n=78 in epoch 17)` |
| table file contents not fsynced | caught | `round 1: recovery failed: opening level-0 table 59: sstable: corrupt: bad magic` |
| new tables' directory entries not fsynced before the manifest names them | caught | `round 409: recovery failed: opening level-0 table 24970: /data/024970.sst: file does not exist` |
| manifest temp file not fsynced before rename | caught | `round 1: recovery failed: sstable: corrupt: manifest length mismatch` |
| manifest rename not made durable | caught | `round 1: recovery failed: opening level-0 table 42: /data/000042.sst: file does not exist` |
| old log deleted before the manifest stops needing it | caught | `round 5 (seed 1): key "w00/k000006": want "e=5 w=0 n=37" (274 bytes), got "e=3 w=0 n=13" (259 bytes) (worker 0 last acked n=65 in epoch 5)` |
| recovery creates the new log before recording it in the manifest | caught | `round 44: recovery failed: sstable: corrupt: log 2633 is not the newest but has 48 unreadable bytes (checksum mismatch at offset 11464)` |

**8/8 mutations caught.**
<!-- /results:mutations -->

## Speed

<!-- results:bench -->
| Workload | brownout | bbolt | sqlite | pebble |
|---|---:|---:|---:|---:|
| durable put, 1 writer | 2.7k/s (p99 541 us) | 2.5k/s (p99 781 us) | **4.0k/s (p99 588 us)** | 3.2k/s (p99 424 us) |
| durable put, 32 writers | 26.0k/s (p99 1.4 ms) | 2.7k/s (p99 14.0 ms) | 4.7k/s (p99 32.2 ms) | **42.8k/s (p99 1.3 ms)** |
| bulk load, batches of 1000 | 237.0k/s | 16.2k/s | 11.2k/s | **391.7k/s** |
| write amplification, bulk load | 4.0x | n/a | n/a | n/a |
| random get, 8 readers | **1.36M/s** | 703.0k/s | 80.0k/s | 197.4k/s |
| full scan | 5.17M/s | **27.45M/s** | 1.58M/s | 7.77M/s |
| disk after bulk load | 57.7 MB | 112.4 MB | 66.7 MB | 54.6 MB |

Bold is the fastest. 4-CPU GitHub Actions runner, linux/amd64, go1.26.11, 16-byte keys, 100-byte values, measured 2026-11-28. Every write in every engine is durable: brownout fsyncs each commit, bbolt each transaction, SQLite runs WAL mode with `synchronous=FULL`, Pebble writes with `pebble.Sync`. bbolt's 32-writer run uses its own group commit (`DB.Batch`).

Over the network with `redis-benchmark` (50 clients, 100-byte values, 1M random keys), against real Redis configured to fsync every write (`appendonly yes`, `appendfsync always`):

| | brownout | Redis, fsync every write |
|---|---:|---:|
| SET, pipeline 1 | 49.0k/s (p99 3.071 ms) | 50.9k/s (p99 1.559 ms) |
| GET, pipeline 1 | 103.6k/s (p99 0.543 ms) | 122.6k/s (p99 0.279 ms) |
| SET, pipeline 16 | 267.4k/s (p99 11.791 ms) | 322.1k/s (p99 4.343 ms) |
| GET, pipeline 16 | 754.7k/s (p99 4.695 ms) | 1.06M/s (p99 0.967 ms) |
<!-- /results:bench -->

## How it works

```
 SET k v ─▶ commit queue ─▶ write-ahead log ──fsync──▶ "+OK"
                │                (one fsync per group)
                ▼
            memtable (skiplist, in memory)
                │ full at 4 MiB
                ▼
          level 0: one sorted table per flush (may overlap)
                │ 4 tables
                ▼
          level 1: one sorted run of 2 MiB tables (compaction)

 MANIFEST names the live tables and the oldest log still needed.
```

**Write-ahead log** ([`internal/wal`](internal/wal/wal.go)). Every write is
appended to a log file before anything else happens. Each record carries its
length and a CRC32C checksum of the length and the data. On recovery, the
reader walks records from the start and stops at the first one that is short or
fails its checksum: everything before it was written in full, everything after
it is the torn tail of a write that was never acknowledged.

**Group commit** ([`db.go`](db.go), `commitLoop`). An fsync takes about a
millisecond on a good SSD. Doing one per write caps a database near a thousand
writes a second. Instead, a single commit goroutine takes every write waiting
in its queue, appends them all, fsyncs once, and then acknowledges all of them.
With 32 concurrent writers, that is the difference between brownout and bbolt
in the table above.

**Memtable** ([`internal/memtable`](internal/memtable/memtable.go)). Recent
writes live in a skiplist, a sorted linked list with express lanes. One
goroutine writes to it and any number read it without locks: a new node is
fully built before a single atomic pointer store makes it visible.

**Sorted tables** ([`internal/sstable`](internal/sstable/sstable.go)). A full
memtable is written out as an immutable file of sorted key/value pairs in 4 KiB
blocks, each with its own checksum, followed by an index (the last key of each
block) and a bloom filter (a compact bit array that answers "definitely not in
this file" for about 99% of missing keys). Reads memory-map the file, binary
search the index, and walk one block. A flipped bit anywhere in a table becomes
an error, never a wrong answer; there is a test that flips every third byte of
a table and checks.

**Manifest** ([`manifest.go`](manifest.go)). One small file lists the live
tables and the oldest log that still matters. It is never edited: a new one is
written to `MANIFEST.tmp`, fsynced, renamed over the old one, and then the
directory is fsynced so the rename itself survives. After a crash there is
either the old manifest or the new one. Files are deleted only after the
manifest that stopped needing them is durable.

**Compaction**. When four level-0 tables pile up, a background goroutine merges
them with level 1 into a fresh level 1, keeping only the newest version of each
key and dropping deletes. Readers holding the old tables keep using them;
tables are reference-counted and removed when the last reader lets go.

**Recovery** ([`db.go`](db.go), `recover`). Read the manifest, open its tables,
replay every log it says still matters, write the replayed data to a table,
record that in a new manifest, and only then start a new log. A damaged record
is expected only at the end of the newest log; damage in an older log means
real corruption, and `Open` refuses with `ErrCorrupt` rather than silently
dropping the writes after it.

**When the disk fails** an fsync, brownout stops accepting writes for the rest
of the process's life instead of retrying. After a failed fsync, Linux may have
already discarded the data and cleared the error, so a retry can "succeed"
with nothing on disk. PostgreSQL had this bug for 20 years.

The full durability protocol, step by step with the reason for each step, is
[ADR 0003](docs/adr/0003-durability-protocol.md).

## What testing found

- **My first disk model was too kind, and the harness proved it.** It made a
  directory fsync persist every pending directory change at once, in order.
  Under it, two of the deliberate bugs passed every test: skipping the fsync
  that makes the manifest rename durable, and skipping the fsync that makes new
  table files' names durable. I had even written the second one down as a
  redundant fsync to delete. Changing the model to keep a random subset of
  unsynced directory changes (the POSIX worst case) caught both: after about
  450 rounds, a power cut lands between the manifest rename and its directory
  fsync, the rename survives, the new table's name does not, and the database
  cannot open. The fsync stays.
- **Reads spent 55% of their time in `pread` syscalls.** The first full
  benchmark had brownout at 294k random gets per second against bbolt's 722k.
  A CPU profile showed a syscall and a fresh 4 KiB buffer per lookup. Table
  files are immutable once written, so they are now memory-mapped and walked in
  place, checksums still verified on every read. The same benchmark went to
  1.36M gets per second.
- **The SQLite baseline was quietly not durable on macOS.** Locally SQLite
  managed 12,000 durable single writes a second while everything else managed
  a few hundred. `synchronous=FULL` on macOS calls `fsync`, which does not
  flush the drive's cache; the other engines use `F_FULLFSYNC`. With `PRAGMA
  fullfsync=ON` SQLite drops to about 215 a second, in line with the rest. The
  published numbers are from Linux, where this does not arise, but the
  benchmark sets the pragma anyway.
- **Group commit had to be measured, not assumed.** In the concurrency test,
  16 writers doing 4,800 durable writes on a laptop SSD needed 670 fsyncs, 7.2
  writes per fsync. A running server reports the live ratio in `INFO` as
  `batches_per_fsync`.

## Honest limits

- **Two levels only.** Each compaction rewrites all of level 1, so write
  amplification grows with the size of the database. Fine for tens of MiB,
  wrong for tens of GiB. [ADR 0002](docs/adr/0002-two-levels-and-whole-level-compaction.md)
  says why and what the fix is.
- **Pebble is faster at concurrent durable writes and bulk loads, and bbolt
  and Pebble both scan faster.** brownout is under 5,000 lines of Go written to be
  read; those are years of tuning.
- **Benchmarks are single runs on shared cloud VMs.** The 32-writer durable put
  figure moved between 26k and 40k per second across two runs of the same
  write path. Treat differences under about 1.5x as noise.
- **Batches are atomic on disk, not isolated in memory.** A reader running at
  the same moment can see half of a batch that is still being applied.
- **No snapshots, transactions, TTLs or replication.** `SET` options such as
  `EX` are refused rather than silently ignored.
- **Memory-mapped tables** mean a disk read error shows up as a crash (SIGBUS)
  instead of an error value, the same trade bbolt and LMDB make.
- **The power-loss model is a model.** It is harsher than ext4 or APFS in most
  ways (any unsynced byte can vanish, directory changes reorder), but it does
  not simulate a drive that lies about having flushed its cache, or bit rot in
  data that was already synced. Checksums catch the second; nothing in software
  catches the first.
- **One machine, one process.** A `LOCK` file with `flock` stops two processes
  opening the same directory.

## Layout

| Path | What it is |
|---|---|
| [`db.go`](db.go), [`batch.go`](batch.go), [`version.go`](version.go), [`iter.go`](iter.go), [`manifest.go`](manifest.go) | The engine: write path, flush, compaction, recovery |
| [`internal/wal`](internal/wal) | Log record format and torn-tail-tolerant reader |
| [`internal/memtable`](internal/memtable) | Lock-free-read skiplist |
| [`internal/sstable`](internal/sstable) | Table writer, reader, bloom filter |
| [`vfs`](vfs) | Filesystem interface, the real disk, and `CrashFS` |
| [`powerloss.go`](powerloss.go), [`internal/workload`](internal/workload) | Power-loss harness and the byte-exact checker |
| [`cmd/crashtest`](cmd/crashtest) | `sigkill` and `powerloss` harness commands |
| [`server`](server), [`internal/resp`](internal/resp) | Redis protocol server |
| [`cmd/brownout`](cmd/brownout) | `serve`, `get`, `set`, `del`, `scan`, `info`, `check`, `inspect` |
| [`bench`](bench) | Benchmarks against bbolt, SQLite and Pebble (separate module, so the database has no dependencies) |
| [`docs/adr`](docs/adr) | Design decisions |

## Tools and why

- **Go**: goroutines and channels make the commit queue and background flush
  natural, the race detector checks the lock-free skiplist, and a single static
  binary is easy to SIGKILL from a test harness.
- **GitHub Actions**: thousands of crash rounds and full benchmarks are too
  heavy for a laptop. CI runs a short version on every push; the
  proving-ground workflow runs the long version weekly and on demand.
- **redis-cli and redis-benchmark**: free client and load generator, and the
  same benchmark can be pointed at real Redis in its fsync-every-write mode.
- **bbolt, SQLite and Pebble**: the baselines. A B-tree in Go, the most
  deployed database there is, and a production LSM engine in Go.

## Running the tests yourself

```bash
go test -race ./...                                    # unit tests and a short power-loss run
go run ./cmd/crashtest sigkill -dir /tmp/bo -rounds 20 # real kills, takes about a minute
go run ./cmd/crashtest powerloss -rounds 2000          # simulated power cuts, about 20 seconds
python3 scripts/mutate.py                              # prove the harness catches broken builds
cd bench && go run . -scale 0.05                       # quick benchmark
```

MIT licensed.
