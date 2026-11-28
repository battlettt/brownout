# Benchmarks

Measured on a GitHub Actions Linux runner by the
[proving-ground workflow](../.github/workflows/proving-ground.yml); the
benchmark code is [`bench/main.go`](../bench/main.go). Raw output:
[`results/bench.json`](results/bench.json),
[`results/redis-bench.txt`](results/redis-bench.txt).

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

## Reading the table

- **Durable put, 1 writer** is the fsync floor. Every engine is waiting on the
  disk; the differences are how many fsyncs and how much data each commit
  needs.
- **Durable put, 32 writers** is where design shows. brownout and Pebble share
  one fsync among every writer waiting at that moment (group commit). bbolt's
  `DB.Batch` does the same in principle, but every batch is a B-tree
  transaction that rewrites pages. SQLite has one writer at a time.
- **Bulk load** is 500,000 keys in random order, 1,000 per durable batch. An
  LSM tree turns random inserts into sequential file writes; a B-tree has to
  touch pages all over the file.
- **Random get** is after reopening, 8 readers. bbolt answers from a single
  memory-mapped tree walk; brownout may check a few tables (bloom filters skip
  most).
- **Write amplification** is bytes written to disk (log plus every table write
  by flushes and compactions) per byte of keys and values written by the
  caller. It grows with database size because every compaction rewrites all of
  level 1 ([ADR 0002](adr/0002-two-levels-and-whole-level-compaction.md)).

## The read-path fix

The first full run had brownout at 294k random gets per second against bbolt's
722k. A CPU profile showed 55% of read time inside `pread` syscalls and a fresh
4 KiB buffer plus a slice of decoded entries allocated for every lookup. Table
files never change once written, so they are now memory-mapped, and a lookup
walks the one block it needs in place, still verifying its checksum. The Go
microbenchmark went from 3,864 ns and 10 allocations per lookup to 324 ns and
3 allocations.

## Caveats

- One run per engine on a shared cloud VM. Expect several percent of noise.
- On macOS, SQLite's `synchronous=FULL` calls `fsync`, which does not flush
  the drive cache, while the other three use `F_FULLFSYNC`. The benchmark sets
  `PRAGMA fullfsync=ON` so all four make the same promise. Without it, SQLite
  looked 50 times faster on a laptop for durable single writes. On Linux the
  pragma does nothing.
- Pebble runs with default options; it would go faster tuned. These are years
  of production engineering against a few thousand lines written to be read.
