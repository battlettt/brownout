# ADR 0001: An LSM tree, not a B-tree

Status: accepted, 2026-11-27

## Context

The project's one hard requirement is that an acknowledged write survives a
power cut at any moment, and that the database never opens in a corrupt
state. The second goal is to be small enough to read in an afternoon. The two
standard designs for an on-disk ordered key-value store are:

- **B-tree** (bbolt, SQLite, LMDB). Data lives in fixed-size pages that are
  updated in place, or copied on write and swapped in at the root.
- **Log-structured merge tree** (LevelDB, RocksDB, Pebble). Writes go to an
  append-only log and an in-memory table; full memtables become immutable
  sorted files; background compaction merges files.

## Decision

Build an LSM tree: write-ahead log, skiplist memtable, immutable sorted
tables, two levels, and whole-file manifest swaps.

## Why

**Crash safety falls out of immutability.** Every file brownout writes is
either append-only (logs) or written once, fsynced, and never touched again
(tables, manifest). There is no page that can be half-overwritten. The only
crash states to reason about are "a log has a torn tail" and "a file exists
that the manifest does not mention yet", and both have one-line answers:
ignore the tail, delete the orphan. A B-tree that updates pages in place needs
a double-write buffer or a full-page log to survive a torn page; a
copy-on-write B-tree (bbolt) avoids that but needs a free-page list that must
itself be crash-safe.

**The power-loss model is easy to state.** Because files are append-only,
"what survives a crash" is exactly "each file's fsynced prefix, plus some
unknown part of what came after". That is what `vfs.CrashFS` simulates. A
model for in-place page writes would have to tear arbitrary sectors anywhere
in a file, which is harder to make both realistic and exhaustive.

**Group commit is natural.** All writes funnel through one log, so many
concurrent writers can share one fsync. bbolt can do this too (`DB.Batch`)
but its single-writer transaction is the bottleneck either way.

**Sequential writes.** Flushes and compactions write whole files
sequentially, which suits both SSDs and spinning disks.

## What it costs

- **Read amplification.** A point read may check the memtable, the flushing
  memtable, every level-0 table and one level-1 table. Bloom filters skip most
  tables for missing keys, but bbolt answers from one tree walk. The
  benchmarks show it: random reads are slower than bbolt.
- **Write amplification.** Data is written to the log, then to a level-0
  table, then rewritten by each compaction. See ADR 0002 for how bad this is
  with only two levels, and the measured number in `docs/benchmarks.md`.
- **Space amplification.** Overwritten and deleted data occupies disk until
  compaction reaches it.
- **More moving parts.** Three background responsibilities (commit, flush,
  compaction) and reference-counted table files so that a reader can keep
  using a table that compaction has just replaced.

## Alternatives considered

- **Copy-on-write B+tree with a double meta page, like bbolt.** Simpler read
  path, worse write throughput under concurrency, and the free list is the
  part most likely to hide a crash bug. Rejected because the crash-safety
  story is the point of the project.
- **Bitcask (log plus an in-memory hash of every key).** Simplest of all and
  very fast, but needs every key in RAM and has no range scans. Rejected:
  `SCAN` and `KEYS` should work.
