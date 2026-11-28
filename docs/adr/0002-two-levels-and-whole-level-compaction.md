# ADR 0002: Two levels, and compaction merges all of them

Status: accepted, 2026-11-27

## Context

An LSM tree needs a compaction policy. Production engines use leveled
compaction with seven levels, each ten times larger than the last, and pick
one file at a time to push down. That bounds write amplification to roughly
10 times the number of levels and keeps each compaction small.

## Decision

brownout has two levels:

- **Level 0:** one table per memtable flush. Tables may overlap. Listed oldest
  first; reads check them newest first.
- **Level 1:** one sorted run, split into ~2 MiB tables that do not overlap.

When level 0 reaches 4 tables, a compaction merges **every** level-0 table
with **all** of level 1 into a new level 1, dropping overwritten values and
tombstones. Writes pause if level 0 reaches 12 tables.

## Why

The correctness argument fits in one sentence: the compaction input is
everything on disk at the moment it starts, so dropping a tombstone is always
safe, because nothing older than it remains anywhere outside the input. With
partial compactions, a tombstone can only be dropped once no lower level could
still hold an older value for its key, and getting that wrong resurrects
deleted data after a compaction. It is a classic LSM bug, and it is the kind
of bug the crash harness is not designed to find, because it needs no crash.

There is also exactly one compaction at a time and level 1 changes only
through it, so installing the result is "replace level 1, remove the level-0
prefix we consumed". New flushes that landed during the compaction stay in
level 0.

## Consequences

- **Write amplification grows with the data set.** Every compaction rewrites
  all of level 1. With a 4 MiB memtable and a trigger of 4, every 16 MiB of
  new data rewrites the entire database once. That is fine at tens of MiB and
  bad at tens of GiB. `docs/benchmarks.md` reports the measured figure from the
  bulk-load run.
- **Compaction pauses are proportional to database size**, and writes stall
  if level 0 fills up during a long compaction.
- The fix is well understood (more levels, size ratios, picking one file at a
  time), and the manifest format already stores a level per table. This is the
  first thing to change if brownout ever needs to hold more than a few GiB.
