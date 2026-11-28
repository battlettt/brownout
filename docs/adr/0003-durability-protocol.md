# ADR 0003: The durability protocol

Status: accepted, 2026-11-27

## Context

"Durable" is a promise about ordering: before brownout replies OK, the bytes
must be on stable storage, and every file and directory entry that recovery
will need to find them must be too. Filesystems give very few guarantees:

- `fsync(file)` makes that file's contents durable. On Linux it does **not**
  make the file's name durable; the directory needs its own `fsync`.
- On macOS, `fsync` does not flush the drive's write cache. `F_FULLFSYNC`
  does. Go's `File.Sync` uses `F_FULLFSYNC` on darwin.
- After a crash, unsynced appends may be missing, partly present, or present
  with garbage in the last sector.
- POSIX does not order directory operations. A later `unlink` may survive
  while an earlier `rename` is lost.

## Decision

These are the steps, and the reason each one exists. Every step is enforced
by a test that removes it and expects the crash harness to fail
(`scripts/mutate.py`).

### Writing

1. Encode each batch as one log record: `crc32c | length | payload`. The
   checksum covers the length, so a torn length field is caught too.
2. The commit goroutine takes every batch waiting in its queue (up to 1024
   batches or 8 MiB), writes them in a single `write`, calls `fsync` once,
   then applies them to the memtable and replies to all callers. One fsync,
   many acknowledgements: group commit.
3. When the memtable is full, create the next log file and **fsync the
   directory before using it**. Otherwise the file can vanish in a crash
   along with every write acknowledged into it.

### Flushing and compaction

4. Write the table, `fsync` it.
5. `fsync` the directory, so the table's name is durable **before** a
   manifest can name it. On a journaling filesystem this step would be
   covered by step 7; under POSIX ordering it is not (see "What the harness
   taught me" below).
6. Write `MANIFEST.tmp`, `fsync` it.
7. Rename it over `MANIFEST`, `fsync` the directory. Now the new set of
   tables is the truth.
8. Only now delete the logs and tables that the old manifest needed.
   Deletes are not fsynced: if one is lost, the file is an orphan and the next
   `Open` removes it.

### Recovering

9. Read `MANIFEST`. Open every table it lists.
10. Replay every log whose number is at least the manifest's log number, in
    order, stopping each at its first short or bad record.
11. A bad record is only acceptable in the **newest** log. An older log was
    fully fsynced before the next one was created, so damage there is
    corruption, and `Open` refuses with `ErrCorrupt` instead of silently
    dropping acknowledged writes that come after it.
12. Write the replayed writes to a table, record it in a new manifest that
    points past the old logs, **then** create the new log. Doing these in the
    other order is a bug: a crash in between leaves an old log with a torn tail
    that is no longer the newest, and step 11 then rightly refuses to open.
13. Delete everything the manifest does not reference.

### When fsync fails

14. A failed `fsync` or log write puts the database into a read-only state
    for the rest of the process's life. It never retries. After a failed
    fsync, Linux may already have marked the dirty pages clean and thrown the
    error away, so a retry can succeed without the data being on disk.
    PostgreSQL shipped this bug for 20 years ("fsyncgate", 2018). Reads keep
    working; a restart runs recovery from what is really on disk.

## What the harness taught me

My first disk model made each directory `fsync` persist all pending
directory changes at once, in order. Under that model, removing step 5 passed
every test, and I wrote it down as a redundant fsync to delete. Two mutations
also survived that should not have: removing the directory fsync after the
manifest rename. A harness that cannot fail those is not testing much, so I
changed the model to keep an arbitrary subset of unsynced directory operations
(the POSIX worst case). With the harsher model all three are caught, and step
5 is shown to be needed: after about 450 rounds a power cut lands between the
manifest rename and the directory fsync, the rename survives, the table's
create does not, and the database cannot open.

## Consequences

- One fsync per group of writes, plus three per flush (table, directory,
  manifest and its directory). The `NoSync` option skips the per-commit fsync
  for callers that accept losing recent writes on power loss; it never skips
  the others, so the database still cannot be corrupted.
- A batch is atomic on disk but not isolated: a concurrent reader can see the
  first half of a batch before the second half is applied to the memtable.
