# Crash testing

brownout makes one promise: once a write is acknowledged, no crash can take it
back, and no crash can leave the database unable to open. This page explains
how that promise is tested and what the latest long run found.

## Results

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

Raw output: [`results/sigkill.json`](results/sigkill.json),
[`results/powerloss.json`](results/powerloss.json).

## The workload and the checker

Every operation is a pure function of `(epoch, worker, n)`
([`internal/workload`](../internal/workload/workload.go)). Worker `w` owns keys
`wNN/k000000` onwards and issues one put or delete at a time; values are 36 to
450 bytes and start with a header like `e=12 w=3 n=4410|` followed by
deterministic filler. About 10% of operations are deletes.

Because any value can be regenerated, the checker does not need a copy of the
data. It keeps, per key, the result of the last acknowledged operation, and per
worker, the number of that operation. After a crash it scans the whole database
and requires each key to hold either:

1. the result of its last acknowledged operation, or
2. the result of its worker's next operation, the one that was in flight when
   the crash hit and whose caller never heard back.

A missing key, an older value, a value from the wrong worker, or a single
changed byte fails the run. Keys that should not exist fail it too. Then every
block checksum in every table file is verified.

## Harness 1: SIGKILL ([`cmd/crashtest`](../cmd/crashtest/main.go) `sigkill`)

1. Start a child process that opens the database and runs 8 writers flat out.
   After each acknowledged write it prints `A <worker> <n>` with one `write(2)`
   call, so the line survives in the pipe even if the child dies right after.
2. Wait a random 20 to 800 ms, then `SIGKILL` it. No cleanup code runs.
3. In 40% of rounds, append a torn record to the newest log: random bytes,
   zeros (what a file looks like when its size was updated but its data never
   landed), a header promising 4 KiB that is not there, or a full-length record
   with a wrong checksum.
4. Reopen. Recovery must skip exactly the injected bytes, no more and no less.
5. Check every key and every checksum. Repeat on the same directory, so damage
   would accumulate across rounds if any were left behind.

What it cannot show: SIGKILL does not lose anything the kernel has already
accepted, because the page cache survives the process. It tests the process
dying, not the machine.

## Harness 2: power loss ([`powerloss.go`](../powerloss.go), [`vfs/crashfs.go`](../vfs/crashfs.go))

The database runs on `CrashFS`, an in-memory filesystem. Each round arms a
power cut at a random filesystem call (anywhere in the first 3,000), runs 4
writers until the cut, then builds the disk a rebooted machine would see:

- each file keeps everything up to its last `fsync`;
- what was written after that is, at random, dropped (40%), cut short (30%),
  cut short with up to 64 bytes of garbage on the end (20%), or kept whole
  (10%);
- each create, rename and delete since the directory was last fsynced survives
  or not, independently, at random. A later delete can survive while an earlier
  rename is lost. POSIX allows this; journaling filesystems are kinder.

Memtables are tiny (24 KiB) so the cuts land inside flushes, compactions and
manifest rewrites as often as inside ordinary writes. In 15% of rounds the
power is cut again during recovery. The disk carries over from round to round.

## Testing the tester

A crash test that always passes might be testing nothing.
[`scripts/mutate.py`](../scripts/mutate.py) removes one durability step at a
time from the engine and requires the power-loss test to fail:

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

The first version of `CrashFS` made each directory fsync persist every pending
directory change at once. Under that model two of these mutations passed, so
the model was wrong, not the engine. It now keeps an arbitrary subset, and all
eight are caught.

## Reproducing a failure

Both harnesses print their seed. `BROWNOUT_SEED=<seed>
BROWNOUT_POWERLOSS_ITERS=<n> go test -run TestPowerLoss .` replays a power-loss
run; goroutine scheduling can still vary, so a failure usually, not always,
reproduces on the same round.
