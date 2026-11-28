# ADR 0004: Speak a subset of the Redis protocol

Status: accepted, 2026-11-27

## Context

The database needs a network interface. Options: a custom binary protocol,
HTTP/JSON, gRPC, or an existing key-value protocol.

## Decision

Implement RESP2, the Redis wire protocol, for the commands that map onto an
ordered key-value store: `PING ECHO GET SET MGET MSET DEL EXISTS SCAN KEYS
DBSIZE INFO SELECT 0 QUIT`, plus the handshake commands that `redis-cli` and
`redis-benchmark` send on connect (`COMMAND`, `CONFIG GET`, `CLIENT`).
Anything else gets the same `-ERR unknown command` reply Redis gives.

## Why

- **Free tooling.** `redis-cli` is the client, `redis-benchmark` is the load
  generator, and every language already has a client library. A custom
  protocol would need all three written and trusted.
- **A real baseline.** The same `redis-benchmark` run can be pointed at Redis
  itself configured with `appendfsync always`, which is Redis's
  fsync-every-write mode. That is the fairest comparison available for a
  durable networked key-value store.
- **RESP is small.** Arrays of length-prefixed strings, plus inline commands
  for telnet. The parser is under 150 lines with limits on argument count and
  size.

## Details worth knowing

- `+OK` for `SET` means fsynced. Redis by default replies before the write is
  on disk.
- Pipelined `SET`s that are already in the connection's read buffer are
  committed as one batch with one fsync. Any other command first commits what
  is pending, so a `GET` after a `SET` in the same pipeline sees it.
- `SCAN`'s cursor is the hex encoding of the next key, not a hash-table
  position, so a full scan returns each key present for the whole scan exactly
  once. Redis only promises "at least once".
- `SET` options (`EX`, `NX`, ...) are refused rather than ignored: silently
  dropping an expiry would be a correctness bug for the caller.
- `DBSIZE` and `KEYS` walk the whole database. They are there for
  convenience, not speed.
