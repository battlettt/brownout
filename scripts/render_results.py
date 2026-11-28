#!/usr/bin/env python3
"""Fill the results sections of README.md and docs/*.md from docs/results/*.

Usage: python3 scripts/render_results.py
Reads sigkill.json, powerloss.json, mutations.txt, bench.json, redis-bench.txt
from docs/results/ (downloaded from a proving-ground run) and rewrites the
blocks between <!-- results:NAME --> and <!-- /results:NAME --> markers.
"""
import csv
import io
import json
import pathlib
import re

R = pathlib.Path("docs/results")


def fmt(n):
    return f"{n:,}"


def crash_block():
    s = json.loads((R / "sigkill.json").read_text())
    p = json.loads((R / "powerloss.json").read_text())
    torn = s["torn_tails_injected"]
    return f"""| Harness | Crashes | Acknowledged writes checked | Lost or corrupt |
|---|---:|---:|---:|
| SIGKILL a real process (Linux, ext4) | {fmt(s['rounds'])} | {fmt(s['acked_writes'])} | **0** |
| Simulated power loss | {fmt(p['iterations'])} (+{fmt(p['crashes_during_recovery'])} during recovery) | {fmt(p['acked_writes'])} | **0** |

- SIGKILL run: {fmt(sum(torn.values()))} rounds also got a torn record appended to the newest log
  ({fmt(s['torn_bytes_injected'])} bytes of garbage in total); recovery skipped exactly the injected
  bytes every time. Recovery took {s['recovery_ms_p50']:.1f} ms at the median and
  {s['recovery_ms_max']:.0f} ms at worst. {fmt(s['table_entries_checksummed'])} table entries were
  re-checksummed after the kills.
- Power-loss run: unsynced data was dropped {fmt(p['dropped_tails'])} times, cut short
  {fmt(p['partial_tails'])} times and torn with garbage {fmt(p['torn_tails'])} times;
  {fmt(p['lost_directory_entries'])} unsynced directory changes were lost. Across the run the
  database did {fmt(p['flushes'])} flushes and {fmt(p['compactions'])} compactions, so cuts landed
  inside both.
- {fmt(s['in_doubt_writes_that_landed'] + p['in_doubt_writes_that_landed'])} writes that were in
  flight at the moment of the crash turned out to be on disk anyway. That is allowed (the caller never
  heard OK), and the checker then holds the database to them as well."""


def mutations_block():
    lines = (R / "mutations.txt").read_text().splitlines()
    rows = ["| Deliberate bug | Result | How the harness noticed |", "|---|---|---|"]
    i = 0
    while i < len(lines):
        m = re.match(r"(caught|MISSED): (.*)", lines[i])
        if m:
            detail = lines[i + 1].strip() if i + 1 < len(lines) else ""
            detail = re.sub(r"^powerloss_test\.go:\d+: ", "", detail)
            detail = detail.replace("|", "\\|")
            if len(detail) > 150:
                detail = detail[:147] + "..."
            rows.append(f"| {m.group(2)} | {m.group(1)} | `{detail}` |")
        i += 1
    summary = next((l for l in lines if "mutations caught" in l), "")
    return "\n".join(rows) + f"\n\n**{summary}.**"


def bench_block():
    b = json.loads((R / "bench.json").read_text())
    meta, res = b["meta"], b["results"]
    engines = []
    for r in res:
        if r["engine"] not in engines:
            engines.append(r["engine"])
    order = []
    for r in res:
        if r["workload"] not in order:
            order.append(r["workload"])
    cell = {(r["workload"], r["engine"]): r for r in res}

    def h(x):
        return f"{x/1e6:.2f}M" if x >= 1e6 else f"{x/1e3:.1f}k" if x >= 1e3 else f"{x:.0f}"

    out = ["| Workload | " + " | ".join(engines) + " |", "|---|" + "---:|" * len(engines)]
    for w in order:
        row = [w]
        vals = {e: cell.get((w, e)) for e in engines}
        best = None
        if all(v and v.get("ops_per_sec") for v in vals.values()):
            best = max(engines, key=lambda e: vals[e]["ops_per_sec"])
        for e in engines:
            r = vals[e]
            if not r:
                row.append("n/a")
            elif r.get("write_amplification"):
                row.append(f"{r['write_amplification']:.1f}x")
            elif r.get("disk_mb"):
                row.append(f"{r['disk_mb']:.1f} MB")
            else:
                t = f"{h(r['ops_per_sec'])}/s"
                if r.get("p99_us"):
                    p = r["p99_us"]
                    t += f" (p99 {p/1000:.1f} ms)" if p >= 1000 else f" (p99 {p:.0f} us)"
                row.append(f"**{t}**" if e == best else t)
        out.append("| " + " | ".join(row) + " |")
    out.append("")
    out.append(f"Bold is the fastest. {meta['cpus']}-CPU GitHub Actions runner, {meta['os']}/{meta['arch']}, "
               f"{meta['go']}, {meta['key_bytes']}-byte keys, {meta['value_bytes']}-byte values, measured "
               f"{meta['when'][:10]}. Every write in every engine is durable: brownout fsyncs each commit, bbolt "
               f"each transaction, SQLite runs WAL mode with `synchronous=FULL`, Pebble writes with `pebble.Sync`. "
               f"bbolt's 32-writer run uses its own group commit (`DB.Batch`).")

    txt = (R / "redis-bench.txt").read_text()
    sections = re.split(r"^## ", txt, flags=re.M)[1:]
    data = {}
    for sec in sections:
        head, _, body = sec.partition("\n")
        for row in csv.DictReader(io.StringIO(body)):
            data[(head.strip(), row["test"])] = row
    out.append("")
    out.append("Over the network with `redis-benchmark` (50 clients, 100-byte values, 1M random keys), against "
               "real Redis configured to fsync every write (`appendonly yes`, `appendfsync always`):")
    out.append("")
    out.append("| | brownout | Redis, fsync every write |")
    out.append("|---|---:|---:|")
    for pipe in ("1", "16"):
        for t in ("SET", "GET"):
            a = data.get((f"brownout, 50 clients, pipeline {pipe}", t))
            r = data.get((f"redis-aof-always, 50 clients, pipeline {pipe}", t))
            if a and r:
                out.append(f"| {t}, pipeline {pipe} | {h(float(a['rps']))}/s (p99 {a['p99_latency_ms']} ms) | "
                           f"{h(float(r['rps']))}/s (p99 {r['p99_latency_ms']} ms) |")
    return "\n".join(out)


def replace(path, name, body):
    p = pathlib.Path(path)
    s = p.read_text()
    pat = re.compile(rf"<!-- results:{name} -->.*?(<!-- /results:{name} -->|$)", re.S)
    new = f"<!-- results:{name} -->\n{body}\n<!-- /results:{name} -->"
    if f"<!-- /results:{name} -->" in s:
        s = re.sub(rf"<!-- results:{name} -->.*?<!-- /results:{name} -->", lambda _: new, s, flags=re.S)
    else:
        s = s.replace(f"<!-- results:{name} -->", new, 1)
    p.write_text(s)


if __name__ == "__main__":
    replace("README.md", "crash", crash_block())
    replace("README.md", "mutations", mutations_block())
    replace("README.md", "bench", bench_block())
    for doc in ("docs/crash-testing.md", "docs/benchmarks.md"):
        if pathlib.Path(doc).exists():
            s = pathlib.Path(doc).read_text()
            for name, fn in (("crash", crash_block), ("mutations", mutations_block), ("bench", bench_block)):
                if f"<!-- results:{name} -->" in s:
                    replace(doc, name, fn())
    print("results rendered")
