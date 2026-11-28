#!/usr/bin/env python3
"""Check that the crash harness can fail.

A crash test that always passes proves nothing unless it is shown to catch
broken code. Each mutation below removes one durability step from the engine.
For each one, this script applies it, runs the power-loss simulation, and
expects it to FAIL. It restores the file afterwards whatever happens.

Run from the repository root:  python3 scripts/mutate.py
"""
import os
import pathlib
import subprocess
import sys

MUTATIONS = [
    ("commit does not fsync the log",
     "internal/wal/wal.go",
     "\tif sync {\n\t\treturn w.f.Sync()",
     "\tif false {\n\t\treturn w.f.Sync()"),
    ("new log's directory entry not fsynced before use",
     "db.go",
     "\t\t\terr = db.fs.SyncDir(db.dir)\n\t\t}\n\t\tif err == nil {\n\t\t\terr = db.wal.Close()",
     "\t\t\terr = nil\n\t\t}\n\t\tif err == nil {\n\t\t\terr = db.wal.Close()"),
    ("table file contents not fsynced",
     "internal/sstable/sstable.go",
     "\tif err := w.f.Sync(); err != nil {",
     "\tif err := error(nil); err != nil {"),
    ("new tables' directory entries not fsynced before the manifest names them",
     "db.go",
     "\t\tif err = db.fs.SyncDir(db.dir); err != nil {\n\t\t\treturn nil, err",
     "\t\tif false {\n\t\t\treturn nil, err"),
    ("manifest temp file not fsynced before rename",
     "manifest.go",
     "\tif err := f.Sync(); err != nil {",
     "\tif err := error(nil); err != nil {"),
    ("manifest rename not made durable",
     "manifest.go",
     "\treturn fs.SyncDir(dir)\n}",
     "\treturn nil\n}"),
    ("old log deleted before the manifest stops needing it",
     "db.go",
     "\tts, err := db.writeTables(imm.NewIter(), false, 0)\n\tif err != nil {\n\t\treturn err\n\t}\n",
     "\tts, err := db.writeTables(imm.NewIter(), false, 0)\n\tif err != nil {\n\t\treturn err\n\t}\n\tdb.removeLogsBefore(logNum)\n"),
    ("recovery creates the new log before recording it in the manifest",
     "db.go",
     None, None),  # handled specially below: swaps two blocks
]

SWAP_A = """\tif err := writeManifest(db.fs, db.dir, v.manifest(db.nextFile, newLog)); err != nil {
\t\tv.unref()
\t\treturn err
\t}
"""
SWAP_B = """\tf, err := db.fs.Create(db.path(logName(newLog)))
\tif err == nil {
\t\terr = db.fs.SyncDir(db.dir)
\t}
\tif err != nil {
\t\tv.unref()
\t\treturn err
\t}
"""


def main():
    env = dict(os.environ, BROWNOUT_POWERLOSS_ITERS=os.environ.get("ITERS", "1500"))
    caught = 0
    rows = []
    for name, path, old, new in MUTATIONS:
        p = pathlib.Path(path)
        original = p.read_text()
        if old is None:
            old, new = SWAP_A + SWAP_B, SWAP_B + SWAP_A
        if old not in original:
            print(f"!! mutation '{name}' no longer applies: the code moved. Update scripts/mutate.py.")
            sys.exit(2)
        try:
            p.write_text(original.replace(old, new, 1))
            r = subprocess.run(["go", "test", "-count=1", "-run", "TestPowerLoss", "."],
                               capture_output=True, text=True, env=env)
        finally:
            p.write_text(original)
        out = r.stdout + r.stderr
        detail = next((l.strip() for l in out.splitlines() if "round" in l or "final" in l), out.strip()[:200])
        ok = r.returncode != 0 and "build failed" not in out
        caught += ok
        rows.append((name, "caught" if ok else "MISSED", detail))
        print(f"{'caught' if ok else 'MISSED'}: {name}\n    {detail}", flush=True)
    print(f"\n{caught}/{len(MUTATIONS)} mutations caught")
    sys.exit(0 if caught == len(MUTATIONS) else 1)


if __name__ == "__main__":
    main()
