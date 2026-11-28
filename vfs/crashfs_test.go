package vfs

import (
	"math/rand"
	"testing"
)

func TestUnsyncedDataAndNamesCanVanish(t *testing.T) {
	fs := NewCrashFS()
	fs.MkdirAll("/d")
	f, _ := fs.Create("/d/a")
	f.Write([]byte("synced"))
	f.Sync()
	fs.SyncDir("/d")
	f.Write([]byte("-unsynced"))
	g, _ := fs.Create("/d/b") // name never synced
	g.Write([]byte("x"))
	g.Sync()
	fs.Crash()

	sawB, sawShort := false, false
	for seed := int64(0); seed < 200; seed++ {
		img, _ := fs.Image(rand.New(rand.NewSource(seed)))
		a, err := img.ReadFile("/d/a")
		if err != nil || string(a[:6]) != "synced" {
			t.Fatalf("synced data lost: %q %v", a, err)
		}
		if len(a) == 6 {
			sawShort = true
		}
		if _, err := img.ReadFile("/d/b"); err == nil {
			sawB = true
		}
	}
	if !sawShort {
		t.Fatal("unsynced tail always survived")
	}
	if !sawB {
		t.Fatal("unsynced create never survived (subset model should keep it sometimes)")
	}
}

func TestRenameIsAtomicAfterSyncDir(t *testing.T) {
	fs := NewCrashFS()
	fs.MkdirAll("/d")
	for _, content := range []string{"old", "new"} {
		f, _ := fs.Create("/d/tmp")
		f.Write([]byte(content))
		f.Sync()
		fs.Rename("/d/tmp", "/d/M")
		fs.SyncDir("/d")
	}
	fs.Crash()
	img, _ := fs.Image(rand.New(rand.NewSource(1)))
	if m, _ := img.ReadFile("/d/M"); string(m) != "new" {
		t.Fatalf("got %q", m)
	}
}

func TestDeadFSRefusesEverything(t *testing.T) {
	fs := NewCrashFS()
	fs.MkdirAll("/d")
	f, _ := fs.Create("/d/a")
	fs.CrashAfter(1)
	if _, err := f.Write([]byte("x")); err != ErrCrashed {
		t.Fatalf("write: %v", err)
	}
	if err := fs.SyncDir("/d"); err != ErrCrashed {
		t.Fatalf("syncdir: %v", err)
	}
}
