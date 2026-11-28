package brownout

import (
	"bytes"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/battlettt/brownout/vfs"
)

// The manifest is the database's table of contents: which table files are
// live, in which level, and which log files still need replaying. It is
// rewritten whole on every change and swapped in with an atomic rename:
//
//  1. write MANIFEST.tmp and fsync it
//  2. rename MANIFEST.tmp over MANIFEST
//  3. fsync the directory so the rename itself survives a power cut
//
// After a crash the directory holds either the old manifest or the new one,
// never a mix. Files that the old manifest still references are not deleted
// until step 3 has returned.

const (
	manifestName    = "MANIFEST"
	manifestTmpName = "MANIFEST.tmp"
	lockName        = "LOCK"
	manifestHeader  = "BROWNOUT-MANIFEST v1"
)

// TableMeta describes one table file.
type TableMeta struct {
	Num      uint64 `json:"num"`
	Size     uint64 `json:"size"`
	Entries  int    `json:"entries"`
	Smallest []byte `json:"smallest"`
	Largest  []byte `json:"largest"`
}

type manifest struct {
	// NextFile is at least one more than any file number in use when the
	// manifest was written.
	NextFile uint64 `json:"next_file"`
	// LogNumber is the oldest log file that may hold writes not yet in a
	// table. Logs with smaller numbers are obsolete.
	LogNumber uint64 `json:"log_number"`
	// L0 tables may overlap; they are listed oldest first.
	L0 []TableMeta `json:"l0"`
	// L1 tables do not overlap; they are listed in key order.
	L1 []TableMeta `json:"l1"`
}

func encodeManifest(m *manifest) ([]byte, error) {
	body, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return nil, err
	}
	crc := crc32.Checksum(body, castagnoli)
	head := fmt.Sprintf("%s crc=%08x len=%d\n", manifestHeader, crc, len(body))
	return append([]byte(head), body...), nil
}

func decodeManifest(data []byte) (*manifest, error) {
	nl := bytes.IndexByte(data, '\n')
	if nl < 0 {
		return nil, fmt.Errorf("%w: manifest has no header", ErrCorrupt)
	}
	fields := strings.Fields(string(data[:nl]))
	if len(fields) != 4 || fields[0]+" "+fields[1] != manifestHeader ||
		!strings.HasPrefix(fields[2], "crc=") || !strings.HasPrefix(fields[3], "len=") {
		return nil, fmt.Errorf("%w: bad manifest header %q", ErrCorrupt, data[:nl])
	}
	crc, err1 := strconv.ParseUint(fields[2][4:], 16, 32)
	n, err2 := strconv.Atoi(fields[3][4:])
	body := data[nl+1:]
	if err1 != nil || err2 != nil || n != len(body) {
		return nil, fmt.Errorf("%w: manifest length mismatch", ErrCorrupt)
	}
	if crc32.Checksum(body, castagnoli) != uint32(crc) {
		return nil, fmt.Errorf("%w: manifest checksum mismatch", ErrCorrupt)
	}
	var m manifest
	if err := json.Unmarshal(body, &m); err != nil {
		return nil, fmt.Errorf("%w: manifest: %v", ErrCorrupt, err)
	}
	return &m, nil
}

func readManifest(fs vfs.FS, dir string) (*manifest, error) {
	f, err := fs.Open(filepath.Join(dir, manifestName))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	size, err := f.Size()
	if err != nil {
		return nil, err
	}
	data := make([]byte, size)
	if _, err := f.ReadAt(data, 0); err != nil && err != io.EOF {
		return nil, err
	}
	return decodeManifest(data)
}

func writeManifest(fs vfs.FS, dir string, m *manifest) error {
	data, err := encodeManifest(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, manifestTmpName)
	f, err := fs.Create(tmp)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := fs.Rename(tmp, filepath.Join(dir, manifestName)); err != nil {
		return err
	}
	return fs.SyncDir(dir)
}

func logName(num uint64) string   { return fmt.Sprintf("%06d.log", num) }
func tableName(num uint64) string { return fmt.Sprintf("%06d.sst", num) }

// parseFileName returns the number and kind ("log" or "sst") of a data file.
func parseFileName(name string) (uint64, string, bool) {
	dot := strings.LastIndexByte(name, '.')
	if dot <= 0 {
		return 0, "", false
	}
	ext := name[dot+1:]
	if ext != "log" && ext != "sst" {
		return 0, "", false
	}
	n, err := strconv.ParseUint(name[:dot], 10, 64)
	if err != nil {
		return 0, "", false
	}
	return n, ext, true
}

var castagnoli = crc32.MakeTable(crc32.Castagnoli)
