package store

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const (
	frameHeader  = 8                 // len u32 | crc32c u32
	maxFrameBody = 256 * 1024 * 1024 // anything larger is treated as corruption
)

var (
	ErrCorrupt    = errors.New("kahadb: corrupt journal")
	ErrClosed     = errors.New("kahadb: closed")
	ErrNotInteger = errors.New("kahadb: value is not an integer")
)

// loc addresses one frame in the journal.
type loc struct {
	File uint32 `json:"f"`
	Off  int64  `json:"o"`
	Len  uint32 `json:"n"` // payload length
}

func fileName(id uint32) string { return fmt.Sprintf("db-%08d.log", id) }

func parseFileName(name string) (uint32, bool) {
	if !strings.HasPrefix(name, "db-") || !strings.HasSuffix(name, ".log") {
		return 0, false
	}
	n, err := strconv.ParseUint(name[3:len(name)-4], 10, 32)
	return uint32(n), err == nil
}

// listFiles returns the journal file ids present in dir, ascending.
func listFiles(dir string) ([]uint32, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, e := range ents {
		if id, ok := parseFileName(e.Name()); ok {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	return ids, nil
}

func encodeFrame(payload []byte) []byte {
	buf := make([]byte, frameHeader+len(payload))
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(payload)))
	binary.BigEndian.PutUint32(buf[4:8], crc32.Checksum(payload, crcTable))
	copy(buf[frameHeader:], payload)
	return buf
}

// readFrame reads one frame. io.EOF means a clean end; io.ErrUnexpectedEOF or
// ErrCorrupt mean a torn or damaged frame.
func readFrame(r io.Reader) ([]byte, error) {
	var h [frameHeader]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err // EOF (clean) or ErrUnexpectedEOF (torn header)
	}
	n := binary.BigEndian.Uint32(h[0:4])
	if n > maxFrameBody {
		return nil, ErrCorrupt
	}
	payload := make([]byte, n)
	if _, err := io.ReadFull(r, payload); err != nil {
		if err == io.EOF {
			err = io.ErrUnexpectedEOF
		}
		return nil, err
	}
	if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(h[4:8]) {
		return nil, ErrCorrupt
	}
	return payload, nil
}

// scanFile feeds every intact frame of one journal file, starting at `from`,
// to fn. It returns the offset just past the last intact frame and whether the
// file ended cleanly (false: a torn or corrupt frame stopped the scan).
func scanFile(path string, from int64, fn func(off int64, payload []byte) error) (end int64, clean bool, err error) {
	f, err := os.Open(path)
	if err != nil {
		return 0, false, err
	}
	defer f.Close()
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return 0, false, err
	}
	br := bufio.NewReaderSize(f, 1<<20)
	off := from
	for {
		payload, err := readFrame(br)
		switch {
		case err == nil:
			if err := fn(off, payload); err != nil {
				return off, false, err
			}
			off += int64(frameHeader + len(payload))
		case errors.Is(err, io.EOF):
			return off, true, nil
		case errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, ErrCorrupt):
			return off, false, nil
		default:
			return off, false, err
		}
	}
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func joinDir(dir string, name string) string { return filepath.Join(dir, name) }

func osStat(path string) (int64, error) {
	fi, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return fi.Size(), nil
}
