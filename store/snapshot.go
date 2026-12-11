package store

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"sort"
)

// A replicated-state-machine snapshot: one JSON line per record, in the same record vocabulary as the journal
// (set, rpush, sadd, zadd), preceded by a header with the command clock. Offloaded values are inlined (their
// journal offsets mean nothing on another node) and volatile values are left out. Entries that have expired as
// of the command clock are dropped: no later command can see them, because the clock only moves forward.

type snapHeader struct {
	Snapshot int   `json:"snapshot"`
	MaxT     int64 `json:"maxT"`
}

// SnapshotBytes captures the logical state at this instant (callers must not apply commands meanwhile, which
// the Raft FSM contract guarantees for Snapshot()).
func (d *DB) SnapshotBytes() ([]byte, error) {
	un, err := d.rlock()
	if err != nil {
		return nil, err
	}
	defer un()
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(snapHeader{Snapshot: 1, MaxT: d.maxT}); err != nil {
		return nil, err
	}
	keys := make([]string, 0, len(d.ix.strs))
	for k, e := range d.ix.strs {
		if e.vol || e.expired(d.maxT) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		e := d.ix.strs[k]
		v, err := d.valueOf(e)
		if err != nil {
			return nil, err
		}
		if err := enc.Encode(rec{O: "set", K: k, V: v, X: e.exp}); err != nil {
			return nil, err
		}
	}
	keys = keys[:0]
	for k := range d.ix.lists {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		for _, it := range d.ix.lists[k].slice() { // index 0 is the head: rpush rebuilds the same order
			if err := enc.Encode(rec{O: "rpush", K: k, V: it}); err != nil {
				return nil, err
			}
		}
	}
	keys = keys[:0]
	for k := range d.ix.sets {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		ms := make([]string, 0, len(d.ix.sets[k]))
		for m := range d.ix.sets[k] {
			ms = append(ms, m)
		}
		sort.Strings(ms)
		for _, m := range ms {
			if err := enc.Encode(rec{O: "sadd", K: k, M: m}); err != nil {
				return nil, err
			}
		}
	}
	keys = keys[:0]
	for k := range d.ix.zs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		for _, m := range sortedZ(d.ix.zs[k]) {
			if err := enc.Encode(rec{O: "zadd", K: k, M: m, S: d.ix.zs[k][m]}); err != nil {
				return nil, err
			}
		}
	}
	return buf.Bytes(), nil
}

// RestoreFrom replaces the whole state with a snapshot (a follower that fell too far behind, or a restart).
// Everything the node held before, including its journal, is discarded.
func (d *DB) RestoreFrom(r io.Reader) error {
	un, err := d.wlock()
	if err != nil {
		return err
	}
	defer un()

	sc := bufio.NewReaderSize(r, 1<<20)
	line, err := sc.ReadBytes('\n')
	if err != nil {
		return errors.Join(ErrCorrupt, errors.New("snapshot: no header"), err)
	}
	var h snapHeader
	if err := json.Unmarshal(line, &h); err != nil || h.Snapshot != 1 {
		return errors.Join(ErrCorrupt, errors.New("snapshot: bad header"))
	}
	if err := d.resetLocked(); err != nil {
		return err
	}
	d.maxT = h.MaxT
	for {
		line, err := sc.ReadBytes('\n')
		if len(bytes.TrimSpace(line)) > 0 {
			var x rec
			if jerr := json.Unmarshal(line, &x); jerr != nil {
				return errors.Join(ErrCorrupt, jerr)
			}
			if werr := d.write(&x); werr != nil {
				return werr
			}
		}
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

// resetLocked drops the in-memory state and every journal and checkpoint file, and starts a fresh journal.
func (d *DB) resetLocked() error {
	if d.w != nil {
		_ = d.w.Close()
	}
	d.rmu.Lock()
	for id, f := range d.readers {
		f.Close()
		delete(d.readers, id)
	}
	d.rmu.Unlock()
	ids, err := listFiles(d.opts.Dir)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if err := os.Remove(joinDir(d.opts.Dir, fileName(id))); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if err := os.Remove(joinDir(d.opts.Dir, ckptName)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	d.ix = newIndex()
	d.cur, d.size, d.dirty, d.opsSince = 1, 0, false, 0
	return d.openWriter()
}
