package store

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
)

const ckptName = "index.ckpt"

type snapStr struct {
	K string `json:"k"`
	V string `json:"v,omitempty"`
	R *loc   `json:"r,omitempty"`
	X int64  `json:"x,omitempty"`
}
type snapZ struct {
	M string  `json:"m"`
	S float64 `json:"s"`
}

// checkpoint is the persisted index plus the journal position to replay from.
type checkpoint struct {
	Version int                 `json:"version"`
	File    uint32              `json:"file"`
	Off     int64               `json:"off"`
	Strs    []snapStr           `json:"strs"`
	Lists   map[string][]string `json:"lists"`
	Sets    map[string][]string `json:"sets"`
	Zsets   map[string][]snapZ  `json:"zsets"`
}

func loadCheckpoint(dir string) (*checkpoint, error) {
	b, err := os.ReadFile(joinDir(dir, ckptName))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var ck checkpoint
	if err := json.Unmarshal(b, &ck); err != nil || ck.Version != 1 {
		// The checkpoint is a cache of the journal, but old files may be GC'd,
		// so a damaged one must stop startup instead of silently losing data.
		return nil, errors.Join(ErrCorrupt, errors.New("unreadable "+ckptName), err)
	}
	return &ck, nil
}

func (d *DB) restore(ck *checkpoint) {
	for _, s := range ck.Strs {
		e := &strEntry{val: s.V, ref: s.R, exp: s.X}
		d.ix.strs[s.K] = e
	}
	for k, items := range ck.Lists {
		q := &deque{}
		for _, v := range items {
			q.pushBack(v)
		}
		d.ix.lists[k] = q
	}
	for k, ms := range ck.Sets {
		s := make(map[string]struct{}, len(ms))
		for _, m := range ms {
			s[m] = struct{}{}
		}
		d.ix.sets[k] = s
	}
	for k, zs := range ck.Zsets {
		z := make(map[string]float64, len(zs))
		for _, e := range zs {
			z[e.M] = e.S
		}
		d.ix.zs[k] = z
	}
}

// Checkpoint snapshots the index and garbage-collects journal files that are
// no longer needed.
func (d *DB) Checkpoint() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return ErrClosed
	}
	return d.checkpointLocked()
}

func (d *DB) checkpointLocked() error {
	if d.opsSince == 0 {
		return nil
	}
	// Start a fresh file so everything before it becomes collectable.
	if d.size > 0 {
		if err := d.rotate(); err != nil {
			return err
		}
	}
	now := d.gcNow()
	ck := checkpoint{Version: 1, File: d.cur, Off: d.size,
		Lists: map[string][]string{}, Sets: map[string][]string{}, Zsets: map[string][]snapZ{}}
	for k, e := range d.ix.strs {
		if e.vol || e.expired(now) {
			continue
		}
		ck.Strs = append(ck.Strs, snapStr{K: k, V: e.val, R: e.ref, X: e.exp})
	}
	sort.Slice(ck.Strs, func(i, j int) bool { return ck.Strs[i].K < ck.Strs[j].K })
	for k, q := range d.ix.lists {
		ck.Lists[k] = q.slice()
	}
	for k, s := range d.ix.sets {
		ms := make([]string, 0, len(s))
		for m := range s {
			ms = append(ms, m)
		}
		sort.Strings(ms)
		ck.Sets[k] = ms
	}
	for k, z := range d.ix.zs {
		for _, m := range sortedZ(z) {
			ck.Zsets[k] = append(ck.Zsets[k], snapZ{M: m, S: z[m]})
		}
	}
	b, err := json.Marshal(&ck)
	if err != nil {
		return err
	}
	tmp := joinDir(d.opts.Dir, ckptName+".tmp")
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(b); err != nil {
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
	if err := os.Rename(tmp, joinDir(d.opts.Dir, ckptName)); err != nil {
		return err
	}
	if err := syncDir(d.opts.Dir); err != nil {
		return err
	}
	d.opsSince = 0
	d.lastCkpt = d.opts.Now()
	return d.gcLocked(ck.File)
}

// gcLocked deletes journal files before `upto` that hold no live value.
func (d *DB) gcLocked(upto uint32) error {
	live := map[uint32]bool{}
	for _, e := range d.ix.strs {
		if e.ref != nil {
			live[e.ref.File] = true
		}
	}
	ids, err := listFiles(d.opts.Dir)
	if err != nil {
		return err
	}
	for _, id := range ids {
		if id >= upto || live[id] {
			continue
		}
		d.rmu.Lock()
		if f := d.readers[id]; f != nil {
			f.Close()
			delete(d.readers, id)
		}
		d.rmu.Unlock()
		if err := os.Remove(joinDir(d.opts.Dir, fileName(id))); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	return nil
}
