package store

import (
	"sort"
	"time"
)

func (d *DB) wlock() (func(), error) {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrClosed
	}
	return d.mu.Unlock, nil
}

func (d *DB) rlock() (func(), error) {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, ErrClosed
	}
	return d.mu.RUnlock, nil
}

// ---- strings -------------------------------------------------------------

func (d *DB) isVolStr(key string) bool {
	e := d.ix.strs[key]
	if e == nil || !e.vol {
		return false
	}
	_, l := d.ix.lists[key]
	_, s := d.ix.sets[key]
	_, z := d.ix.zs[key]
	return !l && !s && !z
}

// Get returns the value and whether the key exists.
func (d *DB) Get(key string) (string, bool, error) {
	un, err := d.rlock()
	if err != nil {
		return "", false, err
	}
	defer un()
	e := d.liveStr(key)
	if e == nil {
		return "", false, nil
	}
	v, err := d.valueOf(e)
	return v, err == nil, err
}

func (d *DB) existsLocked(key string) bool {
	if d.liveStr(key) != nil {
		return true
	}
	if _, ok := d.ix.lists[key]; ok {
		return true
	}
	if _, ok := d.ix.sets[key]; ok {
		return true
	}
	_, ok := d.ix.zs[key]
	return ok
}

func (d *DB) Exists(key string) (bool, error) {
	un, err := d.rlock()
	if err != nil {
		return false, err
	}
	defer un()
	return d.existsLocked(key), nil
}

// TTL returns the time left on a string key. ok is false for a missing key;
// ttl is 0 with ok true for a key that never expires.
func (d *DB) TTL(key string) (ttl time.Duration, ok bool, err error) {
	un, err := d.rlock()
	if err != nil {
		return 0, false, err
	}
	defer un()
	e := d.liveStr(key)
	if e == nil {
		return 0, false, nil
	}
	if e.exp == 0 {
		return 0, true, nil
	}
	return time.Duration(e.exp-d.nowMs()) * time.Millisecond, true, nil
}

// ---- lists ---------------------------------------------------------------

func (d *DB) LLen(key string) (int, error) {
	un, err := d.rlock()
	if err != nil {
		return 0, err
	}
	defer un()
	if q := d.ix.lists[key]; q != nil {
		return q.n, nil
	}
	return 0, nil
}

// LRange returns items [start, stop] from the head (negative = from the tail).
func (d *DB) LRange(key string, start, stop int) ([]string, error) {
	un, err := d.rlock()
	if err != nil {
		return nil, err
	}
	defer un()
	q := d.ix.lists[key]
	if q == nil {
		return []string{}, nil
	}
	a, b, ok := rangeIdx(q.n, start, stop)
	if !ok {
		return []string{}, nil
	}
	out := make([]string, 0, b-a+1)
	for i := a; i <= b; i++ {
		out = append(out, q.at(i))
	}
	return out, nil
}

// ---- sets ----------------------------------------------------------------

// SMembers returns the members sorted, so callers see a stable order.
func (d *DB) SMembers(key string) ([]string, error) {
	un, err := d.rlock()
	if err != nil {
		return nil, err
	}
	defer un()
	out := make([]string, 0, len(d.ix.sets[key]))
	for m := range d.ix.sets[key] {
		out = append(out, m)
	}
	sort.Strings(out)
	return out, nil
}

func (d *DB) SCard(key string) (int, error) {
	un, err := d.rlock()
	if err != nil {
		return 0, err
	}
	defer un()
	return len(d.ix.sets[key]), nil
}

func (d *DB) SIsMember(key, member string) (bool, error) {
	un, err := d.rlock()
	if err != nil {
		return false, err
	}
	defer un()
	_, ok := d.ix.sets[key][member]
	return ok, nil
}

// ---- sorted sets ---------------------------------------------------------

func (d *DB) ZScore(key, member string) (float64, bool, error) {
	un, err := d.rlock()
	if err != nil {
		return 0, false, err
	}
	defer un()
	s, ok := d.ix.zs[key][member]
	return s, ok, nil
}

// ZRange returns members [start, stop] ordered by score, then name.
func (d *DB) ZRange(key string, start, stop int) ([]string, error) {
	un, err := d.rlock()
	if err != nil {
		return nil, err
	}
	defer un()
	all := sortedZ(d.ix.zs[key])
	a, b, ok := rangeIdx(len(all), start, stop)
	if !ok {
		return []string{}, nil
	}
	return all[a : b+1], nil
}

func (d *DB) ZCard(key string) (int, error) {
	un, err := d.rlock()
	if err != nil {
		return 0, err
	}
	defer un()
	return len(d.ix.zs[key]), nil
}

// ---- introspection -------------------------------------------------------

type Stats struct {
	Strings, Lists, Sets, SortedSets int
	Offloaded                        int // string values living only in the journal
	Volatile                         int
	JournalFiles                     int
	JournalBytes                     int64
	CurrentFile                      uint32
	OpsSinceCheckpoint               int
	LastCheckpoint                   time.Time
}

func (d *DB) Stats() (Stats, error) {
	un, err := d.rlock()
	if err != nil {
		return Stats{}, err
	}
	defer un()
	s := Stats{Lists: len(d.ix.lists), Sets: len(d.ix.sets), SortedSets: len(d.ix.zs),
		CurrentFile: d.cur, OpsSinceCheckpoint: d.opsSince, LastCheckpoint: d.lastCkpt}
	now := d.nowMs()
	for _, e := range d.ix.strs {
		if e.expired(now) {
			continue
		}
		s.Strings++
		if e.ref != nil {
			s.Offloaded++
		}
		if e.vol {
			s.Volatile++
		}
	}
	ids, _ := listFiles(d.opts.Dir)
	s.JournalFiles = len(ids)
	for _, id := range ids {
		if fi, err := osStat(joinDir(d.opts.Dir, fileName(id))); err == nil {
			s.JournalBytes += fi
		}
	}
	return s, nil
}
