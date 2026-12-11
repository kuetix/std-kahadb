package store

import (
	"sort"
)

// rec is one journalled mutation.
type rec struct {
	O string  `json:"o"`           // op
	K string  `json:"k"`           // key
	V string  `json:"v,omitempty"` // value (set)
	M string  `json:"m,omitempty"` // member (sadd/srem/zadd/zrem)
	S float64 `json:"s,omitempty"` // score (zadd)
	X int64   `json:"x,omitempty"` // absolute expiry, unix ms (set/expire)
}

type strEntry struct {
	val string // inline value (when ref == nil)
	ref *loc   // journal location of a large value
	exp int64  // unix ms, 0 = never
	vol bool   // volatile: never journalled, lost on restart
}

// deque is a double-ended list; index 0 is the head (LPUSH side).
type deque struct {
	buf  []string
	head int
	n    int
}

func (d *deque) grow() {
	nb := make([]string, max(8, len(d.buf)*2))
	for i := 0; i < d.n; i++ {
		nb[i] = d.buf[(d.head+i)%len(d.buf)]
	}
	d.buf, d.head = nb, 0
}
func (d *deque) pushFront(v string) {
	if d.n == len(d.buf) {
		d.grow()
	}
	d.head = (d.head - 1 + len(d.buf)) % len(d.buf)
	d.buf[d.head] = v
	d.n++
}
func (d *deque) pushBack(v string) {
	if d.n == len(d.buf) {
		d.grow()
	}
	d.buf[(d.head+d.n)%len(d.buf)] = v
	d.n++
}
func (d *deque) popFront() (string, bool) {
	if d.n == 0 {
		return "", false
	}
	v := d.buf[d.head]
	d.buf[d.head] = ""
	d.head = (d.head + 1) % len(d.buf)
	d.n--
	return v, true
}
func (d *deque) popBack() (string, bool) {
	if d.n == 0 {
		return "", false
	}
	i := (d.head + d.n - 1) % len(d.buf)
	v := d.buf[i]
	d.buf[i] = ""
	d.n--
	return v, true
}
func (d *deque) at(i int) string { return d.buf[(d.head+i)%len(d.buf)] }
func (d *deque) slice() []string {
	out := make([]string, d.n)
	for i := range out {
		out[i] = d.at(i)
	}
	return out
}

type index struct {
	strs  map[string]*strEntry
	lists map[string]*deque
	sets  map[string]map[string]struct{}
	zs    map[string]map[string]float64
}

func newIndex() *index {
	return &index{
		strs:  map[string]*strEntry{},
		lists: map[string]*deque{},
		sets:  map[string]map[string]struct{}{},
		zs:    map[string]map[string]float64{},
	}
}

func (ix *index) del(key string) bool {
	_, a := ix.strs[key]
	_, b := ix.lists[key]
	_, c := ix.sets[key]
	_, d := ix.zs[key]
	delete(ix.strs, key)
	delete(ix.lists, key)
	delete(ix.sets, key)
	delete(ix.zs, key)
	return a || b || c || d
}

// apply mutates the index for one record. It is the single source of truth for
// both live writes and journal replay, so recovery cannot drift from runtime.
// l is the record's own journal location (zero for volatile writes).
func (d *DB) apply(r *rec, l loc) {
	ix := d.ix
	switch r.O {
	case "set":
		ix.del(r.K)
		ix.strs[r.K] = d.newStr(r.V, l, r.X, false)
	case "vset": // never journalled; only used live
		ix.del(r.K)
		ix.strs[r.K] = &strEntry{val: r.V, exp: r.X, vol: true}
	case "del":
		ix.del(r.K)
	case "husk": // an expired string left in the index; a local clean-up, never journalled
		delete(ix.strs, r.K)
	case "expire":
		if e := ix.strs[r.K]; e != nil {
			e.exp = r.X
		}
	case "lpush", "rpush":
		q := ix.lists[r.K]
		if q == nil {
			q = &deque{}
			ix.lists[r.K] = q
		}
		if r.O == "lpush" {
			q.pushFront(r.V)
		} else {
			q.pushBack(r.V)
		}
	case "lpop", "rpop":
		if q := ix.lists[r.K]; q != nil {
			if r.O == "lpop" {
				q.popFront()
			} else {
				q.popBack()
			}
			if q.n == 0 {
				delete(ix.lists, r.K)
			}
		}
	case "sadd":
		s := ix.sets[r.K]
		if s == nil {
			s = map[string]struct{}{}
			ix.sets[r.K] = s
		}
		s[r.M] = struct{}{}
	case "srem":
		if s := ix.sets[r.K]; s != nil {
			delete(s, r.M)
			if len(s) == 0 {
				delete(ix.sets, r.K)
			}
		}
	case "zadd":
		z := ix.zs[r.K]
		if z == nil {
			z = map[string]float64{}
			ix.zs[r.K] = z
		}
		z[r.M] = r.S
	case "zrem":
		if z := ix.zs[r.K]; z != nil {
			delete(z, r.M)
			if len(z) == 0 {
				delete(ix.zs, r.K)
			}
		}
	}
}

func (d *DB) newStr(v string, l loc, exp int64, vol bool) *strEntry {
	if !vol && l.Len > 0 && len(v) > d.opts.InlineMax {
		cp := l
		return &strEntry{ref: &cp, exp: exp}
	}
	return &strEntry{val: v, exp: exp, vol: vol}
}

// valueOf returns an entry's value, reading it back from the journal when it
// was offloaded. Callers hold d.mu.
func (d *DB) valueOf(e *strEntry) (string, error) {
	if e.ref == nil {
		return e.val, nil
	}
	return d.readValue(*e.ref)
}

// rangeIdx resolves Redis-style [start, stop] (negative = from the end).
func rangeIdx(n, start, stop int) (int, int, bool) {
	if start < 0 {
		start += n
	}
	if stop < 0 {
		stop += n
	}
	if start < 0 {
		start = 0
	}
	if stop >= n {
		stop = n - 1
	}
	if start > stop || start >= n {
		return 0, 0, false
	}
	return start, stop, true
}

func sortedZ(z map[string]float64) []string {
	out := make([]string, 0, len(z))
	for m := range z {
		out = append(out, m)
	}
	sort.Slice(out, func(i, j int) bool {
		if z[out[i]] != z[out[j]] {
			return z[out[i]] < z[out[j]]
		}
		return out[i] < out[j]
	})
	return out
}
