package store

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"math"
	"sort"
	"strconv"
)

// StateHash is a digest of the logical contents as of `now` (unix ms): every key with its value, expiry and
// type, in a canonical order. Two replicas that applied the same commands have the same hash, whatever their
// journals, offsets, clocks, checkpoints or expired leftovers look like. Entries already expired at `now` are
// left out, so a node that never saw an expired key and one that still holds its husk agree.
//
// Volatile values are included only when includeVolatile is set: they are not journalled, so a restarted node
// legitimately differs.
func (d *DB) StateHash(now int64, includeVolatile bool) (string, error) {
	un, err := d.rlock()
	if err != nil {
		return "", err
	}
	defer un()
	h := sha256.New()
	put := func(s string) {
		var n [4]byte
		binary.BigEndian.PutUint32(n[:], uint32(len(s)))
		h.Write(n[:])
		h.Write([]byte(s))
	}
	putN := func(v int64) {
		var n [8]byte
		binary.BigEndian.PutUint64(n[:], uint64(v))
		h.Write(n[:])
	}

	keys := make([]string, 0, len(d.ix.strs))
	for k, e := range d.ix.strs {
		if e.expired(now) || (e.vol && !includeVolatile) {
			continue
		}
		keys = append(keys, k)
	}
	sort.Strings(keys)
	put("strings")
	for _, k := range keys {
		e := d.ix.strs[k]
		v, err := d.valueOf(e)
		if err != nil {
			return "", err
		}
		put(k)
		put(v)
		putN(e.exp)
	}

	put("lists")
	keys = keys[:0]
	for k := range d.ix.lists {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		put(k)
		items := d.ix.lists[k].slice()
		putN(int64(len(items)))
		for _, it := range items {
			put(it)
		}
	}

	put("sets")
	keys = keys[:0]
	for k := range d.ix.sets {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		put(k)
		ms := make([]string, 0, len(d.ix.sets[k]))
		for m := range d.ix.sets[k] {
			ms = append(ms, m)
		}
		sort.Strings(ms)
		putN(int64(len(ms)))
		for _, m := range ms {
			put(m)
		}
	}

	put("zsets")
	keys = keys[:0]
	for k := range d.ix.zs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		put(k)
		ms := sortedZ(d.ix.zs[k])
		putN(int64(len(ms)))
		for _, m := range ms {
			put(m)
			putN(int64(math.Float64bits(d.ix.zs[k][m])))
		}
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// StateSummary is a per-key digest in canonical order, for finding where two replicas differ when their
// StateHash values do not match (diagnostics and tests; it takes the same arguments as StateHash).
func (d *DB) StateSummary(now int64, includeVolatile bool) ([]string, error) {
	un, err := d.rlock()
	if err != nil {
		return nil, err
	}
	defer un()
	short := func(parts ...string) string {
		h := sha256.New()
		for _, p := range parts {
			var n [4]byte
			binary.BigEndian.PutUint32(n[:], uint32(len(p)))
			h.Write(n[:])
			h.Write([]byte(p))
		}
		return hex.EncodeToString(h.Sum(nil))[:12]
	}
	var out []string
	keys := []string{}
	for k, e := range d.ix.strs {
		if e.expired(now) || (e.vol && !includeVolatile) {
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
		out = append(out, "str "+k+" len="+itoa(len(v))+" exp="+itoa(int(e.exp))+" h="+short(v))
	}
	keys = keys[:0]
	for k := range d.ix.lists {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		items := d.ix.lists[k].slice()
		out = append(out, "list "+k+" n="+itoa(len(items))+" h="+short(items...))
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
		out = append(out, "set "+k+" n="+itoa(len(ms))+" h="+short(ms...))
	}
	keys = keys[:0]
	for k := range d.ix.zs {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		out = append(out, "zset "+k+" n="+itoa(len(d.ix.zs[k])))
	}
	return out, nil
}

func itoa(n int) string { return strconv.Itoa(n) }
