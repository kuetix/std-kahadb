package store

import (
	"encoding/json"
	"errors"
	"strconv"
	"time"
)

// Every write goes through one path: build a cmd, eval it against the index, journal and apply the effects.
//
//	cmd      what the caller asked for, plus T (the proposer's clock) and Ttl.
//	eval     a function of (index, cmd) only. It never reads the local clock or anything node-local, so two
//	         replicas holding the same state that evaluate the same cmd reach the same result and the same effects.
//	effects  the records that change the index (set, del, lpush...). They are what the journal stores, so the
//	         on-disk format is unchanged.
//
// Single node: submit evaluates under the write lock and journals the effects. A replicated log (see
// DESIGN-REPLICATION.md) replaces submit: the leader proposes the cmd and every replica runs eval + apply.
// That is why ops that return something derived from state (LPop, Incr, Del...) get their result from eval,
// not from a read made before the write.

// cmd is one client operation.
type cmd struct {
	Op  string  `json:"op"` // set setv del expire incr lpush rpush lpop rpop sadd srem zadd zrem
	K   string  `json:"k"`
	V   string  `json:"v,omitempty"`
	M   string  `json:"m,omitempty"`
	S   float64 `json:"s,omitempty"`
	N   int64   `json:"n,omitempty"`   // incr delta
	Ttl int64   `json:"ttl,omitempty"` // ms; expiry is T+Ttl
	T   int64   `json:"t"`             // unix ms on the proposer: eval's only notion of "now"
}

// result is what a cmd answers.
type Result struct {
	B bool   // changed / existed / found
	N int64  // incr value, list length
	V string // popped value
}

// effect is one index change. vol effects are applied but never journalled (volatile values).
type effect struct {
	r   rec
	vol bool
}

func (c *cmd) expiry() int64 {
	if c.Ttl <= 0 {
		return 0
	}
	return c.T + c.Ttl
}

// liveAt is liveStr for an explicit clock.
func (d *DB) liveAt(key string, now int64) *strEntry {
	e := d.ix.strs[key]
	if e == nil || e.expired(now) {
		return nil
	}
	return e
}

func (d *DB) existsAt(key string, now int64) bool {
	if d.liveAt(key, now) != nil {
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

// eval computes a command's result and effects from the current index. It must stay deterministic: no
// time.Now, no randomness, no map-order dependence. Callers hold d.mu (write).
func (d *DB) eval(c *cmd) (Result, []effect, error) {
	switch c.Op {
	case "set":
		return Result{}, []effect{{r: rec{O: "set", K: c.K, V: c.V, X: c.expiry()}}}, nil

	case "setv":
		// A durable value under this key must not come back from the journal.
		var fx []effect
		if d.existsAt(c.K, c.T) && !d.isVolStr(c.K) {
			fx = append(fx, effect{r: rec{O: "del", K: c.K}})
		}
		return Result{}, append(fx, effect{r: rec{O: "vset", K: c.K, V: c.V, X: c.expiry()}, vol: true}), nil

	case "del":
		if !d.existsAt(c.K, c.T) {
			return Result{}, []effect{{r: rec{O: "husk", K: c.K}, vol: true}}, nil // an expired husk, if any
		}
		return Result{B: true}, []effect{{r: rec{O: "del", K: c.K}, vol: d.isVolStr(c.K)}}, nil

	case "expire":
		e := d.liveAt(c.K, c.T)
		if e == nil {
			return Result{}, nil, nil
		}
		return Result{B: true}, []effect{{r: rec{O: "expire", K: c.K, X: c.expiry()}, vol: e.vol}}, nil

	case "incr":
		var cur, exp int64
		var vol bool
		var fx []effect
		if e := d.liveAt(c.K, c.T); e != nil {
			v, err := d.valueOf(e)
			if err != nil {
				return Result{}, nil, err
			}
			if cur, err = strconv.ParseInt(v, 10, 64); err != nil {
				return Result{}, nil, ErrNotInteger
			}
			vol, exp = e.vol, e.exp
		} else {
			fx = append(fx, effect{r: rec{O: "husk", K: c.K}, vol: true})
		}
		// Journalled as a plain set of the computed value, never as "add delta": replay must not depend on
		// what happens to exist when it runs.
		next := strconv.FormatInt(cur+c.N, 10)
		o := "set"
		if vol {
			o = "vset"
		}
		return Result{N: cur + c.N}, append(fx, effect{r: rec{O: o, K: c.K, V: next, X: exp}, vol: vol}), nil

	case "lpush", "rpush":
		n := int64(1)
		if q := d.ix.lists[c.K]; q != nil {
			n += int64(q.n)
		}
		return Result{N: n}, []effect{{r: rec{O: c.Op, K: c.K, V: c.V}}}, nil

	case "lpop", "rpop":
		q := d.ix.lists[c.K]
		if q == nil || q.n == 0 {
			return Result{}, nil, nil
		}
		v := q.at(0)
		if c.Op == "rpop" {
			v = q.at(q.n - 1)
		}
		return Result{B: true, V: v}, []effect{{r: rec{O: c.Op, K: c.K}}}, nil

	case "sadd":
		if _, ok := d.ix.sets[c.K][c.M]; ok {
			return Result{}, nil, nil
		}
		return Result{B: true}, []effect{{r: rec{O: "sadd", K: c.K, M: c.M}}}, nil

	case "srem":
		if _, ok := d.ix.sets[c.K][c.M]; !ok {
			return Result{}, nil, nil
		}
		return Result{B: true}, []effect{{r: rec{O: "srem", K: c.K, M: c.M}}}, nil

	case "zadd":
		old, had := d.ix.zs[c.K][c.M]
		if had && old == c.S {
			return Result{}, nil, nil
		}
		return Result{B: !had}, []effect{{r: rec{O: "zadd", K: c.K, M: c.M, S: c.S}}}, nil

	case "zrem":
		if _, ok := d.ix.zs[c.K][c.M]; !ok {
			return Result{}, nil, nil
		}
		return Result{B: true}, []effect{{r: rec{O: "zrem", K: c.K, M: c.M}}}, nil
	}
	return Result{}, nil, ErrCorrupt
}

// Proposer sends a command to a replicated log and returns what the state machine answered once the entry
// is committed. It is how a cluster node turns local writes into replicated ones (package cluster).
type Proposer func(cmd []byte) (Response, error)

// Response is a state machine's answer to one command: the result, or the text of a deterministic error
// (for example "value is not an integer"), which every replica produces identically.
type Response struct {
	R   Result
	Err string
}

// SetProposer switches the DB to replicated mode: writes are proposed instead of journalled directly. A nil
// proposer returns to single-node mode.
func (d *DB) SetProposer(p Proposer) { d.mu.Lock(); d.proposer = p; d.mu.Unlock() }

func (d *DB) getProposer() Proposer { d.mu.RLock(); defer d.mu.RUnlock(); return d.proposer }

// submit stamps c with this node's clock and runs it. Only the proposer reads the clock; replicas run exec
// with the proposer's T.
func (d *DB) submit(c cmd) (Result, error) {
	if p := d.getProposer(); p != nil {
		return d.submitReplicated(p, c)
	}
	return d.submitLocal(c)
}

func (d *DB) submitLocal(c cmd) (Result, error) {
	un, err := d.wlock()
	if err != nil {
		return Result{}, err
	}
	defer un()
	c.T = d.nowMs()
	return d.execLocked(&c)
}

// isVolatile reports whether key currently holds a volatile string.
func (d *DB) isVolatile(key string) bool {
	d.mu.RLock()
	defer d.mu.RUnlock()
	e := d.ix.strs[key]
	return e != nil && e.vol && d.isVolStr(key)
}

// submitReplicated proposes c to the log. Volatile values never leave the leader (they are not durable, so
// they are not replicated): a command that touches one runs locally, and SetVolatile replicates only the
// removal of a durable value it overwrites.
func (d *DB) submitReplicated(p Proposer, c cmd) (Result, error) {
	switch c.Op {
	case "setv":
		un, err := d.rlock()
		if err != nil {
			return Result{}, err
		}
		durable := d.existsAt(c.K, d.nowMs()) && !d.isVolStr(c.K)
		un()
		if durable {
			if _, err := d.propose(p, cmd{Op: "del", K: c.K}); err != nil {
				return Result{}, err
			}
		}
		return d.submitLocal(c)
	case "del", "expire", "incr":
		if d.isVolatile(c.K) {
			return d.submitLocal(c)
		}
	}
	return d.propose(p, c)
}

func (d *DB) propose(p Proposer, c cmd) (Result, error) {
	c.T = d.nowMs()
	b, err := json.Marshal(&c)
	if err != nil {
		return Result{}, err
	}
	resp, err := p(b)
	if err != nil {
		return Result{}, err
	}
	return resp.R, errFromText(resp.Err)
}

func errFromText(s string) error {
	switch s {
	case "":
		return nil
	case ErrNotInteger.Error():
		return ErrNotInteger
	case ErrCorrupt.Error():
		return ErrCorrupt
	}
	return errors.New(s)
}

// ApplyCommand is what every replica (leader included) does with a committed log entry: evaluate it with the
// proposer's clock and journal the effects locally. The clock never goes backwards across commands (a new
// leader with a slow clock must not resurrect expired keys), and since it follows the log order every replica
// computes the same value.
func (d *DB) ApplyCommand(data []byte) Response {
	var c cmd
	if err := json.Unmarshal(data, &c); err != nil {
		return Response{Err: err.Error()}
	}
	un, err := d.wlock()
	if err != nil {
		return Response{Err: err.Error()}
	}
	defer un()
	if c.T < d.maxT {
		c.T = d.maxT
	} else {
		d.maxT = c.T
	}
	r, err := d.execLocked(&c)
	if err != nil {
		return Response{Err: err.Error()}
	}
	return Response{R: r}
}

// exec runs a command that already carries its proposer's T (what a replica does with a replicated cmd).
func (d *DB) exec(c cmd) (Result, error) {
	un, err := d.wlock()
	if err != nil {
		return Result{}, err
	}
	defer un()
	if c.T > d.maxT { // same bookkeeping as ApplyCommand: the command clock is what housekeeping runs on
		d.maxT = c.T
	}
	return d.execLocked(&c)
}

// execLocked evaluates c and makes its effects durable and visible. Callers hold d.mu (write).
func (d *DB) execLocked(c *cmd) (Result, error) {
	res, fx, err := d.eval(c)
	if err != nil {
		return Result{}, err
	}
	for i := range fx {
		if fx[i].vol {
			d.apply(&fx[i].r, loc{})
		} else if err := d.write(&fx[i].r); err != nil {
			return Result{}, err
		}
	}
	return res, nil
}

func ms(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	return ttl.Milliseconds()
}

// ---- the write API: thin wrappers over submit ------------------------------

// Set stores a durable value; ttl <= 0 means no expiry.
func (d *DB) Set(key, value string, ttl time.Duration) error {
	_, err := d.submit(cmd{Op: "set", K: key, V: value, Ttl: ms(ttl)})
	return err
}

// SetVolatile stores a value that is never journalled: it survives neither a restart nor a crash
// (ActiveMQ's non-persistent messages).
func (d *DB) SetVolatile(key, value string, ttl time.Duration) error {
	_, err := d.submit(cmd{Op: "setv", K: key, V: value, Ttl: ms(ttl)})
	return err
}

// Del removes a key of any type and reports whether it existed.
func (d *DB) Del(key string) (bool, error) {
	r, err := d.submit(cmd{Op: "del", K: key})
	return r.B, err
}

// Expire sets a TTL on an existing string key.
func (d *DB) Expire(key string, ttl time.Duration) (bool, error) {
	r, err := d.submit(cmd{Op: "expire", K: key, Ttl: ms(ttl)})
	return r.B, err
}

// Incr adds delta to an integer value (a missing key counts as 0).
func (d *DB) Incr(key string, delta int64) (int64, error) {
	r, err := d.submit(cmd{Op: "incr", K: key, N: delta})
	return r.N, err
}

// LPush adds at the head; RPush at the tail. RPop takes from the tail, so LPush + RPop is a FIFO queue.
func (d *DB) LPush(key, value string) (int, error) {
	r, err := d.submit(cmd{Op: "lpush", K: key, V: value})
	return int(r.N), err
}

func (d *DB) RPush(key, value string) (int, error) {
	r, err := d.submit(cmd{Op: "rpush", K: key, V: value})
	return int(r.N), err
}

func (d *DB) LPop(key string) (string, bool, error) {
	r, err := d.submit(cmd{Op: "lpop", K: key})
	return r.V, r.B, err
}

func (d *DB) RPop(key string) (string, bool, error) {
	r, err := d.submit(cmd{Op: "rpop", K: key})
	return r.V, r.B, err
}

func (d *DB) SAdd(key, member string) (bool, error) {
	r, err := d.submit(cmd{Op: "sadd", K: key, M: member})
	return r.B, err
}

func (d *DB) SRem(key, member string) (bool, error) {
	r, err := d.submit(cmd{Op: "srem", K: key, M: member})
	return r.B, err
}

// ZAdd inserts or re-scores a member; it reports whether the member is new.
func (d *DB) ZAdd(key, member string, score float64) (bool, error) {
	r, err := d.submit(cmd{Op: "zadd", K: key, M: member, S: score})
	return r.B, err
}

func (d *DB) ZRem(key, member string) (bool, error) {
	r, err := d.submit(cmd{Op: "zrem", K: key, M: member})
	return r.B, err
}
