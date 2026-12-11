package store

import (
	"bytes"
	"fmt"
	"math/rand"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// The contract replication depends on: the same command stream, applied by nodes whose journals, inline
// thresholds and local clocks all differ, yields the same results and the same state. If this test fails,
// replicas of a cluster would silently diverge.
func TestReplicasAreDeterministic(t *testing.T) {
	for seed := int64(1); seed <= 12; seed++ {
		rng := rand.New(rand.NewSource(seed))
		now := int64(1_700_000_000_000)
		var clockA atomic.Int64 // the DB's background goroutines read this one; the test's own `now` stays plain
		clockA.Store(now)
		dirA, dirB := t.TempDir(), t.TempDir()
		// A's clock follows the command times; B's clock is years away (the real one). Results must not depend on it.
		a := open(t, dirA, func(o *Options) {
			o.MaxFileBytes = 1200
			o.InlineMax = 16
			// A's directory is copied mid-test to simulate a crash; a background checkpoint deleting journal files
			// under the copy would be a race in the test, not in the store.
			o.CheckpointInterval, o.CheckpointOps = 1000*time.Hour, 1<<30
			o.Now = func() time.Time { return time.UnixMilli(clockA.Load()) }
		})
		b := open(t, dirB, func(o *Options) { o.InlineMax = 4096 })
		keys := []string{"a", "b", "c", "d", "e"}

		for step := 0; step < 700; step++ {
			now += int64(rng.Intn(400))
			if rng.Intn(60) == 0 {
				now += 20_000 // let TTLs lapse
			}
			k := keys[rng.Intn(len(keys))]
			v := fmt.Sprintf("v%d-%s", rng.Intn(40), strings.Repeat("x", rng.Intn(50)))
			clockA.Store(now)
			c := cmd{K: k, V: v, M: fmt.Sprintf("m%d", rng.Intn(6)), T: now}
			switch rng.Intn(16) {
			case 0, 1:
				c.Op, c.Ttl = "set", int64(rng.Intn(3))*5000
			case 2:
				c.Op = "setv"
				c.Ttl = int64(rng.Intn(2)) * 3000
			case 3:
				c.Op = "del"
			case 4:
				c.Op, c.Ttl = "expire", 1000+int64(rng.Intn(9000))
			case 5:
				c.Op, c.N, c.V = "incr", int64(rng.Intn(9))-3, ""
			case 6:
				c.Op = "set"
				c.V = fmt.Sprint(rng.Intn(100)) // an integer for incr to find
			case 7, 8:
				c.Op = "lpush"
			case 9:
				c.Op = "rpush"
			case 10:
				c.Op = []string{"lpop", "rpop"}[rng.Intn(2)]
			case 11:
				c.Op = "sadd"
			case 12:
				c.Op = "srem"
			case 13, 14:
				c.Op, c.S = "zadd", float64(rng.Intn(5))
			default:
				c.Op = "zrem"
			}
			if rng.Intn(25) == 0 { // housekeeping at arbitrary moments, as the background loop does
				a.PurgeExpired()
				b.PurgeExpired()
			}
			ra, ea := a.exec(c)
			rb, eb := b.exec(c)
			if ra != rb || fmt.Sprint(ea) != fmt.Sprint(eb) {
				t.Fatalf("seed %d step %d %+v: replicas answered differently: %+v/%v vs %+v/%v", seed, step, c, ra, ea, rb, eb)
			}
			if step%50 == 0 {
				ha, _ := a.StateHash(now, true)
				hb, _ := b.StateHash(now, true)
				if ha != hb {
					t.Fatalf("seed %d step %d: state diverged after %+v", seed, step, c)
				}
			}
		}
		for _, at := range []int64{now, now + 5000, now + 60_000} {
			ha, _ := a.StateHash(at, true)
			hb, _ := b.StateHash(at, true)
			if ha != hb {
				t.Fatalf("seed %d: final state differs as of %d", seed, at)
			}
		}

		// A node recovering from its journal (no checkpoint: a crash) must land on the same durable state.
		copyDir := crashCopy(t, dirA)
		r := open(t, copyDir)
		ha, _ := a.StateHash(now, false)
		hr, _ := r.StateHash(now, false)
		if ha != hr {
			t.Fatalf("seed %d: journal replay differs from the live node", seed)
		}
		r.Close()
		a.Close()
		b.Close()
	}
}

func TestStateHashIgnoresExpiredHusksAndOffsets(t *testing.T) {
	a := open(t, t.TempDir(), func(o *Options) { o.InlineMax = 4 })
	b := open(t, t.TempDir(), func(o *Options) { o.InlineMax = 4096 })
	for _, d := range []*DB{a, b} {
		d.exec(cmd{Op: "set", K: "x", V: strings.Repeat("v", 50), T: 1000})
		d.exec(cmd{Op: "set", K: "gone", V: "1", Ttl: 10, T: 1000})
	}
	b.exec(cmd{Op: "del", K: "gone", T: 5000}) // b cleaned the husk, a still holds it
	ha, _ := a.StateHash(5000, true)
	hb, _ := b.StateHash(5000, true)
	if ha != hb {
		t.Fatal("an expired husk must not change the hash")
	}
	b.exec(cmd{Op: "set", K: "x", V: "different", T: 5001})
	if hb2, _ := b.StateHash(5001, true); hb2 == ha {
		t.Fatal("a value change must change the hash")
	}
}

// A snapshot restores to the same logical state on a node with a different layout, and replaces whatever that
// node held before.
func TestSnapshotRoundTrip(t *testing.T) {
	for seed := int64(1); seed <= 6; seed++ {
		rng := rand.New(rand.NewSource(seed))
		a := open(t, t.TempDir(), func(o *Options) { o.InlineMax = 16; o.MaxFileBytes = 900 })
		now := int64(1_700_000_000_000)
		for step := 0; step < 500; step++ {
			now += int64(rng.Intn(300))
			k := []string{"a", "b", "c", "d"}[rng.Intn(4)]
			c := cmd{K: k, V: strings.Repeat("v", rng.Intn(60)), M: fmt.Sprint(rng.Intn(5)), T: now}
			c.Op = []string{"set", "set", "lpush", "rpush", "lpop", "sadd", "srem", "zadd", "zrem", "del", "incr"}[rng.Intn(11)]
			if c.Op == "set" && rng.Intn(3) == 0 {
				c.Ttl = 2000
			}
			if c.Op == "zadd" {
				c.S = float64(rng.Intn(4))
			}
			c.N = 1
			a.exec(c)
		}
		snap, err := a.SnapshotBytes()
		if err != nil {
			t.Fatal(err)
		}
		b := open(t, t.TempDir())
		b.exec(cmd{Op: "set", K: "junk", V: "must disappear", T: 1})
		b.exec(cmd{Op: "lpush", K: "junkl", V: "x", T: 1})
		if err := b.RestoreFrom(bytes.NewReader(snap)); err != nil {
			t.Fatal(err)
		}
		ha, _ := a.StateHash(now, false)
		hb, _ := b.StateHash(now, false)
		if ha != hb {
			t.Fatalf("seed %d: restored state differs from the original", seed)
		}
		// and the restored node keeps behaving identically afterwards
		for i := 0; i < 50; i++ {
			now += 100
			c := cmd{Op: "lpush", K: "a", V: fmt.Sprint(i), T: now}
			ra, _ := a.exec(c)
			rb, _ := b.exec(c)
			if ra != rb {
				t.Fatalf("seed %d: diverged after restore", seed)
			}
		}
		// a restored node must also survive its own restart
		dir := b.opts.Dir
		b.Close()
		b2, err := Open(Options{Dir: dir})
		if err != nil {
			t.Fatal(err)
		}
		hb2, _ := b2.StateHash(now, false)
		ha2, _ := a.StateHash(now, false)
		if ha2 != hb2 {
			t.Fatalf("seed %d: restored node lost state across a restart", seed)
		}
		b2.Close()
		a.Close()
	}
}
