package cluster

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Writers, consumers and a counter run against a 3-node cluster while nodes are killed and restarted and links
// are cut and healed at random. Afterwards, the invariants that make a replicated queue trustworthy:
//
//	no acknowledged push is lost       (it is still queued, or an acknowledged pop returned it; at most one
//	                                    item per pop whose outcome was unknown may be unaccounted for)
//	no message is delivered twice      (an id is returned by at most one acknowledged pop, and never both
//	                                    popped and still queued)
//	nothing appears from nowhere       (everything queued was pushed by someone)
//	the counter is exact up to the unknown outcomes
//	all replicas end up identical
func TestChaosKeepsAcknowledgedWrites(t *testing.T) {
	dur := 12 * time.Second
	if testing.Short() {
		dur = 4 * time.Second
	}
	seed := time.Now().UnixNano()
	t.Logf("seed %d", seed)
	rng := rand.New(rand.NewSource(seed))
	var rmu sync.Mutex
	rnd := func(n int) int { rmu.Lock(); defer rmu.Unlock(); return rng.Intn(n) }

	c := newTC(t, 3)
	c.leader()

	var (
		mu        sync.Mutex
		pushedOK  = map[string]bool{}
		attempted = map[string]bool{}
		popped    = map[string]int{}
		unkPops   int
		okIncr    int64
		unkIncr   int64
		stop      = make(chan struct{})
		wg        sync.WaitGroup
	)
	// every call goes to some live node; a node that is not the leader refuses cleanly and we try another
	try := func(f func(n *Node) error) (applied bool, unknown bool) {
		nodes := c.live()
		for i := range nodes {
			n := nodes[(i+rnd(len(nodes)))%len(nodes)]
			err := f(n)
			var nl ErrNotLeader
			switch {
			case err == nil:
				return true, false
			case errors.As(err, &nl):
				continue
			default:
				return false, true
			}
		}
		return false, false
	}

	for p := 0; p < 3; p++ {
		wg.Add(1)
		go func(p int) {
			defer wg.Done()
			for i := 0; ; i++ {
				select {
				case <-stop:
					return
				default:
				}
				id := fmt.Sprintf("p%d-%d", p, i)
				mu.Lock()
				attempted[id] = true
				mu.Unlock()
				ok, _ := try(func(n *Node) error { _, err := n.DB.LPush("q", id); return err })
				if ok {
					mu.Lock()
					pushedOK[id] = true
					mu.Unlock()
				}
				time.Sleep(time.Duration(rnd(4)) * time.Millisecond)
			}
		}(p)
	}
	for k := 0; k < 2; k++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				var v string
				var got bool
				ok, unk := try(func(n *Node) error {
					var err error
					v, got, err = n.DB.RPop("q")
					return err
				})
				mu.Lock()
				if ok && got {
					popped[v]++
				} else if unk {
					unkPops++
				}
				mu.Unlock()
				time.Sleep(time.Duration(rnd(6)) * time.Millisecond)
			}
		}()
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case <-stop:
				return
			default:
			}
			ok, unk := try(func(n *Node) error { _, err := n.DB.Incr("c", 1); return err })
			if ok {
				atomic.AddInt64(&okIncr, 1)
			} else if unk {
				atomic.AddInt64(&unkIncr, 1)
			}
			time.Sleep(time.Duration(rnd(5)) * time.Millisecond)
		}
	}()

	// the chaos
	dead := ""
	end := time.Now().Add(dur)
	for time.Now().Before(end) {
		time.Sleep(time.Duration(200+rnd(500)) * time.Millisecond)
		switch rnd(4) {
		case 0:
			if dead == "" {
				dead = c.ids[rnd(3)]
				c.kill(dead)
			}
		case 1:
			if dead != "" {
				c.start(dead)
				dead = ""
			}
		case 2:
			c.partition(c.ids[rnd(3)])
		case 3:
			c.heal()
		}
	}
	close(stop)
	wg.Wait()
	c.heal()
	if dead != "" {
		c.start(dead)
	}
	c.converge()

	l := c.leader()
	final, _ := l.DB.LRange("q", 0, -1)
	queued := map[string]bool{}
	for _, id := range final {
		if queued[id] {
			t.Fatalf("%s is queued twice", id)
		}
		queued[id] = true
		if !attempted[id] {
			t.Fatalf("%s is in the queue but nobody pushed it", id)
		}
		if popped[id] > 0 {
			t.Fatalf("%s was returned by an acknowledged pop and is still queued (delivered twice)", id)
		}
	}
	for id, n := range popped {
		if n > 1 {
			t.Fatalf("%s was returned by %d acknowledged pops", id, n)
		}
	}
	lost := 0
	for id := range pushedOK {
		if !queued[id] && popped[id] == 0 {
			lost++
		}
	}
	if lost > unkPops {
		t.Fatalf("%d acknowledged pushes vanished, but only %d pops had an unknown outcome", lost, unkPops)
	}
	got, _, _ := l.DB.Get("c")
	var cnt int64
	fmt.Sscan(got, &cnt)
	if cnt < okIncr || cnt > okIncr+unkIncr {
		t.Fatalf("counter %d outside [%d, %d]", cnt, okIncr, okIncr+unkIncr)
	}
	t.Logf("acked pushes %d, popped %d, still queued %d, unknown pops %d, lost-to-unknown %d, counter %d (acked %d, unknown %d)",
		len(pushedOK), len(popped), len(final), unkPops, lost, cnt, okIncr, unkIncr)
}
