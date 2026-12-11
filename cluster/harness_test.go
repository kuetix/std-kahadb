package cluster

import (
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
)

// A small in-process cluster: real Raft, real bolt logs on disk, in-memory transport that can be cut.
type tc struct {
	t     *testing.T
	mu    sync.Mutex
	ids   []string
	dirs  map[string]string
	nodes map[string]*Node
	tr    map[string]*raft.InmemTransport
	cut   map[[2]string]bool
}

func addr(id string) raft.ServerAddress { return raft.ServerAddress("addr-" + id) }

func newTC(t *testing.T, n int) *tc {
	c := &tc{t: t, dirs: map[string]string{}, nodes: map[string]*Node{}, tr: map[string]*raft.InmemTransport{}, cut: map[[2]string]bool{}}
	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("n%d", i)
		c.ids = append(c.ids, id)
		c.dirs[id] = t.TempDir()
	}
	for _, id := range c.ids {
		c.start(id)
	}
	t.Cleanup(func() {
		for id := range c.nodes {
			c.kill(id)
		}
	})
	return c
}

func (c *tc) peers() []Peer {
	var ps []Peer
	for _, id := range c.ids {
		ps = append(ps, Peer{ID: id, Addr: string(addr(id))})
	}
	return ps
}

// start (or restart) a node on its existing directory.
func (c *tc) start(id string, mod ...func(*Config)) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, tr := raft.NewInmemTransport(addr(id))
	cfg := Config{ID: id, Dir: c.dirs[id], Peers: c.peers(), Transport: tr,
		HeartbeatTimeout: 150 * time.Millisecond, ElectionTimeout: 150 * time.Millisecond, LeaderLeaseTimeout: 100 * time.Millisecond,
		CommitTimeout: 5 * time.Millisecond, ApplyTimeout: 3 * time.Second,
		Logger: hclog.New(&hclog.LoggerOptions{Output: io.Discard})}
	for _, m := range mod {
		m(&cfg)
	}
	n, err := Open(cfg)
	if err != nil {
		c.t.Fatalf("start %s: %v", id, err)
	}
	c.nodes[id], c.tr[id] = n, tr
	c.wireLocked()
	return n
}

// wireLocked connects every pair of live transports unless the pair is cut.
func (c *tc) wireLocked() {
	for a, ta := range c.tr {
		for b, tb := range c.tr {
			if a == b {
				continue
			}
			if c.cut[[2]string{a, b}] || c.cut[[2]string{b, a}] {
				ta.Disconnect(addr(b))
			} else {
				ta.Connect(addr(b), tb)
			}
		}
	}
}

func (c *tc) kill(id string) {
	c.mu.Lock()
	n := c.nodes[id]
	delete(c.nodes, id)
	delete(c.tr, id)
	c.mu.Unlock()
	if n != nil {
		_ = n.Close()
	}
	c.mu.Lock()
	for _, t := range c.tr {
		t.Disconnect(addr(id))
	}
	c.mu.Unlock()
}

// partition cuts every link between group and the rest.
func (c *tc) partition(group ...string) {
	in := map[string]bool{}
	for _, g := range group {
		in[g] = true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, a := range c.ids {
		for _, b := range c.ids {
			if in[a] && !in[b] {
				c.cut[[2]string{a, b}] = true
			}
		}
	}
	c.wireLocked()
}

func (c *tc) heal() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.cut = map[[2]string]bool{}
	c.wireLocked()
}

func (c *tc) live() []*Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*Node
	for _, id := range c.ids {
		if n := c.nodes[id]; n != nil {
			out = append(out, n)
		}
	}
	return out
}

// leader waits for a node that considers itself a ready leader and returns it.
func (c *tc) leader() *Node {
	c.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		for _, n := range c.live() {
			if n.IsLeader() {
				return n
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	c.t.Fatal("no leader elected")
	return nil
}

// converge waits until every live node has applied everything the leader has, then requires identical state.
func (c *tc) converge() {
	c.t.Helper()
	l := c.leader()
	deadline := time.Now().Add(30 * time.Second)
	for {
		last := l.LastIndex()
		ok := true
		var lag string
		for _, n := range c.live() {
			if n.AppliedIndex() < last {
				ok = false
				lag += fmt.Sprintf(" %s applied %d of %d;", n.cfg.ID, n.AppliedIndex(), last)
			}
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			c.t.Fatalf("replicas did not catch up in 30s:%s", lag)
		}
		time.Sleep(20 * time.Millisecond)
	}
	// AppliedIndex only says an entry was handed to the state machine, so wait for the state itself to agree.
	settle := time.Now().Add(10 * time.Second)
	for time.Now().Before(settle) {
		now := time.Now().UnixMilli()
		same := true
		var first string
		for i, n := range c.live() {
			h, err := n.DB.StateHash(now, false)
			if err != nil {
				c.t.Fatal(err)
			}
			if i == 0 {
				first = h
			} else if h != first {
				same = false
			}
		}
		if same {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	now := time.Now().UnixMilli()
	var want string
	for i, n := range c.live() {
		h, err := n.DB.StateHash(now, false)
		if err != nil {
			c.t.Fatal(err)
		}
		if i == 0 {
			want = h
		} else if h != want {
			time.Sleep(700 * time.Millisecond)
			h2a, _ := c.live()[0].DB.StateHash(now, false)
			h2b, _ := n.DB.StateHash(now, false)
			late := ""
			if h2a == h2b {
				late = " [EQUAL 700ms later: the state was still moving although AppliedIndex matched]"
			}
			items := func(x *Node) map[string]int {
				v, _ := x.DB.LRange("q", 0, -1)
				m := map[string]int{}
				for _, e := range v {
					m[e]++
				}
				return m
			}
			ia, ib := items(c.live()[0]), items(n)
			for k := range ia {
				if ib[k] != ia[k] {
					late += fmt.Sprintf(" item %q: %d on %s, %d on %s;", k, ia[k], c.live()[0].cfg.ID, ib[k], n.cfg.ID)
				}
			}
			for k := range ib {
				if ia[k] == 0 {
					late += fmt.Sprintf(" item %q only on %s;", k, n.cfg.ID)
				}
			}
			late += " leader=" + l.cfg.ID
			a, _ := c.live()[0].DB.StateSummary(now, false)
			b, _ := n.DB.StateSummary(now, false)
			diff := ""
			m := map[string]bool{}
			for _, x := range a {
				m[x] = true
			}
			for _, x := range b {
				if !m[x] {
					diff += "\n  only on " + n.cfg.ID + ": " + x
				}
				delete(m, x)
			}
			for x := range m {
				diff += "\n  only on " + c.live()[0].cfg.ID + ": " + x
			}
			c.t.Fatalf("replicas diverged: %s differs from %s (applied %d vs %d):%s%s", n.cfg.ID, c.live()[0].cfg.ID, n.AppliedIndex(), c.live()[0].AppliedIndex(), diff, late)
		}
	}
}
