package cluster

import (
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	"github.com/kuetix/std-kahadb/store"
)

func TestReplicatesToAllNodes(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	for i := 0; i < 50; i++ {
		if err := l.DB.Set(fmt.Sprintf("k%d", i), fmt.Sprint(i), 0); err != nil {
			t.Fatal(err)
		}
		if _, err := l.DB.LPush("q", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	l.DB.SAdd("s", "a")
	l.DB.ZAdd("z", "m", 2)
	if n, err := l.DB.Incr("counter", 5); err != nil || n != 5 {
		t.Fatalf("incr: %v %v", n, err)
	}
	c.converge()
	for _, n := range c.live() {
		if v, ok, _ := n.DB.Get("k49"); !ok || v != "49" {
			t.Fatalf("%s missing k49", n.cfg.ID)
		}
		if n.DB != l.DB {
			if ln, _ := n.DB.LLen("q"); ln != 50 {
				t.Fatalf("%s has %d queue items", n.cfg.ID, ln)
			}
		}
	}
}

func TestFollowerRefusesWrites(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	for _, n := range c.live() {
		if n == l {
			continue
		}
		err := n.DB.Set("x", "1", 0)
		var nl ErrNotLeader
		if !errors.As(err, &nl) {
			t.Fatalf("follower write: want ErrNotLeader, got %v", err)
		}
		if nl.Leader == "" {
			t.Fatal("a follower should say who the leader is")
		}
	}
}

func TestResultsComeFromTheStateMachine(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	l.DB.RPush("l", "a")
	l.DB.RPush("l", "b")
	if v, ok, _ := l.DB.LPop("l"); !ok || v != "a" {
		t.Fatalf("pop = %q %v", v, ok)
	}
	if _, err := l.DB.Incr("notnum", 1); err != nil {
		t.Fatal(err)
	}
	l.DB.Set("word", "hello", 0)
	if _, err := l.DB.Incr("word", 1); !errors.Is(err, store.ErrNotInteger) {
		t.Fatalf("a deterministic error must survive replication, got %v", err)
	}
	if ok, _ := l.DB.Del("word"); !ok {
		t.Fatal("del of an existing key must report true")
	}
	c.converge()
}

func TestLeaderFailoverKeepsAcknowledgedWrites(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	for i := 0; i < 100; i++ {
		if _, err := l.DB.LPush("q", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	dead := l.cfg.ID
	c.kill(dead)

	l2 := c.leader()
	if l2.cfg.ID == dead {
		t.Fatal("the dead node cannot lead")
	}
	if n, _ := l2.DB.LLen("q"); n != 100 {
		t.Fatalf("new leader sees %d of 100 acknowledged writes", n)
	}
	for i := 100; i < 150; i++ {
		if _, err := l2.DB.LPush("q", fmt.Sprint(i)); err != nil {
			t.Fatal(err)
		}
	}
	c.start(dead) // the old leader comes back as a follower and catches up
	c.converge()
	if n, _ := c.nodeByID(dead).DB.LLen("q"); n != 150 {
		t.Fatalf("restarted node has %d of 150", n)
	}
}

func (c *tc) nodeByID(id string) *Node { c.mu.Lock(); defer c.mu.Unlock(); return c.nodes[id] }

func TestMinorityPartitionCannotCommit(t *testing.T) {
	c := newTC(t, 3)
	old := c.leader()
	old.DB.Set("before", "1", 0)
	c.partition(old.cfg.ID)

	// The cut-off leader must not be able to acknowledge anything.
	res := make(chan error, 1)
	go func() { res <- old.DB.Set("minority", "x", 0) }()

	var l2 *Node
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) && l2 == nil {
		for _, n := range c.live() {
			if n != old && n.IsLeader() {
				l2 = n
			}
		}
		time.Sleep(20 * time.Millisecond)
	}
	if l2 == nil {
		t.Fatal("the majority side elected no leader")
	}
	if err := l2.DB.Set("majority", "y", 0); err != nil {
		t.Fatalf("majority side must keep committing: %v", err)
	}
	select {
	case err := <-res:
		if err == nil {
			t.Fatal("a minority leader acknowledged a write")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the minority write never returned")
	}
	c.heal()
	c.converge()
	for _, n := range c.live() {
		if _, ok, _ := n.DB.Get("minority"); ok {
			t.Fatalf("%s kept a write that was never acknowledged", n.cfg.ID)
		}
		if v, ok, _ := n.DB.Get("majority"); !ok || v != "y" {
			t.Fatalf("%s lost the majority write", n.cfg.ID)
		}
	}
}

func TestSnapshotRestartAndCatchUp(t *testing.T) {
	small := func(cfg *Config) { cfg.SnapshotThreshold = 40; cfg.SnapshotInterval = 100 * time.Millisecond }
	c := newTC(t, 3)
	for _, id := range c.ids { // restart with a tiny snapshot threshold so the log gets compacted
		c.kill(id)
	}
	for _, id := range c.ids {
		c.start(id, small)
	}
	l := c.leader()
	for i := 0; i < 200; i++ {
		l.DB.LPush("q", fmt.Sprint(i))
		l.DB.Set(fmt.Sprintf("big%d", i%5), fmt.Sprintf("%0200d", i), 0) // above the inline limit: offloaded
	}
	var follower string
	for _, n := range c.live() {
		if n != l {
			follower = n.cfg.ID
			break
		}
	}
	c.kill(follower)
	for i := 200; i < 600; i++ { // enough that the follower's missing entries were compacted away
		l.DB.LPush("q", fmt.Sprint(i))
	}
	l.Snapshot()
	c.start(follower, small) // must install a snapshot, then the tail
	c.converge()
	if n, _ := c.nodeByID(follower).DB.LLen("q"); n != 600 {
		t.Fatalf("follower has %d of 600 after catch-up", n)
	}

	// Whole-cluster restart: state comes back from the Raft logs and snapshots alone.
	for _, id := range c.ids {
		c.kill(id)
	}
	for _, id := range c.ids {
		c.start(id, small)
	}
	c.converge()
	if n, _ := c.leader().DB.LLen("q"); n != 600 {
		t.Fatalf("after a full restart the queue has %d of 600", n)
	}
	if v, ok, _ := c.leader().DB.Get("big4"); !ok || len(v) != 200 {
		t.Fatalf("an offloaded value did not survive snapshot and restart: %q %v", v, ok)
	}
}

func TestVolatileValuesStayOnTheLeader(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	l.DB.Set("m", "durable", 0)
	if err := l.DB.SetVolatile("m", "transient", 0); err != nil { // replaces the durable value
		t.Fatal(err)
	}
	l.DB.SetVolatile("vonly", "t", 0)
	l.DB.Set("keep", "1", 0)
	if v, ok, _ := l.DB.Get("m"); !ok || v != "transient" {
		t.Fatalf("leader should serve the volatile value, got %q %v", v, ok)
	}
	c.converge() // volatile values are excluded from the hash
	for _, n := range c.live() {
		if n == l {
			continue
		}
		if _, ok, _ := n.DB.Get("vonly"); ok {
			t.Fatalf("%s holds a volatile value", n.cfg.ID)
		}
		if _, ok, _ := n.DB.Get("m"); ok {
			t.Fatalf("%s still has the durable value that SetVolatile replaced", n.cfg.ID)
		}
	}
	// Operations on a volatile key stay local too.
	if n, err := l.DB.Incr("vcount", 1); err != nil || n != 1 {
		t.Fatal(err)
	}
	l.DB.SetVolatile("vcount", "10", 0)
	if n, err := l.DB.Incr("vcount", 5); err != nil || n != 15 {
		t.Fatalf("incr on a volatile key: %v %v", n, err)
	}
	if ok, _ := l.DB.Del("vcount"); !ok {
		t.Fatal("del of a volatile key")
	}
	c.converge()
}

func TestParsePeers(t *testing.T) {
	ps, err := ParsePeers("a=h1:7000, b=h2:7000,c=h3:7000")
	if err != nil || len(ps) != 3 || ps[1].ID != "b" || ps[1].Addr != "h2:7000" {
		t.Fatalf("%v %+v", err, ps)
	}
	for _, bad := range []string{"", "a=h:1,b=h:2", "a=h:1,b=h:2,c", "a=h:1,a=h:2,c=h:3", "a=h,b=h:2,c=h:3"} {
		if _, err := ParsePeers(bad); err == nil {
			t.Errorf("%q should be rejected", bad)
		}
	}
}

// joinNode starts a node that was not part of the original cluster. It only knows itself.
func (c *tc) joinNode(id string) *Node {
	c.mu.Lock()
	c.ids = append(c.ids, id)
	c.dirs[id] = c.t.TempDir()
	c.mu.Unlock()
	return c.startJoin(id)
}

func (c *tc) startJoin(id string) *Node {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, tr := raft.NewInmemTransport(addr(id))
	n, err := Open(Config{ID: id, Dir: c.dirs[id], Peers: []Peer{{ID: id, Addr: string(addr(id))}}, Join: true, Transport: tr,
		HeartbeatTimeout: 150 * time.Millisecond, ElectionTimeout: 150 * time.Millisecond, LeaderLeaseTimeout: 100 * time.Millisecond,
		CommitTimeout: 5 * time.Millisecond, ApplyTimeout: 3 * time.Second,
		Logger: hclog.New(&hclog.LoggerOptions{Output: io.Discard})})
	if err != nil {
		c.t.Fatalf("join %s: %v", id, err)
	}
	c.nodes[id], c.tr[id] = n, tr
	c.wireLocked()
	return n
}

func TestAddPromoteRemoveNodes(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	for i := 0; i < 50; i++ {
		l.DB.LPush("q", fmt.Sprint(i))
	}
	n4 := c.joinNode("n4")
	if n4.IsLeader() {
		t.Fatal("a joining node must not elect itself")
	}
	if err := l.AddNode("n4", string(addr("n4"))); err != nil {
		t.Fatal(err)
	}
	if err := l.AddNode("n4", string(addr("n4"))); err == nil {
		t.Fatal("adding a member twice was accepted")
	}
	c.converge() // the non-voter receives the history
	if n, _ := n4.DB.LLen("q"); n != 50 {
		t.Fatalf("new node has %d of 50", n)
	}
	for _, m := range l.Info().Members {
		if m.ID == "n4" && m.Suffrage != "Nonvoter" {
			t.Fatalf("n4 should start as a non-voter: %+v", m)
		}
	}
	if err := l.PromoteNode("n4"); err != nil {
		t.Fatal(err)
	}
	if err := l.PromoteNode("n4"); err == nil {
		t.Fatal("promoting a voter was accepted")
	}
	// Four voters: any three form a majority, so losing one node leaves the cluster writable.
	c.kill("n1")
	l2 := c.leader()
	if _, err := l2.DB.LPush("q", "after"); err != nil {
		t.Fatalf("write with 3 of 4 voters: %v", err)
	}
	c.start("n1")
	c.converge()

	// Removing: not the leader's own node, not below three voters, and followers refuse.
	l3 := c.leader()
	if err := l3.RemoveNode(l3.cfg.ID); err == nil {
		t.Fatal("a leader removed itself")
	}
	var follower *Node
	for _, n := range c.live() {
		if n != l3 {
			follower = n
		}
	}
	if err := follower.RemoveNode("n4"); err == nil || !errors.As(err, new(ErrNotLeader)) {
		t.Fatalf("a follower accepted a membership change: %v", err)
	}
	victim := "n4"
	if l3.cfg.ID == "n4" {
		victim = "n1"
	}
	if err := l3.RemoveNode(victim); err != nil {
		t.Fatal(err)
	}
	other := "n2"
	if l3.cfg.ID == "n2" || victim == "n2" {
		other = "n3"
	}
	if err := l3.RemoveNode(other); err == nil {
		t.Fatal("shrinking to two voters was accepted")
	}
	if _, err := l3.DB.LPush("q", "last"); err != nil {
		t.Fatal(err)
	}
}

func TestTransferLeadership(t *testing.T) {
	c := newTC(t, 3)
	l := c.leader()
	old := l.cfg.ID
	if err := l.TransferLeadership(); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if nl := c.leader(); nl.cfg.ID != old {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatal("leadership did not move")
}
