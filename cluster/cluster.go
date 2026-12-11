// Package cluster replicates a kahadb store over Raft (hashicorp/raft). See ../DESIGN-REPLICATION.md.
//
// The Raft log carries commands, the kahadb store is the state machine, and the store's snapshot is the Raft
// snapshot. Only the leader accepts writes: a write is acknowledged once a majority has fsynced it to its Raft
// log. The store's own journal is a cache here, not the source of truth (it is wiped on every start and rebuilt
// from the latest Raft snapshot plus the log), so it runs without fsync.
package cluster

import (
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/hashicorp/go-hclog"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"

	"github.com/kuetix/std-kahadb/store"
)

// Peer is one voting member.
type Peer struct {
	ID   string
	Addr string // raft transport address, host:port
}

// Config configures one node.
type Config struct {
	ID    string // this node's id; must appear in Peers
	Dir   string // data directory: raft/ (log, snapshots) is durable, fsm/ is rebuilt on start
	Bind  string // TCP listen address for raft traffic (ignored when Transport is set)
	Peers []Peer // every voter, this node included; identical on all nodes

	// Join starts a node that does not bootstrap: it waits to be added by the leader (Node.AddNode). Peers then
	// needs only this node's own entry (its advertised address).
	Join bool

	Transport raft.Transport // tests inject an in-memory transport

	HeartbeatTimeout   time.Duration // default 1s
	ElectionTimeout    time.Duration // default 1s
	LeaderLeaseTimeout time.Duration // default 500ms
	CommitTimeout      time.Duration // default 50ms
	SnapshotThreshold  uint64        // log entries between snapshots (default 8192)
	SnapshotInterval   time.Duration // default 2m
	ApplyTimeout       time.Duration // how long a write waits for a quorum (default 10s)

	Logger hclog.Logger
}

// ErrNotLeader is returned for a write sent to a follower. Leader is its best guess at who to ask.
type ErrNotLeader struct{ Leader string }

func (e ErrNotLeader) Error() string {
	if e.Leader == "" {
		return "cluster: no leader (an election is in progress, or no quorum)"
	}
	return "cluster: not the leader; leader is " + e.Leader
}

// ErrOutcomeUnknown means the write may or may not have been applied: leadership was lost while it was in
// flight, so the entry can still commit under the next leader. Callers that cannot tolerate a duplicate must
// check before retrying. (ErrNotLeader, by contrast, is a clean refusal: nothing was written.)
var ErrOutcomeUnknown = errors.New("cluster: outcome unknown, leadership was lost while the write was in flight")

// Node is one member: a Raft instance and the replicated store.
type Node struct {
	cfg   Config
	DB    *store.DB
	raft  *raft.Raft
	logs  *raftboltdb.BoltStore
	trans raft.Transport
	tcp   *raft.NetworkTransport

	mu     sync.Mutex
	ready  bool // leader, and every entry of earlier terms is applied: safe to serve
	stopCh chan struct{}
	wg     sync.WaitGroup
}

type fsm struct{ db *store.DB }

func (f *fsm) Apply(l *raft.Log) interface{} { return f.db.ApplyCommand(l.Data) }

func (f *fsm) Snapshot() (raft.FSMSnapshot, error) {
	b, err := f.db.SnapshotBytes()
	if err != nil {
		return nil, err
	}
	return &snap{b}, nil
}

func (f *fsm) Restore(rc io.ReadCloser) error {
	defer rc.Close()
	return f.db.RestoreFrom(rc)
}

type snap struct{ b []byte }

func (s *snap) Persist(sink raft.SnapshotSink) error {
	if _, err := sink.Write(s.b); err != nil {
		_ = sink.Cancel()
		return err
	}
	return sink.Close()
}
func (s *snap) Release() {}

// Open starts the node. The cluster is bootstrapped from Config.Peers on first start (every node bootstraps
// with the same list, which Raft allows); later starts resume from the persisted Raft state.
func Open(cfg Config) (*Node, error) {
	if cfg.ID == "" || cfg.Dir == "" || len(cfg.Peers) == 0 {
		return nil, errors.New("cluster: ID, Dir and Peers are required")
	}
	self := false
	for _, p := range cfg.Peers {
		self = self || p.ID == cfg.ID
	}
	if !self {
		return nil, fmt.Errorf("cluster: node %q is not in Peers", cfg.ID)
	}
	def := func(d *time.Duration, v time.Duration) {
		if *d <= 0 {
			*d = v
		}
	}
	def(&cfg.HeartbeatTimeout, time.Second)
	def(&cfg.ElectionTimeout, time.Second)
	def(&cfg.LeaderLeaseTimeout, 500*time.Millisecond)
	def(&cfg.CommitTimeout, 50*time.Millisecond)
	def(&cfg.SnapshotInterval, 2*time.Minute)
	def(&cfg.ApplyTimeout, 10*time.Second)
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 8192
	}
	if cfg.Logger == nil {
		cfg.Logger = hclog.New(&hclog.LoggerOptions{Name: "raft:" + cfg.ID, Level: hclog.Warn, Output: os.Stderr})
	}

	raftDir, fsmDir := filepath.Join(cfg.Dir, "raft"), filepath.Join(cfg.Dir, "fsm")
	if err := os.MkdirAll(raftDir, 0o755); err != nil {
		return nil, err
	}
	// The state machine is rebuilt from the Raft snapshot and log, so a stale copy from the last run must go:
	// replaying the log on top of it would apply entries twice.
	if err := os.RemoveAll(fsmDir); err != nil {
		return nil, err
	}
	db, err := store.Open(store.Options{Dir: fsmDir, Sync: store.SyncNever})
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, DB: db, stopCh: make(chan struct{})}
	fail := func(err error) (*Node, error) { n.closeAll(); return nil, err }

	n.logs, err = raftboltdb.NewBoltStore(filepath.Join(raftDir, "raft.db"))
	if err != nil {
		return fail(err)
	}
	snaps, err := raft.NewFileSnapshotStoreWithLogger(raftDir, 2, cfg.Logger)
	if err != nil {
		return fail(err)
	}
	n.trans = cfg.Transport
	if n.trans == nil {
		// Peers must be able to reach us at our own entry of Peers, which is also the address we advertise.
		var adv net.Addr
		for _, p := range cfg.Peers {
			if p.ID == cfg.ID {
				if adv, err = net.ResolveTCPAddr("tcp", p.Addr); err != nil {
					return fail(fmt.Errorf("cluster: cannot resolve own address %q: %w", p.Addr, err))
				}
			}
		}
		n.tcp, err = raft.NewTCPTransportWithLogger(cfg.Bind, adv, 3, 10*time.Second, cfg.Logger)
		if err != nil {
			return fail(err)
		}
		n.trans = n.tcp
	}

	rc := raft.DefaultConfig()
	rc.LocalID = raft.ServerID(cfg.ID)
	rc.HeartbeatTimeout, rc.ElectionTimeout = cfg.HeartbeatTimeout, cfg.ElectionTimeout
	rc.LeaderLeaseTimeout, rc.CommitTimeout = cfg.LeaderLeaseTimeout, cfg.CommitTimeout
	rc.SnapshotThreshold, rc.SnapshotInterval = cfg.SnapshotThreshold, cfg.SnapshotInterval
	rc.Logger = cfg.Logger
	rc.NotifyCh = nil

	has, err := raft.HasExistingState(n.logs, n.logs, snaps)
	if err != nil {
		return fail(err)
	}
	n.raft, err = raft.NewRaft(rc, &fsm{db}, n.logs, n.logs, snaps, n.trans)
	if err != nil {
		return fail(err)
	}
	if !has && !cfg.Join {
		var servers []raft.Server
		for _, p := range cfg.Peers {
			servers = append(servers, raft.Server{ID: raft.ServerID(p.ID), Address: raft.ServerAddress(p.Addr)})
		}
		if f := n.raft.BootstrapCluster(raft.Configuration{Servers: servers}); f.Error() != nil && !errors.Is(f.Error(), raft.ErrCantBootstrap) {
			return fail(f.Error())
		}
	}
	db.SetProposer(n.propose)
	n.wg.Add(1)
	go n.watchLeadership()
	activeMu.Lock()
	active = n
	activeMu.Unlock()
	return n, nil
}

// watchLeadership marks the node ready once it is leader AND has applied everything from earlier terms (a
// Barrier), so the first request it serves sees every acknowledged write of the previous leader.
func (n *Node) watchLeadership() {
	defer n.wg.Done()
	ch := n.raft.LeaderCh()
	for {
		select {
		case <-n.stopCh:
			return
		case lead := <-ch:
			n.mu.Lock()
			n.ready = false
			n.mu.Unlock()
			if !lead {
				continue
			}
			if err := n.wait(n.raft.Barrier(n.cfg.ApplyTimeout), 3*n.cfg.ApplyTimeout); err != nil {
				continue // lost leadership meanwhile; the next LeaderCh event follows
			}
			n.mu.Lock()
			n.ready = n.raft.State() == raft.Leader
			n.mu.Unlock()
		}
	}
}

// propose is the store's Proposer: commit the command through Raft and return the state machine's answer.
func (n *Node) propose(data []byte) (store.Response, error) {
	if n.raft.State() != raft.Leader {
		return store.Response{}, ErrNotLeader{Leader: string(n.raft.Leader())}
	}
	f := n.raft.Apply(data, n.cfg.ApplyTimeout)
	if err := n.wait(f, 3*n.cfg.ApplyTimeout); err != nil {
		switch {
		case errors.Is(err, raft.ErrNotLeader), errors.Is(err, raft.ErrEnqueueTimeout):
			return store.Response{}, ErrNotLeader{Leader: string(n.raft.Leader())} // refused before it was logged
		case errors.Is(err, raft.ErrLeadershipLost), errors.Is(err, raft.ErrRaftShutdown):
			return store.Response{}, ErrOutcomeUnknown
		}
		return store.Response{}, err
	}
	resp, ok := f.Response().(store.Response)
	if !ok {
		return store.Response{}, errors.New("cluster: state machine returned no response")
	}
	return resp, nil
}

// wait is future.Error() that cannot hang. hashicorp/raft can leave a future unanswered when the node shuts
// down while the entry sits in its queue (seen as a stuck writer in the chaos test), so every wait also ends
// when this node is closed or after d. Either way the write's fate is unknown to the caller.
func (n *Node) wait(f raft.Future, d time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- f.Error() }()
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case err := <-done:
		return err
	case <-n.stopCh:
		return raft.ErrRaftShutdown
	case <-t.C:
		return raft.ErrLeadershipLost // reported as ErrOutcomeUnknown by the caller
	}
}

// IsLeader reports whether this node may serve requests: it is the leader and has caught up with earlier terms.
func (n *Node) IsLeader() bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.ready && n.raft.State() == raft.Leader
}

// Leader is the transport address of the current leader, or "".
func (n *Node) Leader() string { return string(n.raft.Leader()) }

// State is Leader, Follower, Candidate or Shutdown.
func (n *Node) State() string { return n.raft.State().String() }

// AppliedIndex and LastIndex expose replication progress (tests, metrics). AppliedIndex is Raft's lastApplied,
// which advances when an entry is handed to the state machine, not when the state machine has finished with it:
// compare state (StateHash) for "has converged", never indexes alone.
func (n *Node) AppliedIndex() uint64 { return n.raft.AppliedIndex() }
func (n *Node) LastIndex() uint64    { return n.raft.LastIndex() }

// Snapshot forces a Raft snapshot (and log compaction) now.
func (n *Node) Snapshot() error { return n.raft.Snapshot().Error() }

// Close stops Raft and the store. Raft state stays on disk.
func (n *Node) Close() error {
	activeMu.Lock()
	if active == n {
		active = nil
	}
	activeMu.Unlock()
	close(n.stopCh)
	n.wg.Wait()
	return n.closeAll()
}

func (n *Node) closeAll() error {
	var errs []error
	if n.raft != nil {
		errs = append(errs, n.raft.Shutdown().Error())
	}
	if n.tcp != nil {
		errs = append(errs, n.tcp.Close())
	}
	if n.logs != nil {
		errs = append(errs, n.logs.Close())
	}
	if n.DB != nil {
		errs = append(errs, n.DB.Close())
	}
	return errors.Join(errs...)
}

// ParsePeers reads "n1=host1:7000,n2=host2:7000,n3=host3:7000".
func ParsePeers(s string) ([]Peer, error) { return ParsePeersMin(s, 3) }

// ParsePeersMin is ParsePeers with a configurable minimum: a node that joins an existing cluster lists only itself.
func ParsePeersMin(s string, min int) ([]Peer, error) {
	var out []Peer
	seen := map[string]bool{}
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		id, addr, ok := strings.Cut(part, "=")
		id, addr = strings.TrimSpace(id), strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return nil, fmt.Errorf("cluster: bad peer %q, want id=host:port", part)
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("cluster: bad peer address %q: %w", addr, err)
		}
		if seen[id] {
			return nil, fmt.Errorf("cluster: peer %q listed twice", id)
		}
		seen[id] = true
		out = append(out, Peer{ID: id, Addr: addr})
	}
	if len(out) < min {
		if min != 3 {
			return nil, fmt.Errorf("cluster: %d peer(s), need at least %d", len(out), min)
		}
		return nil, fmt.Errorf("cluster: %d peer(s); a cluster needs at least 3 (two nodes cannot form a majority; use --standby with a shared volume for two)", len(out))
	}
	return out, nil
}

var (
	activeMu sync.Mutex
	active   *Node
)

// Active is the node this process runs, or nil when it is not part of a cluster.
func Active() *Node {
	activeMu.Lock()
	defer activeMu.Unlock()
	return active
}

// Member is one voter of the cluster as this node sees it.
type Member struct {
	ID       string `json:"id"`
	Address  string `json:"address"`
	Suffrage string `json:"suffrage"`
	Self     bool   `json:"self"`
	Leader   bool   `json:"leader"`
}

// Info is a point-in-time view of this node's place in the cluster, for the console.
type Info struct {
	ID           string            `json:"id"`
	State        string            `json:"state"` // Leader, Follower, Candidate, Shutdown
	Leader       string            `json:"leader"`
	LeaderID     string            `json:"leaderId"`
	Ready        bool              `json:"ready"` // leader with every earlier-term entry applied: serving
	Term         string            `json:"term"`
	CommitIndex  string            `json:"commitIndex"`
	AppliedIndex string            `json:"appliedIndex"`
	LastLogIndex string            `json:"lastLogIndex"`
	LastSnapshot string            `json:"lastSnapshotIndex"`
	LastContact  string            `json:"lastContact"` // followers: time since the leader was last heard
	FSMPending   string            `json:"fsmPending"`
	Members      []Member          `json:"members"`
	Raft         map[string]string `json:"raft"` // everything hashicorp/raft reports, verbatim
}

func (n *Node) Info() Info {
	st := n.raft.Stats()
	addr, id := n.raft.LeaderWithID()
	in := Info{ID: n.cfg.ID, State: n.raft.State().String(), Leader: string(addr), LeaderID: string(id), Ready: n.IsLeader(),
		Term: st["term"], CommitIndex: st["commit_index"], AppliedIndex: st["applied_index"], LastLogIndex: st["last_log_index"],
		LastSnapshot: st["last_snapshot_index"], LastContact: st["last_contact"], FSMPending: st["fsm_pending"], Raft: st}
	if f := n.raft.GetConfiguration(); f.Error() == nil {
		for _, s := range f.Configuration().Servers {
			in.Members = append(in.Members, Member{ID: string(s.ID), Address: string(s.Address), Suffrage: s.Suffrage.String(),
				Self: string(s.ID) == n.cfg.ID, Leader: s.ID == id})
		}
	}
	return in
}

// Membership changes. They run on the leader only; each one is a Raft configuration entry that commits through
// the current majority. A new node is added as a non-voter first (it replicates but does not count toward
// the majority, so a slow or unreachable newcomer cannot stall writes) and promoted once it has caught up.

// MinVoters is the smallest voter set a cluster may shrink to.
const MinVoters = 3

func (n *Node) leaderOnly() error {
	if n.raft.State() != raft.Leader {
		return ErrNotLeader{Leader: string(n.raft.Leader())}
	}
	return nil
}

func (n *Node) member(id string) (raft.Server, bool, error) {
	f := n.raft.GetConfiguration()
	if err := f.Error(); err != nil {
		return raft.Server{}, false, err
	}
	for _, s := range f.Configuration().Servers {
		if string(s.ID) == id {
			return s, true, nil
		}
	}
	return raft.Server{}, false, nil
}

// AddNode adds a node as a non-voter. The new process must already run with Config.Join and the same address.
func (n *Node) AddNode(id, address string) error {
	if err := n.leaderOnly(); err != nil {
		return err
	}
	if id == "" || strings.ContainsAny(id, ", =") {
		return fmt.Errorf("cluster: bad node id %q", id)
	}
	if n.tcp != nil { // a real network transport: the address must be dialable (tests inject in-memory ones)
		if _, _, err := net.SplitHostPort(address); err != nil {
			return fmt.Errorf("cluster: bad address %q: %w", address, err)
		}
	}
	if _, ok, err := n.member(id); err != nil {
		return err
	} else if ok {
		return fmt.Errorf("cluster: node %q is already a member", id)
	}
	return n.wait(n.raft.AddNonvoter(raft.ServerID(id), raft.ServerAddress(address), 0, 0), 3*n.cfg.ApplyTimeout)
}

// PromoteNode makes a non-voter a voter.
func (n *Node) PromoteNode(id string) error {
	if err := n.leaderOnly(); err != nil {
		return err
	}
	s, ok, err := n.member(id)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster: node %q is not a member", id)
	}
	if s.Suffrage == raft.Voter {
		return fmt.Errorf("cluster: node %q already votes", id)
	}
	return n.wait(n.raft.AddVoter(s.ID, s.Address, 0, 0), 3*n.cfg.ApplyTimeout)
}

// RemoveNode removes a member. It refuses to remove the node it runs on while that node leads (transfer
// leadership first) and to shrink the voters below MinVoters.
func (n *Node) RemoveNode(id string) error {
	if err := n.leaderOnly(); err != nil {
		return err
	}
	if id == n.cfg.ID {
		return errors.New("cluster: this node is the leader; transfer leadership first, then remove it from the new leader")
	}
	s, ok, err := n.member(id)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("cluster: node %q is not a member", id)
	}
	if s.Suffrage == raft.Voter {
		voters := 0
		f := n.raft.GetConfiguration()
		if err := f.Error(); err != nil {
			return err
		}
		for _, x := range f.Configuration().Servers {
			if x.Suffrage == raft.Voter {
				voters++
			}
		}
		if voters-1 < MinVoters {
			return fmt.Errorf("cluster: removing %q would leave %d voters; a cluster needs at least %d (add a node first)", id, voters-1, MinVoters)
		}
	}
	return n.wait(n.raft.RemoveServer(s.ID, 0, 0), 3*n.cfg.ApplyTimeout)
}

// TransferLeadership hands leadership to another voter (to take this node down without an election timeout).
func (n *Node) TransferLeadership() error {
	if err := n.leaderOnly(); err != nil {
		return err
	}
	return n.wait(n.raft.LeadershipTransfer(), 3*n.cfg.ApplyTimeout)
}
