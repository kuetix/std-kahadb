package transitions

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-kahadb/cluster"
	"github.com/kuetix/std-kahadb/store"
)

type clusterTransitions struct{ workflow.BaseServiceTransition }

func NewClusterTransitions() interfaces.ServiceTransitions { return &clusterTransitions{} }

// Info reports how this process stores data: {mode: "single" | "cluster", settings: {...}, cluster: {...}|null}.
// Settings are the store's (directory, sync mode, thresholds, whether writes are replicated); cluster is this
// node's Raft view (role, leader, term, indexes, members) and is null outside a cluster.
func (t *clusterTransitions) Info() (r domain.FlowStepResult) {
	r.StatusCode = http.StatusOK
	out := m{"mode": "single", "cluster": nil}
	_ = run(func(db *store.DB) (interface{}, error) {
		s := db.Settings()
		out["settings"] = m{"dir": s.Dir, "sync": s.Sync, "maxFileBytes": s.MaxFileBytes, "inlineMax": s.InlineMax,
			"checkpointIntervalSec": int64(s.CheckpointInterval.Seconds()), "checkpointOps": s.CheckpointOps,
			"replicated": s.Replicated, "commandClock": s.CommandClock}
		return nil, nil
	})
	if n := cluster.Active(); n != nil {
		raw, _ := json.Marshal(n.Info()) // plain JSON types, so the workflow can read every field
		var v map[string]interface{}
		_ = json.Unmarshal(raw, &v)
		out["mode"], out["cluster"] = "cluster", v
	}
	r.Success, r.Response = true, out
	return
}

func memberChange(f func(n *cluster.Node) error) (r domain.FlowStepResult) {
	n := cluster.Active()
	if n == nil {
		r.Error, r.StatusCode = errNoCluster, http.StatusConflict
		return
	}
	if err := f(n); err != nil {
		r.Error, r.StatusCode = err, http.StatusBadRequest
		if errors.As(err, new(cluster.ErrNotLeader)) {
			r.StatusCode = http.StatusServiceUnavailable
		}
		return
	}
	r.Success, r.StatusCode = true, http.StatusOK
	raw, _ := json.Marshal(n.Info())
	var v map[string]interface{}
	_ = json.Unmarshal(raw, &v)
	r.Response = m{"cluster": v}
	return
}

var errNoCluster = errors.New("this broker is not running as a cluster node")

// AddNode adds a node as a non-voter; the process must already run with join mode and the same address.
func (t *clusterTransitions) AddNode(id, address string) domain.FlowStepResult {
	return memberChange(func(n *cluster.Node) error { return n.AddNode(id, address) })
}

// PromoteNode makes a non-voter vote.
func (t *clusterTransitions) PromoteNode(id string) domain.FlowStepResult {
	return memberChange(func(n *cluster.Node) error { return n.PromoteNode(id) })
}

// RemoveNode removes a member (never below three voters, never the serving leader).
func (t *clusterTransitions) RemoveNode(id string) domain.FlowStepResult {
	return memberChange(func(n *cluster.Node) error { return n.RemoveNode(id) })
}

// TransferLeadership hands leadership to another voter.
func (t *clusterTransitions) TransferLeadership() domain.FlowStepResult {
	return memberChange(func(n *cluster.Node) error { return n.TransferLeadership() })
}
