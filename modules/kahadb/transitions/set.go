package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-kahadb/store"
)

type setTransitions struct{ workflow.BaseServiceTransition }

func NewSetTransitions() interfaces.ServiceTransitions { return &setTransitions{} }

func (t *setTransitions) SAdd(key, member string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.SAdd(key, member)
		return m{"key": key, "added": ok}, err
	})
}

func (t *setTransitions) SRem(key, member string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.SRem(key, member)
		return m{"key": key, "removed": ok}, err
	})
}

// SMembers answers the members (sorted) themselves, so a workflow can foreach over the alias.
func (t *setTransitions) SMembers(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) { return db.SMembers(key) })
}

func (t *setTransitions) SCard(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		n, err := db.SCard(key)
		return m{"key": key, "count": n}, err
	})
}

func (t *setTransitions) SIsMember(key, member string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.SIsMember(key, member)
		return m{"key": key, "member": ok}, err
	})
}
