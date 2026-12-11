package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-kahadb/store"
)

type listTransitions struct{ workflow.BaseServiceTransition }

func NewListTransitions() interfaces.ServiceTransitions { return &listTransitions{} }

// LPush adds at the head. LPush + RPop is a FIFO queue.
func (t *listTransitions) LPush(key, value string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		n, err := db.LPush(key, value)
		return m{"key": key, "length": n}, err
	})
}

func (t *listTransitions) RPush(key, value string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		n, err := db.RPush(key, value)
		return m{"key": key, "length": n}, err
	})
}

// RPop removes the tail. An empty list answers found=false, not an error.
func (t *listTransitions) RPop(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		v, ok, err := db.RPop(key)
		return m{"key": key, "found": ok, "value": v}, err
	})
}

func (t *listTransitions) LPop(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		v, ok, err := db.LPop(key)
		return m{"key": key, "found": ok, "value": v}, err
	})
}

// LRange answers the items themselves, so a workflow can foreach over the alias.
func (t *listTransitions) LRange(key string, start, stop int) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		items, err := db.LRange(key, start, stop)
		return items, err
	})
}

func (t *listTransitions) LLen(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		n, err := db.LLen(key)
		return m{"key": key, "length": n}, err
	})
}
