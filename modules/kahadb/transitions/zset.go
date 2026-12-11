package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-kahadb/store"
)

type zsetTransitions struct{ workflow.BaseServiceTransition }

func NewZsetTransitions() interfaces.ServiceTransitions { return &zsetTransitions{} }

func (t *zsetTransitions) ZAdd(key, member string, score float64) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.ZAdd(key, member, score)
		return m{"key": key, "added": ok}, err
	})
}

func (t *zsetTransitions) ZRem(key, member string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.ZRem(key, member)
		return m{"key": key, "removed": ok}, err
	})
}

// ZScore never fails on a missing member: it answers found=false.
func (t *zsetTransitions) ZScore(key, member string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		s, ok, err := db.ZScore(key, member)
		return m{"key": key, "found": ok, "score": s}, err
	})
}

// ZRange answers the members (by score, then name) themselves.
func (t *zsetTransitions) ZRange(key string, start, stop int) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) { return db.ZRange(key, start, stop) })
}

func (t *zsetTransitions) ZCard(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		n, err := db.ZCard(key)
		return m{"key": key, "count": n}, err
	})
}
