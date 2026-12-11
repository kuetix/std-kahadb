package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-kahadb/store"
)

type kvTransitions struct{ workflow.BaseServiceTransition }

func NewKvTransitions() interfaces.ServiceTransitions { return &kvTransitions{} }

// Set stores a durable value (journalled). ttlSeconds 0 = no expiry.
func (t *kvTransitions) Set(key, value string, ttlSeconds int) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		return m{"key": key}, db.Set(key, value, ttl(ttlSeconds))
	})
}

// SetVolatile stores a value that is never journalled: lost on restart
// (ActiveMQ's non-persistent messages).
func (t *kvTransitions) SetVolatile(key, value string, ttlSeconds int) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		return m{"key": key}, db.SetVolatile(key, value, ttl(ttlSeconds))
	})
}

// Get never fails on a missing key: it answers found=false.
func (t *kvTransitions) Get(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		v, ok, err := db.Get(key)
		return m{"key": key, "found": ok, "value": v}, err
	})
}

func (t *kvTransitions) Exists(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.Exists(key)
		return m{"key": key, "exists": ok}, err
	})
}

// Del removes a key of any type.
func (t *kvTransitions) Del(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.Del(key)
		return m{"key": key, "deleted": ok}, err
	})
}

func (t *kvTransitions) Expire(key string, ttlSeconds int) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		ok, err := db.Expire(key, ttl(ttlSeconds))
		return m{"key": key, "applied": ok}, err
	})
}

// TTL reports the milliseconds left on a key (ttlMs 0 = never expires).
func (t *kvTransitions) TTL(key string) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		d, ok, err := db.TTL(key)
		return m{"key": key, "found": ok, "ttlMs": d.Milliseconds()}, err
	})
}

func (t *kvTransitions) Incr(key string) domain.FlowStepResult { return t.IncrBy(key, 1) }
func (t *kvTransitions) Decr(key string) domain.FlowStepResult { return t.IncrBy(key, -1) }

func (t *kvTransitions) IncrBy(key string, delta int) domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		n, err := db.Incr(key, int64(delta))
		return m{"key": key, "value": n}, err
	})
}
