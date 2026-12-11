package transitions

import (
	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	"github.com/kuetix/std-kahadb/store"
)

type dbTransitions struct{ workflow.BaseServiceTransition }

func NewDbTransitions() interfaces.ServiceTransitions { return &dbTransitions{} }

// Stats reports index sizes and journal state.
func (t *dbTransitions) Stats() domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		s, err := db.Stats()
		return m{
			"strings": s.Strings, "lists": s.Lists, "sets": s.Sets, "sortedSets": s.SortedSets,
			"offloaded": s.Offloaded, "volatile": s.Volatile,
			"journalFiles": s.JournalFiles, "journalBytes": s.JournalBytes,
			"currentFile": s.CurrentFile, "opsSinceCheckpoint": s.OpsSinceCheckpoint,
			"lastCheckpoint": s.LastCheckpoint.UTC().Format("2006-01-02T15:04:05Z"),
		}, err
	})
}

// Checkpoint snapshots the index and collects obsolete journal files now.
func (t *dbTransitions) Checkpoint() domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		return m{"checkpointed": true}, db.Checkpoint()
	})
}

// PurgeExpired physically drops expired keys now (they are already invisible).
func (t *dbTransitions) PurgeExpired() domain.FlowStepResult {
	return run(func(db *store.DB) (interface{}, error) {
		return m{"purged": db.PurgeExpired()}, nil
	})
}
