package store

import "time"

// Settings is the configuration and replication position of an open store, for operators (console, metrics).
type Settings struct {
	Dir                string
	Sync               string // always | interval | never
	MaxFileBytes       int64
	InlineMax          int
	CheckpointInterval time.Duration
	CheckpointOps      int
	Replicated         bool  // writes go through a replicated log
	CommandClock       int64 // unix ms: the newest command time applied (0 until a replicated command ran)
}

func (d *DB) Settings() Settings {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := Settings{Dir: d.opts.Dir, MaxFileBytes: d.opts.MaxFileBytes, InlineMax: d.opts.InlineMax,
		CheckpointInterval: d.opts.CheckpointInterval, CheckpointOps: d.opts.CheckpointOps,
		Replicated: d.proposer != nil, CommandClock: d.maxT}
	switch d.opts.Sync {
	case SyncAlways:
		s.Sync = "always"
	case SyncNever:
		s.Sync = "never"
	default:
		s.Sync = "interval"
	}
	return s
}
