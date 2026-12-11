// Package store is an embedded, crash-safe storage engine modelled on
// ActiveMQ's KahaDB.
//
//	journal   append-only data files (db-<n>.log) of checksummed frames; every
//	          mutation is one frame, written before it is applied
//	index     in-memory maps (strings, lists, sets, sorted sets). Large string
//	          values are NOT kept in memory: the index holds their journal
//	          location and reads them back on demand, like KahaDB does for
//	          message bodies
//	checkpoint a snapshot of the index plus a journal position; startup loads
//	          it and replays only the tail
//	GC        a journal file is deleted once it is behind the checkpoint and no
//	          live value points into it
//	recovery  a torn final frame (crash mid-write) is truncated; corruption in
//	          an older file is reported, never silently skipped
//
// One process owns a directory at a time (flock). All methods are safe for
// concurrent use.
package store
