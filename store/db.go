package store

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sync"
	"time"
)

// SyncMode controls when journal writes are forced to disk.
type SyncMode int

const (
	// SyncInterval fsyncs in the background (default). A process crash loses
	// nothing (the write already reached the OS); a power loss can lose the
	// last SyncInterval of writes.
	SyncInterval SyncMode = iota
	// SyncAlways fsyncs every mutation: nothing acknowledged is ever lost.
	SyncAlways
	// SyncNever leaves flushing to the OS (tests, throwaway data).
	SyncNever
)

type Options struct {
	Dir                string
	MaxFileBytes       int64         // journal file size before rotation (default 16 MiB)
	Sync               SyncMode      // default SyncInterval
	SyncInterval       time.Duration // default 100ms
	CheckpointInterval time.Duration // default 30s
	CheckpointOps      int           // checkpoint after this many mutations (default 20000)
	InlineMax          int           // string values larger than this live in the journal (default 1024)
	Now                func() time.Time

	// LockWait is how long Open waits for another process to release the directory:
	// 0 fails at once (default), > 0 waits that long, < 0 waits forever. That is the
	// standby half of active/passive failover: the standby blocks here, and the
	// operating system releases the lock the moment the active process dies.
	LockWait time.Duration
	// OnWait is called once, when Open first finds the directory locked and starts waiting.
	OnWait func()
}

// ErrLocked means another process owns the directory.
var ErrLocked = errors.New("kahadb: directory is in use by another process")

// acquire takes the directory lock, waiting as Options.LockWait says.
func acquire(path string, o Options) (*os.File, error) {
	var deadline time.Time
	if o.LockWait > 0 {
		deadline = time.Now().Add(o.LockWait)
	}
	told := false
	for {
		f, err := lockDir(path)
		if err == nil {
			return f, nil
		}
		if !errors.Is(err, ErrLocked) || o.LockWait == 0 || (!deadline.IsZero() && time.Now().After(deadline)) {
			return nil, err
		}
		if !told && o.OnWait != nil {
			told = true
			o.OnWait()
		}
		time.Sleep(250 * time.Millisecond)
	}
}

func (o *Options) defaults() {
	if o.MaxFileBytes <= 0 {
		o.MaxFileBytes = 16 << 20
	}
	if o.SyncInterval <= 0 {
		o.SyncInterval = 100 * time.Millisecond
	}
	if o.CheckpointInterval <= 0 {
		o.CheckpointInterval = 30 * time.Second
	}
	if o.CheckpointOps <= 0 {
		o.CheckpointOps = 20000
	}
	if o.InlineMax <= 0 {
		o.InlineMax = 1024
	}
	if o.Now == nil {
		o.Now = time.Now
	}
}

type DB struct {
	proposer Proposer // non-nil in a cluster: writes are replicated instead of journalled directly
	maxT     int64    // highest command time applied through ApplyCommand
	opts     Options
	mu       sync.RWMutex
	ix       *index
	lockf    *os.File

	cur      uint32
	w        *os.File
	size     int64
	dirty    bool
	opsSince int
	lastCkpt time.Time
	closed   bool

	rmu     sync.Mutex
	readers map[uint32]*os.File

	stop chan struct{}
	wg   sync.WaitGroup
}

// Open opens (creating if needed) the store in opts.Dir, recovering from the
// last checkpoint and the journal tail.
func Open(opts Options) (*DB, error) {
	opts.defaults()
	if opts.Dir == "" {
		return nil, fmt.Errorf("kahadb: Dir is required")
	}
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	lf, err := acquire(joinDir(opts.Dir, "LOCK"), opts)
	if err != nil {
		return nil, err
	}
	d := &DB{opts: opts, ix: newIndex(), lockf: lf, readers: map[uint32]*os.File{}, stop: make(chan struct{})}
	if err := d.recover(); err != nil {
		d.closeFiles()
		unlockDir(lf)
		return nil, err
	}
	d.lastCkpt = opts.Now()
	d.wg.Add(2)
	go d.syncLoop()
	go d.maintLoop()
	return d, nil
}

func (d *DB) recover() error {
	ck, err := loadCheckpoint(d.opts.Dir)
	if err != nil {
		return err
	}
	var startFile uint32
	var startOff int64
	if ck != nil {
		d.restore(ck)
		startFile, startOff = ck.File, ck.Off
	}
	ids, err := listFiles(d.opts.Dir)
	if err != nil {
		return err
	}
	if ck == nil && len(ids) > 0 && ids[0] != 1 {
		return fmt.Errorf("%w: journal starts at file %d but there is no checkpoint", ErrCorrupt, ids[0])
	}
	var replay []uint32
	for _, id := range ids {
		if id >= startFile {
			replay = append(replay, id)
		}
	}
	for i, id := range replay {
		from := int64(0)
		if id == startFile {
			from = startOff
		}
		path := joinDir(d.opts.Dir, fileName(id))
		end, clean, err := scanFile(path, from, func(off int64, payload []byte) error {
			var r rec
			if err := json.Unmarshal(payload, &r); err != nil {
				return fmt.Errorf("%w: %s@%d: %v", ErrCorrupt, fileName(id), off, err)
			}
			d.apply(&r, loc{File: id, Off: off, Len: uint32(len(payload))})
			return nil
		})
		if err != nil {
			return err
		}
		if !clean {
			if i != len(replay)-1 {
				return fmt.Errorf("%w: damaged frame in %s at offset %d (not the newest file)", ErrCorrupt, fileName(id), end)
			}
			// Torn tail of the newest file: a crash mid-write. Drop the partial frame.
			if err := os.Truncate(path, end); err != nil {
				return err
			}
		}
	}
	d.cur = 1
	if n := len(ids); n > 0 {
		d.cur = ids[n-1]
	}
	if d.cur < startFile {
		d.cur = startFile
	}
	return d.openWriter()
}

func (d *DB) openWriter() error {
	f, err := os.OpenFile(joinDir(d.opts.Dir, fileName(d.cur)), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return err
	}
	end, err := f.Seek(0, 2)
	if err != nil {
		f.Close()
		return err
	}
	d.w, d.size = f, end
	return syncDir(d.opts.Dir)
}

// rotate closes the current file and starts the next. Callers hold d.mu.
func (d *DB) rotate() error {
	if err := d.w.Sync(); err != nil {
		return err
	}
	d.dirty = false
	if err := d.w.Close(); err != nil {
		return err
	}
	d.cur++
	return d.openWriter()
}

// commit appends one record to the journal. Callers hold d.mu (write).
func (d *DB) commit(r *rec) (loc, error) {
	payload, err := json.Marshal(r)
	if err != nil {
		return loc{}, err
	}
	frame := encodeFrame(payload)
	if d.size > 0 && d.size+int64(len(frame)) > d.opts.MaxFileBytes {
		if err := d.rotate(); err != nil {
			return loc{}, err
		}
	}
	off := d.size
	if _, err := d.w.Write(frame); err != nil {
		_ = d.w.Truncate(off) // never leave a partial frame behind a failed write
		_, _ = d.w.Seek(off, 0)
		return loc{}, err
	}
	d.size += int64(len(frame))
	d.dirty = true
	d.opsSince++
	if d.opts.Sync == SyncAlways {
		if err := d.w.Sync(); err != nil {
			return loc{}, err
		}
		d.dirty = false
	}
	return loc{File: d.cur, Off: off, Len: uint32(len(payload))}, nil
}

// write journals r then applies it.
func (d *DB) write(r *rec) error {
	l, err := d.commit(r)
	if err != nil {
		return err
	}
	d.apply(r, l)
	return nil
}

// readValue loads an offloaded value from its journal frame.
func (d *DB) readValue(l loc) (string, error) {
	var f *os.File
	if l.File == d.cur {
		f = d.w
	} else {
		d.rmu.Lock()
		f = d.readers[l.File]
		if f == nil {
			var err error
			if f, err = os.Open(joinDir(d.opts.Dir, fileName(l.File))); err != nil {
				d.rmu.Unlock()
				return "", err
			}
			d.readers[l.File] = f
		}
		d.rmu.Unlock()
	}
	buf := make([]byte, frameHeader+int(l.Len))
	if _, err := f.ReadAt(buf, l.Off); err != nil {
		return "", fmt.Errorf("%w: reading value at %s@%d: %v", ErrCorrupt, fileName(l.File), l.Off, err)
	}
	payload := buf[frameHeader:]
	if crc32.Checksum(payload, crcTable) != binary.BigEndian.Uint32(buf[4:8]) {
		return "", fmt.Errorf("%w: checksum mismatch at %s@%d", ErrCorrupt, fileName(l.File), l.Off)
	}
	var r rec
	if err := json.Unmarshal(payload, &r); err != nil {
		return "", fmt.Errorf("%w: %v", ErrCorrupt, err)
	}
	return r.V, nil
}

func (d *DB) nowMs() int64 { return d.opts.Now().UnixMilli() }

// gcNow is the clock for housekeeping that changes state (dropping expired entries from the index or a
// checkpoint). A replica fed by ApplyCommand must use the command clock: its wall clock can be ahead of the
// proposer's, and purging an entry that is still live at the command time makes it answer later commands
// differently from its peers. Without replicated commands (maxT == 0) it is the wall clock, as before.
func (d *DB) gcNow() int64 {
	if d.maxT > 0 {
		return d.maxT
	}
	return d.nowMs()
}

func (d *DB) expiry(ttl time.Duration) int64 {
	if ttl <= 0 {
		return 0
	}
	return d.nowMs() + ttl.Milliseconds()
}

func (e *strEntry) expired(now int64) bool { return e.exp > 0 && e.exp <= now }

// liveStr returns the unexpired string entry for key, or nil.
func (d *DB) liveStr(key string) *strEntry {
	e := d.ix.strs[key]
	if e == nil || e.expired(d.nowMs()) {
		return nil
	}
	return e
}

func (d *DB) syncLoop() {
	defer d.wg.Done()
	if d.opts.Sync != SyncInterval {
		return
	}
	t := time.NewTicker(d.opts.SyncInterval)
	defer t.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
			d.mu.Lock()
			w, dirty := d.w, d.dirty
			d.dirty = false
			d.mu.Unlock()
			if dirty {
				_ = w.Sync() // a file closed by rotation was already synced there
			}
		}
	}
}

func (d *DB) maintLoop() {
	defer d.wg.Done()
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-d.stop:
			return
		case <-t.C:
			d.mu.Lock()
			if !d.closed {
				d.purgeExpiredLocked()
				if d.opsSince >= d.opts.CheckpointOps ||
					(d.opsSince > 0 && d.opts.Now().Sub(d.lastCkpt) >= d.opts.CheckpointInterval) {
					_ = d.checkpointLocked()
				}
			}
			d.mu.Unlock()
		}
	}
}

// PurgeExpired physically drops expired keys now (they are already invisible).
func (d *DB) PurgeExpired() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.purgeExpiredLocked()
}

func (d *DB) purgeExpiredLocked() int {
	now, n := d.gcNow(), 0
	for k, e := range d.ix.strs {
		if e.expired(now) {
			delete(d.ix.strs, k) // not journalled: replay re-derives the same expiry
			n++
		}
	}
	return n
}

func (d *DB) closeFiles() {
	if d.w != nil {
		d.w.Close()
	}
	d.rmu.Lock()
	for _, f := range d.readers {
		f.Close()
	}
	d.readers = map[uint32]*os.File{}
	d.rmu.Unlock()
}

// Close checkpoints, syncs and releases the directory.
func (d *DB) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	close(d.stop)
	d.mu.Unlock()
	d.wg.Wait()

	d.mu.Lock()
	defer d.mu.Unlock()
	err := d.checkpointLocked()
	if serr := d.w.Sync(); err == nil {
		err = serr
	}
	d.closeFiles()
	unlockDir(d.lockf)
	return err
}
