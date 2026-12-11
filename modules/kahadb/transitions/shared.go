package transitions

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/std-kahadb/store"
)

// One store per process: the journal has a single writer. Every transition in
// every group (and every workflow, including scheduled ones) shares it.
var (
	mu       sync.Mutex
	shared   *store.DB
	opened   error
	external bool // the store was handed in by UseDB; its owner closes it
)

// UseDB makes db the process-wide store instead of opening one from the environment: a node of a replicated
// cluster (package cluster) hands in its replicated DB here, so every workflow's kahadb/* step goes through
// Raft. The caller keeps ownership and closes it.
func UseDB(db *store.DB) {
	mu.Lock()
	defer mu.Unlock()
	shared, opened, external = db, nil, true
}

// Env:
//
//	KAHADB_DIR          journal + checkpoint directory   (default ./data/kahadb)
//	KAHADB_SYNC         interval | always | never        (default interval)
//	KAHADB_MAX_FILE_MB  journal file size before rotation (default 16)
//	KAHADB_LOCK_WAIT    0 (default: fail if another process owns the directory), a duration such
//	                    as 30s, or "forever": wait for the owner to exit (standby node)
func optionsFromEnv() store.Options {
	o := store.Options{Dir: os.Getenv("KAHADB_DIR")}
	if o.Dir == "" {
		o.Dir = "./data/kahadb"
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv("KAHADB_SYNC"))) {
	case "always":
		o.Sync = store.SyncAlways
	case "never":
		o.Sync = store.SyncNever
	}
	if mb, _ := strconv.Atoi(os.Getenv("KAHADB_MAX_FILE_MB")); mb > 0 {
		o.MaxFileBytes = int64(mb) << 20
	}
	switch w := strings.ToLower(strings.TrimSpace(os.Getenv("KAHADB_LOCK_WAIT"))); w {
	case "", "0":
	case "forever":
		o.LockWait = -1
	default:
		if d, err := time.ParseDuration(w); err == nil {
			o.LockWait = d
		}
	}
	return o
}

// OnLockWait, when set, is called once if the store has to wait for another process to release it.
var OnLockWait func()

// DB returns the process-wide store, opening it on first use.
func DB() (*store.DB, error) {
	mu.Lock()
	defer mu.Unlock()
	if shared == nil && opened == nil {
		o := optionsFromEnv()
		o.OnWait = OnLockWait
		shared, opened = store.Open(o)
	}
	return shared, opened
}

// Shutdown checkpoints and closes the store. Call it on process exit.
func Shutdown() error {
	mu.Lock()
	defer mu.Unlock()
	if shared == nil {
		return nil
	}
	if external {
		shared, opened, external = nil, fmt.Errorf("kahadb: shut down"), false
		return nil
	}
	err := shared.Close()
	shared, opened = nil, fmt.Errorf("kahadb: shut down")
	return err
}

func ttl(seconds int) time.Duration { return time.Duration(seconds) * time.Second }

func okResult(resp interface{}) (r domain.FlowStepResult) {
	r.Success = true
	r.StatusCode = http.StatusOK
	r.Response = resp
	return
}

func failResult(err error) (r domain.FlowStepResult) {
	r.Error = err
	r.StatusCode = http.StatusInternalServerError
	return
}

// run opens the store and runs f, turning a store error into a failed step.
func run(f func(db *store.DB) (interface{}, error)) domain.FlowStepResult {
	db, err := DB()
	if err != nil {
		return failResult(err)
	}
	resp, err := f(db)
	if err != nil {
		return failResult(err)
	}
	return okResult(resp)
}

type m = map[string]interface{}
