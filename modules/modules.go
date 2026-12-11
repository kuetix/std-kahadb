package modules

import (
	di "github.com/kuetix/container"
	StdCoreModule "github.com/kuetix/std-core/modules"
	"github.com/kuetix/std-kahadb/modules/kahadb/transitions"
)

func init() {
	di.Boot()
}

func Enable() {
	StdCoreModule.Enable()
}

// Shutdown checkpoints and closes the store; call it before the process exits
// so the next start replays nothing.
func Shutdown() error { return transitions.Shutdown() }
