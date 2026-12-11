//go:build windows

package store

import "os"

// Windows: no advisory lock; run a single process per directory.
func lockDir(path string) (*os.File, error) {
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
}

func unlockDir(f *os.File) {
	if f != nil {
		_ = f.Close()
	}
}
