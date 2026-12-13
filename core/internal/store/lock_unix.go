//go:build !windows

package store

import (
	"errors"
	"os"
	"syscall"
)

// lockFile locks f. exclusive picks LOCK_EX over LOCK_SH; wait blocks until the
// lock is free, otherwise errLocked is returned at once if it is held.
// flock locks belong to the open file, so two opens in one process exclude each
// other just like two processes do.
func lockFile(f *os.File, exclusive, wait bool) error {
	how := syscall.LOCK_SH
	if exclusive {
		how = syscall.LOCK_EX
	}
	if !wait {
		how |= syscall.LOCK_NB
	}
	for {
		err := syscall.Flock(int(f.Fd()), how)
		if errors.Is(err, syscall.EINTR) {
			continue
		}
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return errLocked
		}
		return err
	}
}

func unlockFile(f *os.File) error {
	return syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
}

// isFileBusy reports whether err means another process has the file open in a
// way that blocks deleting it. Unix lets open files be unlinked.
func isFileBusy(error) bool { return false }
