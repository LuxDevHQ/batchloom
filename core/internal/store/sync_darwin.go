package store

import (
	"os"
	"syscall"
)

// syncFile flushes f to stable storage. On macOS plain fsync only reaches the
// drive's cache, so F_FULLFSYNC is used (D7), falling back to fsync if the
// filesystem does not support it.
func syncFile(f *os.File) error {
	const fFullFsync = 51 // F_FULLFSYNC
	_, _, errno := syscall.Syscall(syscall.SYS_FCNTL, f.Fd(), fFullFsync, 0)
	if errno == 0 {
		return nil
	}
	return f.Sync()
}
