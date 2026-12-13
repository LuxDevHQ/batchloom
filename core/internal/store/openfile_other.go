//go:build !windows

package store

import "os"

// openDataFile opens a segment file. Unix lets other processes delete it while open.
func openDataFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	return os.OpenFile(path, flag, perm)
}
