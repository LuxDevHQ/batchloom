//go:build windows

package store

import (
	"os"
	"syscall"
)

// openDataFile opens a segment file with FILE_SHARE_DELETE, so that another process
// can delete it (by retention) while this one still has it open, as on Unix.
// os.OpenFile does not share delete access.
func openDataFile(path string, flag int, perm os.FileMode) (*os.File, error) {
	p, err := syscall.UTF16PtrFromString(path)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	access := uint32(syscall.GENERIC_READ | syscall.GENERIC_WRITE)
	share := uint32(syscall.FILE_SHARE_READ | syscall.FILE_SHARE_WRITE | syscall.FILE_SHARE_DELETE)
	var create uint32
	switch {
	case flag&os.O_CREATE != 0 && flag&os.O_EXCL != 0:
		create = syscall.CREATE_NEW
	case flag&os.O_CREATE != 0 && flag&os.O_TRUNC != 0:
		create = syscall.CREATE_ALWAYS
	case flag&os.O_CREATE != 0:
		create = syscall.OPEN_ALWAYS
	case flag&os.O_TRUNC != 0:
		create = syscall.TRUNCATE_EXISTING
	default:
		create = syscall.OPEN_EXISTING
	}
	h, err := syscall.CreateFile(p, access, share, nil, create, syscall.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: path, Err: err}
	}
	return os.NewFile(uintptr(h), path), nil
}
