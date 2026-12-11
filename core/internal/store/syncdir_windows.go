//go:build windows

package store

// syncDir is a no-op on Windows: NTFS journals directory changes itself, and
// directories cannot be opened for FlushFileBuffers without special flags.
func syncDir(string) error { return nil }
