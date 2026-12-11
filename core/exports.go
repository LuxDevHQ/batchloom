// Package main is the Tidestream core, built as a C shared library
// (go build -buildmode=c-shared) and loaded by the Python package via ctypes.
//
// Boundary rules (DECISIONS.md D1, D4):
//   - Go never calls into Python.
//   - Every buffer returned to the caller is allocated with C.malloc and must be
//     released with FreeBuffer. No Go pointer is ever handed out.
//   - Fallible exports return a negative code on failure; LastError(code)
//     returns the message for that code.
package main

/*
#include <stdlib.h>
*/
import "C"

import "unsafe"

// version is set at build time with -ldflags "-X main.version=...".
var version = "0.0.0+dev"

// Version returns the core version as a NUL-terminated string.
// The caller must release it with FreeBuffer.
//
//export Version
func Version() *C.char {
	return C.CString(version)
}

// LastError returns the message for a negative code returned by a fallible
// export, and forgets it. It returns NULL when the code is unknown (already
// collected, evicted, or never issued). The caller must release a non-NULL
// result with FreeBuffer.
//
//export LastError
func LastError(code C.longlong) *C.char {
	msg, ok := errs.take(int64(code))
	if !ok {
		return nil
	}
	return C.CString(msg)
}

// FreeBuffer releases a buffer previously returned by this library.
// Passing NULL is allowed and does nothing.
//
//export FreeBuffer
func FreeBuffer(p unsafe.Pointer) {
	C.free(p)
}

// goString copies a C string into Go memory. Test helper: _test.go files
// cannot use cgo directly.
func goString(p *C.char) string {
	return C.GoString(p)
}

// lastError calls LastError with a Go integer. Test helper, as above.
func lastError(code int64) *C.char {
	return LastError(C.longlong(code))
}

// isNull reports whether p is NULL. Test helper, as above.
func isNull(p *C.char) bool {
	return p == nil
}

// freeCString releases p. Test helper, as above.
func freeCString(p *C.char) {
	FreeBuffer(unsafe.Pointer(p))
}

func main() {}
