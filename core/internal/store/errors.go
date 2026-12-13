package store

import (
	"errors"
	"fmt"
)

// Error kinds. They cross the C boundary as the "Kind: " prefix of an error message,
// and the Python side maps each kind to an exception class.
const (
	KindInvalidArgument   = "InvalidArgument"
	KindTopicNotFound     = "TopicNotFound"
	KindTopicExists       = "TopicExists"
	KindStoreLocked       = "StoreLocked"
	KindIncompatibleStore = "IncompatibleStore"
	KindNotAStore         = "NotAStore"
	KindStoreClosed       = "StoreClosed"
	KindCorruptStore      = "CorruptStore"
	KindStaleGeneration   = "StaleGeneration"
	KindGroupNotFound     = "GroupNotFound"
	KindPipelineNotFound  = "PipelineNotFound"
)

// Error is an error with a kind the Python side understands.
type Error struct {
	Kind string
	Msg  string
}

func (e *Error) Error() string { return e.Kind + ": " + e.Msg }

func newErr(kind, format string, args ...any) error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, args...)}
}

// KindOf returns the kind of err, or "" for an unclassified error.
func KindOf(err error) string {
	var e *Error
	if errors.As(err, &e) {
		return e.Kind
	}
	return ""
}
