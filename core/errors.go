package main

import "sync"

// maxPendingErrors bounds the registry so a caller that never collects its
// errors cannot grow memory without limit. The oldest entries are dropped first.
const maxPendingErrors = 1024

// errorRegistry hands out a unique id for each failure, so concurrent callers
// on different threads never read each other's error message.
//
// Contract for every fallible export: on failure it returns -id (a negative
// number), and the caller passes that value to LastError to fetch and clear
// the message. Ids are never reused within a process.
type errorRegistry struct {
	mu    sync.Mutex
	next  int64
	msgs  map[int64]string
	order []int64
	max   int
}

func newErrorRegistry(max int) *errorRegistry {
	return &errorRegistry{msgs: make(map[int64]string), max: max}
}

// put stores msg and returns the negative code to hand back across the boundary.
func (r *errorRegistry) put(msg string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.next++
	id := r.next
	r.msgs[id] = msg
	r.order = append(r.order, id)
	for len(r.order) > r.max {
		delete(r.msgs, r.order[0])
		r.order = r.order[1:]
	}
	return -id
}

// take returns and removes the message for a code produced by put.
func (r *errorRegistry) take(code int64) (string, bool) {
	if code >= 0 {
		return "", false
	}
	id := -code
	r.mu.Lock()
	defer r.mu.Unlock()
	msg, ok := r.msgs[id]
	if !ok {
		return "", false
	}
	delete(r.msgs, id)
	for i, v := range r.order {
		if v == id {
			r.order = append(r.order[:i], r.order[i+1:]...)
			break
		}
	}
	return msg, true
}

func (r *errorRegistry) pending() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.msgs)
}

var errs = newErrorRegistry(maxPendingErrors)

// fail records err and returns the code a fallible export should return.
func fail(err error) int64 {
	return errs.put(err.Error())
}
