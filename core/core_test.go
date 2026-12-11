package main

import (
	"errors"
	"fmt"
	"sync"
	"testing"
)

func TestVersionRoundTrip(t *testing.T) {
	p := Version()
	defer freeCString(p)
	if got := goString(p); got != version {
		t.Fatalf("Version() = %q, want %q", got, version)
	}
}

func TestLastErrorReturnsAndClearsMessage(t *testing.T) {
	code := fail(errors.New("boom"))
	if code >= 0 {
		t.Fatalf("fail() returned %d, want negative", code)
	}
	p := lastError(code)
	if isNull(p) {
		t.Fatal("LastError returned NULL for a fresh code")
	}
	got := goString(p)
	freeCString(p)
	if got != "boom" {
		t.Fatalf("message = %q, want %q", got, "boom")
	}
	if p2 := lastError(code); !isNull(p2) {
		freeCString(p2)
		t.Fatal("LastError returned a message twice for the same code")
	}
}

func TestLastErrorUnknownCodes(t *testing.T) {
	for _, code := range []int64{0, 1, 42, -1 << 40} {
		if p := lastError(code); !isNull(p) {
			freeCString(p)
			t.Fatalf("LastError(%d) returned a message, want NULL", code)
		}
	}
}

func TestFreeBufferNilIsSafe(t *testing.T) {
	FreeBuffer(nil)
}

func TestRegistryEvictsOldest(t *testing.T) {
	r := newErrorRegistry(3)
	first := r.put("a")
	for _, m := range []string{"b", "c", "d"} {
		r.put(m)
	}
	if _, ok := r.take(first); ok {
		t.Fatal("oldest entry was not evicted")
	}
	if n := r.pending(); n != 3 {
		t.Fatalf("pending = %d, want 3", n)
	}
}

func TestRegistryConcurrentCallersGetTheirOwnMessage(t *testing.T) {
	r := newErrorRegistry(100000)
	const workers, each = 16, 500
	var wg sync.WaitGroup
	failures := make(chan string, workers)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			for i := 0; i < each; i++ {
				want := fmt.Sprintf("w%d-%d", w, i)
				code := r.put(want)
				got, ok := r.take(code)
				if !ok || got != want {
					failures <- fmt.Sprintf("got %q (ok=%v), want %q", got, ok, want)
					return
				}
			}
		}(w)
	}
	wg.Wait()
	close(failures)
	for f := range failures {
		t.Error(f)
	}
	if n := r.pending(); n != 0 {
		t.Fatalf("pending = %d after all takes, want 0", n)
	}
}
