package store

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"testing"
	"time"
)

// Two Stores on one directory behave like two processes: separate file handles,
// locks and in-memory views.

func TestSharedStoresSeeEachOthersWrites(t *testing.T) {
	dir := t.TempDir()
	a, b := openT(t, dir), openT(t, dir)
	mustTopic(t, a, TopicConfig{Name: "t", Partitions: 1, SegmentBytes: 2048})

	// b learns about the topic from the catalog.
	if names, err := b.TopicNames(); err != nil || len(names) != 1 {
		t.Fatalf("b.TopicNames = %v, %v", names, err)
	}
	appendN(t, a, "t", 0, 30, 0) // several segment rolls (2 KiB segments)
	appendN(t, b, "t", 0, 30, 30)
	appendN(t, a, "t", 0, 30, 60)
	for _, s := range []*Store{a, b} {
		res, err := s.Poll("t", 0, 0, 1000, 1<<30)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Records) != 90 || res.End != 90 {
			t.Fatalf("got %d records, end %d; want 90", len(res.Records), res.End)
		}
		for i, r := range res.Records {
			if r.Offset != int64(i) || !bytes.Equal(r.Value, val(i)) {
				t.Fatalf("record %d = offset %d %q", i, r.Offset, r.Value)
			}
		}
	}
	// A fresh open recovers a store written by two writers.
	a.Close()
	b.Close()
	c := openT(t, dir)
	res, err := c.Poll("t", 0, 0, 1000, 1<<30)
	if err != nil || len(res.Records) != 90 {
		t.Fatalf("after reopen: %d records, %v", len(res.Records), err)
	}
}

func TestSharedConcurrentWritersUniqueOffsets(t *testing.T) {
	dir := t.TempDir()
	stores := []*Store{openT(t, dir), openT(t, dir), openT(t, dir)}
	mustTopic(t, stores[0], TopicConfig{Name: "t", Partitions: 2, SegmentBytes: 4096})
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen := map[int][]int64{}
	for w, s := range stores {
		for g := 0; g < 3; g++ {
			wg.Add(1)
			go func(w, g int, s *Store) {
				defer wg.Done()
				for i := 0; i < 50; i++ {
					recs := []AppendRecord{
						{Partition: 0, Record: Record{Value: []byte(fmt.Sprintf("w%d-g%d-%d", w, g, i))}},
						{Partition: 1, Record: Record{Value: []byte(fmt.Sprintf("w%d-g%d-%d", w, g, i))}},
					}
					out, err := s.Append("t", recs)
					if err != nil {
						t.Error(err)
						return
					}
					mu.Lock()
					for _, o := range out {
						seen[o.Partition] = append(seen[o.Partition], o.Offset)
					}
					mu.Unlock()
				}
			}(w, g, s)
		}
	}
	wg.Wait()
	for p := 0; p < 2; p++ {
		offs := seen[p]
		sort.Slice(offs, func(i, j int) bool { return offs[i] < offs[j] })
		for i, o := range offs {
			if o != int64(i) {
				t.Fatalf("partition %d: offset %d at position %d", p, o, i)
			}
		}
		res, err := stores[1].Poll("t", p, 0, 10000, 1<<30)
		if err != nil || len(res.Records) != 450 {
			t.Fatalf("partition %d: read %d, %v", p, len(res.Records), err)
		}
	}
}

func TestSharedRetentionSeenByOtherStore(t *testing.T) {
	dir := t.TempDir()
	a, b := openT(t, dir), openT(t, dir)
	mustTopic(t, a, TopicConfig{Name: "t", Partitions: 1, SegmentBytes: 1024, RetentionBytes: 2048})
	appendN(t, a, "t", 0, 100, 0)
	if _, err := b.Poll("t", 0, 0, 1, 1<<20); err != nil {
		t.Fatal(err)
	}
	if n, err := a.EnforceRetention(); err != nil || n == 0 {
		t.Fatalf("EnforceRetention = %d, %v", n, err)
	}
	offA, _ := a.Offsets("t")
	// b notices the deletion (checked at most once per vanishCheckEvery, or on write).
	appendN(t, b, "t", 0, 1, 100)
	offB, _ := b.Offsets("t")
	if offB[0].Start != offA[0].Start || offB[0].End != 101 {
		t.Fatalf("b sees %+v, a saw %+v", offB[0], offA[0])
	}
}

// A writer that dies mid-append leaves a torn record at the end of the active
// segment. Readers in other processes must ignore it, and the next writer (which
// holds the partition lock, so knows nothing is in flight) must cut it off before
// appending, so no garbage ever sits between valid records.
func TestSharedTornTailIgnoredByReadersAndRepairedByNextWriter(t *testing.T) {
	dir := t.TempDir()
	a, b := openT(t, dir), openT(t, dir)
	mustTopic(t, a, TopicConfig{Name: "t", Partitions: 1})
	appendN(t, a, "t", 0, 10, 0)

	// Simulate the dead writer: half of an encoded record after the valid ones.
	rec := Record{Offset: 10, Timestamp: 1, Value: val(999)}
	enc := appendEncoded(nil, &rec)
	logPath := filepath.Join(dir, "topics", "t", "0", segmentName(0, ".log"))
	f, err := os.OpenFile(logPath, os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.Write(enc[:len(enc)/2]); err != nil {
		t.Fatal(err)
	}
	f.Close()

	// A reader in another process sees only the complete records.
	res, err := b.Poll("t", 0, 0, 100, 1<<20)
	if err != nil || len(res.Records) != 10 || res.End != 10 {
		t.Fatalf("reader saw %d records, end %d, err %v", len(res.Records), res.End, err)
	}
	// The next writer repairs the tail and continues at offset 10.
	appendN(t, b, "t", 0, 5, 10)
	for _, s := range []*Store{a, b} {
		res, err := s.Poll("t", 0, 0, 100, 1<<20)
		if err != nil || len(res.Records) != 15 {
			t.Fatalf("after repair: %d records, %v", len(res.Records), err)
		}
		for i, r := range res.Records {
			if r.Offset != int64(i) || !bytes.Equal(r.Value, val(i)) {
				t.Fatalf("record %d: offset %d value %q", i, r.Offset, r.Value)
			}
		}
	}
	// And a fresh open (full recovery scan) agrees.
	a.Close()
	b.Close()
	c := openT(t, dir)
	if res, err := c.Poll("t", 0, 0, 100, 1<<20); err != nil || len(res.Records) != 15 {
		t.Fatalf("after reopen: %d records, %v", len(res.Records), err)
	}
}

// Several processes (here: goroutines with their own file handles) creating the same new
// store at once must all succeed: none may see the other's half-written marker or new
// metadata file and refuse the directory as "not a Batchloom store".
func TestConcurrentCreateOfNewStore(t *testing.T) {
	for round := 0; round < 30; round++ {
		dir := filepath.Join(t.TempDir(), "store")
		const n = 8
		errs := make(chan error, n)
		stores := make(chan *Store, n)
		var start sync.WaitGroup
		start.Add(1)
		for i := 0; i < n; i++ {
			go func() {
				start.Wait()
				s, err := Open(dir, Options{})
				errs <- err
				stores <- s
			}()
		}
		start.Done()
		for i := 0; i < n; i++ {
			if err := <-errs; err != nil {
				t.Fatalf("round %d: %v", round, err)
			}
		}
		for i := 0; i < n; i++ {
			if s := <-stores; s != nil {
				s.Close()
			}
		}
	}
}

// A creator that crashed after creating meta.db but before writing the marker leaves a
// directory the next open must still be able to create a store in.
func TestCreateAfterCrashedCreator(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "store")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	db, err := openMetaDB(dir)
	if err != nil {
		t.Fatal(err)
	}
	db.Close()
	if err := os.WriteFile(filepath.Join(dir, markerFile+".tmp"), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}
	s, err := Open(dir, Options{})
	if err != nil {
		t.Fatalf("open after crashed creator: %v", err)
	}
	s.Close()
	// Anything else still makes the directory "not a store".
	other := t.TempDir()
	if err := os.WriteFile(filepath.Join(other, "notes.txt"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(other, Options{}); KindOf(err) != KindNotAStore {
		t.Fatalf("got %v, want NotAStore", err)
	}
}

// If the marker of a store in use is deleted, a new open gives up after the bounded wait
// instead of waiting forever for the users' shared locks.
func TestCreateWaitIsBounded(t *testing.T) {
	defer func(d time.Duration) { createLockWait = d }(createLockWait)
	createLockWait = 200 * time.Millisecond
	dir := filepath.Join(t.TempDir(), "store")
	s, err := Open(dir, Options{})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if err := os.Remove(filepath.Join(dir, markerFile)); err != nil {
		t.Fatal(err)
	}
	if _, err := Open(dir, Options{}); KindOf(err) != KindStoreLocked {
		t.Fatalf("got %v, want StoreLocked", err)
	}
}
