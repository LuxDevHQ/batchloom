package store

import (
	"bytes"
	"fmt"
	"sort"
	"sync"
	"testing"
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
