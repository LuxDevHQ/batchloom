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

func openT(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir, Options{Durability: DurabilityBatch})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustTopic(t *testing.T, s *Store, cfg TopicConfig) {
	t.Helper()
	if _, _, err := s.CreateTopic(cfg, true); err != nil {
		t.Fatalf("CreateTopic: %v", err)
	}
}

func val(i int) []byte { return []byte(fmt.Sprintf("value-%06d", i)) }

func appendN(t *testing.T, s *Store, topic string, partition, n, from int) {
	t.Helper()
	recs := make([]AppendRecord, n)
	for i := range recs {
		recs[i] = AppendRecord{Partition: partition, Record: Record{Value: val(from + i)}}
	}
	if _, err := s.Append(topic, recs); err != nil {
		t.Fatalf("Append: %v", err)
	}
}

func readAll(t *testing.T, s *Store, topic string, partition int) []Record {
	t.Helper()
	var out []Record
	off := int64(0)
	for {
		res, err := s.Poll(topic, partition, off, 37, 1<<20)
		if err != nil {
			t.Fatalf("Poll: %v", err)
		}
		if len(res.Records) == 0 {
			return out
		}
		out = append(out, res.Records...)
		off = res.Records[len(res.Records)-1].Offset + 1
	}
}

func checkSequence(t *testing.T, recs []Record, wantN int) {
	t.Helper()
	if len(recs) != wantN {
		t.Fatalf("got %d records, want %d", len(recs), wantN)
	}
	for i, r := range recs {
		if r.Offset != int64(i) || !bytes.Equal(r.Value, val(i)) {
			t.Fatalf("record %d: offset %d value %q", i, r.Offset, r.Value)
		}
	}
}

func TestRecordRoundTripAndCRC(t *testing.T) {
	r := Record{Offset: 7, Timestamp: 1234, Attributes: AttrValueMsgpack | AttrKeyText,
		Key: []byte("k"), HasKey: true, Headers: []byte{0x80}, Value: []byte("hello")}
	enc := appendEncoded(nil, &r)
	if len(enc) != r.encodedSize() {
		t.Fatalf("encoded %d bytes, size says %d", len(enc), r.encodedSize())
	}
	got, err := decodeBody(enc[4:])
	if err != nil {
		t.Fatal(err)
	}
	if got.Offset != 7 || got.Timestamp != 1234 || got.Attributes != r.Attributes ||
		!got.HasKey || string(got.Key) != "k" || string(got.Value) != "hello" || len(got.Headers) != 1 {
		t.Fatalf("round trip mismatch: %+v", got)
	}
	noKey := appendEncoded(nil, &Record{Value: []byte("x")})
	if got, _ := decodeBody(noKey[4:]); got.HasKey || got.Key != nil {
		t.Fatalf("keyless record decoded with a key: %+v", got)
	}
	emptyKey := appendEncoded(nil, &Record{HasKey: true, Key: []byte{}, Value: []byte("x")})
	if got, _ := decodeBody(emptyKey[4:]); !got.HasKey || len(got.Key) != 0 {
		t.Fatalf("empty key not preserved: %+v", got)
	}
	for i := 4; i < len(enc); i++ {
		bad := append([]byte(nil), enc...)
		bad[i] ^= 0x01
		if _, err := decodeBody(bad[4:]); err == nil {
			t.Fatalf("flipping byte %d was not detected", i)
		}
	}
}

func TestAppendPollAndReopen(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	mustTopic(t, s, TopicConfig{Name: "orders", Partitions: 2})
	appendN(t, s, "orders", 0, 100, 0)
	checkSequence(t, readAll(t, s, "orders", 0), 100)
	if got := readAll(t, s, "orders", 1); len(got) != 0 {
		t.Fatalf("partition 1 has %d records", len(got))
	}
	s.Close()

	s2 := openT(t, dir)
	names, _ := s2.TopicNames()
	if len(names) != 1 || names[0] != "orders" {
		t.Fatalf("topics after reopen: %v", names)
	}
	appendN(t, s2, "orders", 0, 50, 100)
	checkSequence(t, readAll(t, s2, "orders", 0), 150)
	offs, _ := s2.Offsets("orders")
	if offs[0] != (PartitionOffsets{0, 150}) || offs[1] != (PartitionOffsets{0, 0}) {
		t.Fatalf("offsets: %+v", offs)
	}
}

func TestPollLimitsAndPositions(t *testing.T) {
	s := openT(t, t.TempDir())
	mustTopic(t, s, TopicConfig{Name: "t", IndexIntervalBytes: 64})
	appendN(t, s, "t", 0, 500, 0)
	res, err := s.Poll("t", 0, 123, 10, 1<<20)
	if err != nil || len(res.Records) != 10 || res.Records[0].Offset != 123 {
		t.Fatalf("poll from 123: %d records, err %v", len(res.Records), err)
	}
	res, _ = s.Poll("t", 0, 0, 1000, 1)
	if len(res.Records) != 1 {
		t.Fatalf("max_bytes=1 should still return one record, got %d", len(res.Records))
	}
	res, _ = s.Poll("t", 0, 500, 10, 1<<20)
	if len(res.Records) != 0 || res.End != 500 {
		t.Fatalf("poll at end: %+v", res)
	}
}

func TestSegmentRollAndReadAcrossSegments(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	mustTopic(t, s, TopicConfig{Name: "t", SegmentBytes: MinSegmentBytes, IndexIntervalBytes: 100})
	for i := 0; i < 20; i++ {
		appendN(t, s, "t", 0, 10, i*10)
	}
	bases, _ := listSegmentBases(partitionDir(s.Dir(), "t", 0))
	if len(bases) < 5 {
		t.Fatalf("expected several segments, got %v", bases)
	}
	checkSequence(t, readAll(t, s, "t", 0), 200)
	s.Close()
	s2 := openT(t, dir)
	checkSequence(t, readAll(t, s2, "t", 0), 200)
}

func activeLog(t *testing.T, s *Store, topic string) string {
	bases, _ := listSegmentBases(partitionDir(s.Dir(), topic, 0))
	return filepath.Join(partitionDir(s.Dir(), topic, 0), segmentName(bases[len(bases)-1], ".log"))
}

func TestRecoveryTruncatesTornTail(t *testing.T) {
	for name, damage := range map[string]func(path string, size int64) error{
		"partial record": func(p string, size int64) error { return os.Truncate(p, size-5) },
		"garbage appended": func(p string, _ int64) error {
			f, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.Write([]byte{0x30, 0, 0, 0, 1, 2, 3, 4, 5})
			return err
		},
		"flipped byte in last record": func(p string, size int64) error {
			f, err := os.OpenFile(p, os.O_RDWR, 0)
			if err != nil {
				return err
			}
			defer f.Close()
			_, err = f.WriteAt([]byte{0xFF}, size-2)
			return err
		},
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			s := openT(t, dir)
			mustTopic(t, s, TopicConfig{Name: "t", SegmentBytes: 4096})
			appendN(t, s, "t", 0, 60, 0)
			path := activeLog(t, s, "t")
			s.Close()
			st, _ := os.Stat(path)
			if err := damage(path, st.Size()); err != nil {
				t.Fatal(err)
			}
			s2 := openT(t, dir)
			recs := readAll(t, s2, "t", 0)
			want := 60
			if name != "garbage appended" {
				want = 59 // the last record was damaged and is dropped
			}
			checkSequence(t, recs, want)
			appendN(t, s2, "t", 0, 1, want)
			checkSequence(t, readAll(t, s2, "t", 0), want+1)
		})
	}
}

func TestRecoveryRebuildsBadIndex(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	mustTopic(t, s, TopicConfig{Name: "t", SegmentBytes: 2048, IndexIntervalBytes: 64})
	appendN(t, s, "t", 0, 100, 0)
	s.Close()
	pdir := partitionDir(dir, "t", 0)
	bases, _ := listSegmentBases(pdir)
	if err := os.WriteFile(filepath.Join(pdir, segmentName(bases[0], ".idx")), []byte{1, 2, 3}, 0o644); err != nil {
		t.Fatal(err)
	}
	os.Remove(filepath.Join(pdir, segmentName(bases[1], ".idx")))
	s2 := openT(t, dir)
	checkSequence(t, readAll(t, s2, "t", 0), 100)
}

func TestRetentionBySizeAndTime(t *testing.T) {
	s := openT(t, t.TempDir())
	mustTopic(t, s, TopicConfig{Name: "size", SegmentBytes: 1024, RetentionBytes: 3000, RetentionMs: -1})
	appendN(t, s, "size", 0, 200, 0)
	n, err := s.EnforceRetention()
	if err != nil || n == 0 {
		t.Fatalf("size retention removed %d segments, err %v", n, err)
	}
	offs, _ := s.Offsets("size")
	if offs[0].Start == 0 || offs[0].End != 200 {
		t.Fatalf("offsets after size retention: %+v", offs[0])
	}
	res, _ := s.Poll("size", 0, 0, 1, 1<<20)
	if res.Records[0].Offset != offs[0].Start {
		t.Fatalf("poll from 0 should start at %d, got %d", offs[0].Start, res.Records[0].Offset)
	}

	mustTopic(t, s, TopicConfig{Name: "time", SegmentBytes: 1024, RetentionMs: 60_000})
	old := time.Now().Add(-time.Hour).UnixMilli()
	recs := make([]AppendRecord, 100)
	for i := range recs {
		recs[i] = AppendRecord{Partition: 0, Record: Record{Timestamp: old, Value: val(i)}}
	}
	if _, err := s.Append("time", recs); err != nil {
		t.Fatal(err)
	}
	appendN(t, s, "time", 0, 1, 100) // fresh record keeps the active segment
	s.EnforceRetention()
	offs, _ = s.Offsets("time")
	bases, _ := listSegmentBases(partitionDir(s.Dir(), "time", 0))
	if len(bases) != 1 || offs[0].End != 101 {
		t.Fatalf("time retention left segments %v, offsets %+v", bases, offs[0])
	}
}

func TestKeyedAndRoundRobinPartitioning(t *testing.T) {
	s := openT(t, t.TempDir())
	mustTopic(t, s, TopicConfig{Name: "t", Partitions: 4})
	var recs []AppendRecord
	for i := 0; i < 40; i++ {
		recs = append(recs, AppendRecord{Partition: -1, Record: Record{HasKey: true, Key: []byte("user-7"), Value: val(i)}})
	}
	out, err := s.Append("t", recs)
	if err != nil {
		t.Fatal(err)
	}
	want := PartitionForKey([]byte("user-7"), 4)
	for _, a := range out {
		if a.Partition != want {
			t.Fatalf("keyed record went to %d, want %d", a.Partition, want)
		}
	}
	recs = recs[:0]
	for i := 0; i < 8; i++ {
		recs = append(recs, AppendRecord{Partition: -1, Record: Record{Value: val(i)}})
	}
	out, _ = s.Append("t", recs)
	counts := map[int]int{}
	for _, a := range out {
		counts[a.Partition]++
	}
	if len(counts) != 4 {
		t.Fatalf("keyless records not spread over partitions: %v", counts)
	}
	// Stable hash: pinned so an accidental change to the partitioner fails loudly.
	if got := PartitionForKey([]byte("hello"), 16); got != 11 {
		t.Fatalf("PartitionForKey(hello, 16) = %d; the key-to-partition mapping changed", got)
	}
}

func TestConcurrentAppendsGetUniqueContiguousOffsets(t *testing.T) {
	s := openT(t, t.TempDir())
	mustTopic(t, s, TopicConfig{Name: "t", SegmentBytes: 8192})
	const workers, each = 8, 50
	var wg sync.WaitGroup
	var mu sync.Mutex
	var offsets []int64
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < each; i++ {
				out, err := s.Append("t", []AppendRecord{{Partition: 0, Record: Record{Value: []byte("x")}}})
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				offsets = append(offsets, out[0].Offset)
				mu.Unlock()
			}
		}()
		wg.Add(1)
		go func() { // concurrent readers must never see a torn record
			defer wg.Done()
			for i := 0; i < each; i++ {
				if _, err := s.Poll("t", 0, 0, 1000, 1<<20); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	for i, o := range offsets {
		if o != int64(i) {
			t.Fatalf("offset %d at position %d: offsets are not unique and contiguous", o, i)
		}
	}
}

func TestOpenErrors(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	if _, err := Open(dir, Options{}); KindOf(err) != KindStoreLocked {
		t.Fatalf("second open: %v, want StoreLocked", err)
	}
	s.Close()
	if _, err := s.TopicNames(); KindOf(err) != KindStoreClosed {
		t.Fatalf("use after close: %v", err)
	}

	notStore := t.TempDir()
	os.WriteFile(filepath.Join(notStore, "notes.txt"), []byte("hi"), 0o644)
	if _, err := Open(notStore, Options{}); KindOf(err) != KindNotAStore {
		t.Fatalf("non-empty dir: %v, want NotAStore", err)
	}

	newer := t.TempDir()
	os.WriteFile(filepath.Join(newer, markerFile), []byte("tidestream-store\nformat=99\n"), 0o644)
	if _, err := Open(newer, Options{}); KindOf(err) != KindIncompatibleStore {
		t.Fatalf("newer format: %v, want IncompatibleStore", err)
	}
}

func TestTopicValidation(t *testing.T) {
	s := openT(t, t.TempDir())
	for _, cfg := range []TopicConfig{
		{Name: ""}, {Name: "a/b"}, {Name: ".."}, {Name: "ok", Partitions: -1},
		{Name: "ok", Partitions: MaxPartitions + 1}, {Name: "ok", SegmentBytes: 10},
		{Name: "ok", RetentionMs: -5},
	} {
		if _, _, err := s.CreateTopic(cfg, false); KindOf(err) != KindInvalidArgument {
			t.Errorf("CreateTopic(%+v) = %v, want InvalidArgument", cfg, err)
		}
	}
	mustTopic(t, s, TopicConfig{Name: "ok", Partitions: 3})
	if _, _, err := s.CreateTopic(TopicConfig{Name: "ok"}, false); KindOf(err) != KindTopicExists {
		t.Fatalf("duplicate: %v", err)
	}
	if _, _, err := s.CreateTopic(TopicConfig{Name: "ok", Partitions: 5}, true); KindOf(err) != KindInvalidArgument {
		t.Fatalf("partition change: %v", err)
	}
	if _, created, err := s.CreateTopic(TopicConfig{Name: "ok"}, true); err != nil || created {
		t.Fatalf("get-or-create existing: created=%v err=%v", created, err)
	}
	if _, err := s.Append("missing", nil); KindOf(err) != KindTopicNotFound {
		t.Fatalf("missing topic: %v", err)
	}
	if _, err := s.Append("ok", []AppendRecord{{Partition: 3}}); KindOf(err) != KindInvalidArgument {
		t.Fatalf("bad partition: %v", err)
	}
	if _, err := s.Poll("ok", 0, -1, 1, 1); KindOf(err) != KindInvalidArgument {
		t.Fatalf("negative offset: %v", err)
	}
}
