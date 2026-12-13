package store

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
)

// A segment is one <base_offset>.log file and its sparse <base_offset>.idx index.
//
// Index entries are 8 bytes: u32 (offset - base) and u32 file position of the record
// with that offset. An entry is added whenever at least index_interval_bytes have
// been written since the previous one; the first record always gets an entry.
type segment struct {
	dir  string
	base int64

	log *os.File
	idx *os.File

	size    int64 // bytes of valid records in the log file
	next    int64 // offset the next appended record would get
	minTs   int64 // timestamp of the first record (0 if empty); drives time-based rolls
	maxTs   int64 // largest record timestamp (0 if empty); drives time-based retention
	index   []indexEntry
	sinceIx int64 // bytes written since the last index entry

	indexInterval int64
}

type indexEntry struct {
	rel uint32
	pos uint32
}

const indexEntrySize = 8

func segmentName(base int64, ext string) string {
	return fmt.Sprintf("%020d%s", base, ext)
}

func (s *segment) logPath() string { return filepath.Join(s.dir, segmentName(s.base, ".log")) }
func (s *segment) idxPath() string { return filepath.Join(s.dir, segmentName(s.base, ".idx")) }

// createSegment makes a new empty segment starting at base.
func createSegment(dir string, base, indexInterval int64) (*segment, error) {
	s := &segment{dir: dir, base: base, next: base, indexInterval: indexInterval}
	var err error
	if s.log, err = openDataFile(s.logPath(), os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644); err != nil {
		return nil, err
	}
	if s.idx, err = openDataFile(s.idxPath(), os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o644); err != nil {
		s.log.Close()
		return nil, err
	}
	return s, nil
}

// openSegment opens an existing segment and recovers it.
//
// fullScan re-reads and verifies the whole log and rebuilds the index; it is used
// for the active (last) segment, the only one a crash can leave torn. Otherwise the
// index is trusted and only the records after its last entry are verified.
//
// mutate allows recovery to change files: truncate a torn tail and rewrite the
// index. Only a caller holding the partition's file lock may pass it; others build
// their view in memory and leave the files to the lock holder.
func openSegment(dir string, base, indexInterval int64, fullScan, mutate bool) (*segment, error) {
	s := &segment{dir: dir, base: base, next: base, indexInterval: indexInterval}
	var err error
	if s.log, err = openDataFile(s.logPath(), os.O_RDWR, 0o644); err != nil {
		return nil, err
	}
	if s.idx, err = openDataFile(s.idxPath(), os.O_RDWR|os.O_CREATE, 0o644); err != nil {
		s.log.Close()
		return nil, err
	}
	if err := s.recover(fullScan, mutate); err != nil {
		s.close()
		return nil, err
	}
	return s, nil
}

func (s *segment) recover(fullScan, mutate bool) error {
	st, err := s.log.Stat()
	if err != nil {
		return err
	}
	fileSize := st.Size()

	var startPos int64
	startOffset := s.base
	rebuild := fullScan
	if !rebuild {
		entries, ok := s.loadIndex(fileSize)
		if ok && len(entries) > 0 {
			s.index = entries
			last := entries[len(entries)-1]
			startPos = int64(last.pos)
			startOffset = s.base + int64(last.rel)
		} else {
			rebuild = true
		}
	}
	if rebuild {
		s.index = nil
	}

	// Scan forward from startPos, verifying each record.
	r := newSegmentReader(s.log, fileSize)
	pos := startPos
	expect := startOffset
	first := rebuild || startPos == 0
	for {
		rec, n, err := r.readAt(pos)
		if err != nil {
			break // EOF or a torn/corrupt record: everything from pos on is dropped
		}
		if rec.Offset != expect {
			break
		}
		if first {
			s.minTs = rec.Timestamp
			first = false
		}
		if rec.Timestamp > s.maxTs {
			s.maxTs = rec.Timestamp
		}
		if rebuild {
			s.maybeIndex(rec.Offset, pos, n)
		}
		pos += n
		expect++
	}
	s.size = pos
	s.next = expect

	if pos < fileSize && mutate {
		if err := s.log.Truncate(pos); err != nil {
			return fmt.Errorf("truncate torn tail of %s: %w", s.logPath(), err)
		}
		if err := syncFile(s.log); err != nil {
			return err
		}
	}
	if rebuild && mutate {
		if err := s.writeIndex(); err != nil {
			return err
		}
	} else if !rebuild && s.size > 0 && s.minTs == 0 {
		// The index was trusted, so the first record was not scanned; read it for minTs.
		if rec, _, err := r.readAt(0); err == nil {
			s.minTs = rec.Timestamp
		}
	}
	// When the index was trusted, maxTs only covers the tail; earlier records in a
	// closed segment can only matter if timestamps went backwards, which retention
	// tolerates (it errs on the side of keeping data).
	return nil
}

// catchUp extends the in-memory view with records another process appended
// since this one last looked. It returns true if anything was added. Bytes after
// the last complete record are left alone unless truncateTorn is set: they may be
// a write still in progress, which only the holder of the partition lock can rule
// out. Index entries are built in memory only; the writer maintains the .idx file.
func (s *segment) catchUp(truncateTorn bool) (bool, error) {
	st, err := s.log.Stat()
	if err != nil {
		return false, err
	}
	fileSize := st.Size()
	if fileSize <= s.size {
		return false, nil
	}
	r := newSegmentReader(s.log, fileSize)
	pos, expect := s.size, s.next
	for {
		rec, n, err := r.readAt(pos)
		if err != nil || rec.Offset != expect {
			break
		}
		if pos == 0 {
			s.minTs = rec.Timestamp
		}
		if rec.Timestamp > s.maxTs {
			s.maxTs = rec.Timestamp
		}
		s.maybeIndex(rec.Offset, pos, n)
		pos += n
		expect++
	}
	grew := pos > s.size
	s.size, s.next = pos, expect
	if pos < fileSize && truncateTorn {
		if err := s.log.Truncate(pos); err != nil {
			return grew, fmt.Errorf("truncate torn tail of %s: %w", s.logPath(), err)
		}
		if err := syncFile(s.log); err != nil {
			return grew, err
		}
	}
	return grew, nil
}

// loadIndex reads the .idx file and keeps only entries that are consistent.
func (s *segment) loadIndex(fileSize int64) ([]indexEntry, bool) {
	data, err := io.ReadAll(io.NewSectionReader(s.idx, 0, 1<<40))
	if err != nil || len(data)%indexEntrySize != 0 {
		return nil, false
	}
	entries := make([]indexEntry, 0, len(data)/indexEntrySize)
	for i := 0; i < len(data); i += indexEntrySize {
		e := indexEntry{
			rel: binary.LittleEndian.Uint32(data[i:]),
			pos: binary.LittleEndian.Uint32(data[i+4:]),
		}
		if int64(e.pos) >= fileSize {
			break
		}
		if n := len(entries); n > 0 && (e.rel <= entries[n-1].rel || e.pos <= entries[n-1].pos) {
			return nil, false
		}
		entries = append(entries, e)
	}
	if len(entries) == 0 || entries[0].pos != 0 || entries[0].rel != 0 {
		return nil, false
	}
	return entries, true
}

func (s *segment) writeIndex() error {
	buf := make([]byte, 0, len(s.index)*indexEntrySize)
	for _, e := range s.index {
		buf = binary.LittleEndian.AppendUint32(buf, e.rel)
		buf = binary.LittleEndian.AppendUint32(buf, e.pos)
	}
	if err := s.idx.Truncate(0); err != nil {
		return err
	}
	if _, err := s.idx.WriteAt(buf, 0); err != nil {
		return err
	}
	return syncFile(s.idx)
}

// maybeIndex records an index entry for the record at pos if one is due, and
// returns the entry's encoded bytes (to append to .idx), or nil.
func (s *segment) maybeIndex(offset, pos, n int64) []byte {
	due := len(s.index) == 0 || s.sinceIx >= s.indexInterval
	if !due {
		s.sinceIx += n
		return nil
	}
	s.sinceIx = n
	e := indexEntry{rel: uint32(offset - s.base), pos: uint32(pos)}
	s.index = append(s.index, e)
	var b [indexEntrySize]byte
	binary.LittleEndian.PutUint32(b[0:], e.rel)
	binary.LittleEndian.PutUint32(b[4:], e.pos)
	return b[:]
}

// positionFor returns the file position from which to scan for offset.
func (s *segment) positionFor(offset int64) (int64, int64) {
	rel := offset - s.base
	i := sort.Search(len(s.index), func(i int) bool { return int64(s.index[i].rel) > rel })
	if i == 0 {
		return 0, s.base
	}
	e := s.index[i-1]
	return int64(e.pos), s.base + int64(e.rel)
}

func (s *segment) close() error {
	return errors.Join(s.log.Close(), s.idx.Close())
}

func (s *segment) remove() error {
	_ = s.close()
	return errors.Join(os.Remove(s.logPath()), os.Remove(s.idxPath()))
}

// segmentReader reads records from a log file with positional reads, never past limit.
type segmentReader struct {
	f     *os.File
	limit int64
	hdr   [lengthFieldSize]byte
}

func newSegmentReader(f *os.File, limit int64) *segmentReader {
	return &segmentReader{f: f, limit: limit}
}

var errEnd = errors.New("end of segment")

// readAt decodes the record at pos. It returns the record (whose slices are owned by
// the caller) and the record's total encoded size.
func (r *segmentReader) readAt(pos int64) (Record, int64, error) {
	if pos+lengthFieldSize > r.limit {
		return Record{}, 0, errEnd
	}
	if _, err := r.f.ReadAt(r.hdr[:], pos); err != nil {
		return Record{}, 0, err
	}
	bodyLen := int64(binary.LittleEndian.Uint32(r.hdr[:]))
	if bodyLen < fixedBodySize || bodyLen > MaxRecordSize || pos+lengthFieldSize+bodyLen > r.limit {
		return Record{}, 0, errCorrupt
	}
	body := make([]byte, bodyLen)
	if _, err := r.f.ReadAt(body, pos+lengthFieldSize); err != nil {
		return Record{}, 0, err
	}
	rec, err := decodeBody(body)
	if err != nil {
		return Record{}, 0, err
	}
	return rec, lengthFieldSize + bodyLen, nil
}
