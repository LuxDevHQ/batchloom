package store

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
)

// Durability controls when appended records are forced to stable storage (D7).
type Durability int

const (
	// DurabilityBatch fsyncs after every append batch: an acknowledged record
	// survives a crash or power loss.
	DurabilityBatch Durability = iota
	// DurabilityOS leaves flushing to the operating system: an acknowledged record
	// survives a process crash, but not necessarily a power loss.
	DurabilityOS
)

// partition is one append-only log made of segments. The last segment is active.
//
// Appends hold mu exclusively; reads hold it shared, so a read never sees a
// half-written record and a segment is never deleted under a reader.
type partition struct {
	mu   sync.RWMutex
	dir  string
	id   int
	cfg  *TopicConfig
	dur  Durability
	segs []*segment
}

func openPartition(dir string, id int, cfg *TopicConfig, dur Durability) (*partition, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	p := &partition{dir: dir, id: id, cfg: cfg, dur: dur}
	bases, err := listSegmentBases(dir)
	if err != nil {
		return nil, err
	}
	for i, base := range bases {
		active := i == len(bases)-1
		s, err := openSegment(dir, base, cfg.IndexIntervalBytes, active)
		if err != nil {
			p.close()
			return nil, fmt.Errorf("open segment %d of %s: %w", base, dir, err)
		}
		p.segs = append(p.segs, s)
	}
	if len(p.segs) == 0 {
		s, err := createSegment(dir, 0, cfg.IndexIntervalBytes)
		if err != nil {
			return nil, err
		}
		p.segs = append(p.segs, s)
		if err := syncDir(dir); err != nil {
			p.close()
			return nil, err
		}
	}
	// A closed segment truncated by recovery leaves an offset gap before the next
	// segment. Readers skip gaps, so this is safe, but it is noted for operators.
	return p, nil
}

func listSegmentBases(dir string) ([]int64, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var bases []int64
	for _, e := range entries {
		name := e.Name()
		if !strings.HasSuffix(name, ".log") {
			continue
		}
		base, err := strconv.ParseInt(strings.TrimSuffix(name, ".log"), 10, 64)
		if err != nil || base < 0 {
			continue
		}
		bases = append(bases, base)
	}
	sort.Slice(bases, func(i, j int) bool { return bases[i] < bases[j] })
	return bases, nil
}

func (p *partition) active() *segment { return p.segs[len(p.segs)-1] }

// startOffset is the first offset still in the log; endOffset is the next offset
// to be assigned. The partition holds endOffset-startOffset records (fewer if
// recovery left gaps).
func (p *partition) offsets() (start, end int64) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.startLocked(), p.active().next
}

func (p *partition) startLocked() int64 {
	for _, s := range p.segs {
		if s.size > 0 {
			return s.base
		}
	}
	return p.active().next
}

// appendBatch appends records in order and returns the offset of each.
// Each record's Timestamp must already be set.
func (p *partition) appendBatch(recs []*Record, nowMs int64) ([]int64, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	offsets := make([]int64, len(recs))
	var buf, ixBuf []byte
	flush := func(s *segment) error {
		if len(buf) == 0 {
			return nil
		}
		if _, err := s.log.WriteAt(buf, s.size); err != nil {
			// Drop whatever part of the write landed; the in-memory state was not advanced.
			_ = s.log.Truncate(s.size)
			return err
		}
		if len(ixBuf) > 0 {
			st, err := s.idx.Stat()
			if err == nil {
				_, err = s.idx.WriteAt(ixBuf, st.Size())
			}
			if err != nil {
				return err
			}
		}
		buf, ixBuf = buf[:0], ixBuf[:0]
		return nil
	}

	s := p.active()
	// Pending state for the current segment; committed to s only after the write succeeds.
	pendSize, pendNext, pendMin, pendMax := s.size, s.next, s.minTs, s.maxTs
	pendIndex, pendSince := len(s.index), s.sinceIx
	commit := func() {
		s.size, s.next, s.minTs, s.maxTs = pendSize, pendNext, pendMin, pendMax
	}
	rollback := func() {
		s.index, s.sinceIx = s.index[:pendIndex], pendSince
	}

	for i, r := range recs {
		size := int64(r.encodedSize())
		if size > MaxRecordSize {
			rollback()
			return nil, newErr(KindInvalidArgument, "record of %d bytes exceeds the %d byte limit", size, MaxRecordSize)
		}
		if p.shouldRoll(pendSize, pendMin, size, nowMs) {
			if err := flush(s); err != nil {
				rollback()
				return nil, err
			}
			commit()
			ns, err := p.roll(s)
			if err != nil {
				return nil, err
			}
			s = ns
			pendSize, pendNext, pendMin, pendMax = s.size, s.next, s.minTs, s.maxTs
			pendIndex, pendSince = len(s.index), s.sinceIx
		}
		r.Offset = pendNext
		if ix := s.maybeIndex(r.Offset, pendSize, size); ix != nil {
			ixBuf = append(ixBuf, ix...)
		}
		buf = appendEncoded(buf, r)
		if pendSize == 0 {
			pendMin = r.Timestamp
		}
		if r.Timestamp > pendMax {
			pendMax = r.Timestamp
		}
		pendSize += size
		pendNext++
		offsets[i] = r.Offset
	}
	if err := flush(s); err != nil {
		rollback()
		return nil, err
	}
	commit()
	if p.dur == DurabilityBatch {
		if err := syncFile(s.log); err != nil {
			return nil, err
		}
	}
	return offsets, nil
}

func (p *partition) shouldRoll(curSize, curMinTs, recSize, nowMs int64) bool {
	if curSize == 0 {
		return false
	}
	if curSize+recSize > p.cfg.SegmentBytes {
		return true
	}
	return p.cfg.SegmentMs > 0 && nowMs-curMinTs >= p.cfg.SegmentMs
}

// roll seals the active segment and starts a new one at its next offset.
func (p *partition) roll(old *segment) (*segment, error) {
	if err := errors.Join(syncFile(old.log), syncFile(old.idx)); err != nil {
		return nil, err
	}
	ns, err := createSegment(p.dir, old.next, p.cfg.IndexIntervalBytes)
	if err != nil {
		return nil, err
	}
	if err := syncDir(p.dir); err != nil {
		_ = ns.remove()
		return nil, err
	}
	p.segs = append(p.segs, ns)
	return ns, nil
}

// readResult is what one poll of a partition returns.
type readResult struct {
	Start   int64
	End     int64
	Records []Record
}

// read returns up to maxRecords records starting at offset (or at the first
// retained offset, if offset has been removed by retention). It stops once
// maxBytes of record data have been collected, but always returns at least one
// record when one is available.
func (p *partition) read(offset int64, maxRecords int, maxBytes int64) (readResult, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	res := readResult{Start: p.startLocked(), End: p.active().next}
	if offset < res.Start {
		offset = res.Start
	}
	if offset >= res.End || maxRecords <= 0 {
		return res, nil
	}
	i := sort.Search(len(p.segs), func(i int) bool { return p.segs[i].base > offset }) - 1
	if i < 0 {
		i = 0
	}
	var total int64
	for ; i < len(p.segs); i++ {
		s := p.segs[i]
		if s.size == 0 || offset >= s.next {
			continue
		}
		pos, _ := s.positionFor(offset)
		r := newSegmentReader(s.log, s.size)
		for pos < s.size {
			rec, n, err := r.readAt(pos)
			if err != nil {
				return res, fmt.Errorf("read %s at position %d: %w", s.logPath(), pos, err)
			}
			pos += n
			if rec.Offset < offset {
				continue
			}
			if len(res.Records) > 0 && total+n > maxBytes {
				return res, nil
			}
			res.Records = append(res.Records, rec)
			total += n
			if len(res.Records) >= maxRecords {
				return res, nil
			}
		}
		offset = s.next
	}
	return res, nil
}

// enforceRetention deletes sealed segments that are past the time or size limit.
// The active segment is never deleted. It returns the number of segments removed.
func (p *partition) enforceRetention(nowMs int64) (int, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	var total int64
	for _, s := range p.segs {
		total += s.size
	}
	removed := 0
	for len(p.segs) > 1 {
		s := p.segs[0]
		expired := p.cfg.RetentionMs > 0 && s.size > 0 && s.maxTs < nowMs-p.cfg.RetentionMs
		oversize := p.cfg.RetentionBytes > 0 && total > p.cfg.RetentionBytes
		empty := s.size == 0
		if !expired && !oversize && !empty {
			break
		}
		if err := s.remove(); err != nil && !errors.Is(err, os.ErrNotExist) {
			return removed, err
		}
		total -= s.size
		p.segs = p.segs[1:]
		removed++
	}
	if removed > 0 {
		if err := syncDir(p.dir); err != nil {
			return removed, err
		}
	}
	return removed, nil
}

func (p *partition) close() error {
	p.mu.Lock()
	defer p.mu.Unlock()
	var errs []error
	for _, s := range p.segs {
		if p.dur == DurabilityBatch {
			errs = append(errs, syncFile(s.log))
		}
		errs = append(errs, s.close())
	}
	p.segs = nil
	return errors.Join(errs...)
}

func partitionDir(storeDir, topic string, id int) string {
	return filepath.Join(storeDir, "topics", topic, strconv.Itoa(id))
}
