package store

import (
	"bufio"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	_ "modernc.org/sqlite" // registers the "sqlite" database/sql driver (D5)
)

// FormatVersion is the on-disk format this build writes (D6).
const FormatVersion = 1

const (
	markerFile = "TIDESTREAM"
	lockName   = "LOCK"
	metaName   = "meta.db"
	markerHead = "tidestream-store"
)

var errLocked = errors.New("locked")

// Options configure Open.
type Options struct {
	Durability Durability
}

// Store is an open Tidestream store directory. It is safe for concurrent use.
type Store struct {
	dir  string
	opts Options
	lock *os.File
	meta *sql.DB

	mu     sync.RWMutex
	topics map[string]*Topic
	closed bool
}

// Topic is a named set of partitions.
type Topic struct {
	Config     TopicConfig
	CreatedAt  int64
	partitions []*partition
	rr         atomic.Uint64 // round-robin counter for keyless records
}

// Open opens the store at dir, creating it if dir does not exist or is empty.
// Only one Store may have a directory open at a time (until M3 adds shared mode).
func Open(dir string, opts Options) (*Store, error) {
	abs, err := filepath.Abs(dir)
	if err != nil {
		return nil, err
	}
	if err := prepareDir(abs); err != nil {
		return nil, err
	}
	lock, err := os.OpenFile(filepath.Join(abs, lockName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := lockFile(lock); err != nil {
		lock.Close()
		if errors.Is(err, errLocked) {
			return nil, newErr(KindStoreLocked, "store %s is already open in another process or handle", abs)
		}
		return nil, fmt.Errorf("lock %s: %w", abs, err)
	}
	s := &Store{dir: abs, opts: opts, lock: lock, topics: map[string]*Topic{}}
	if err := s.openMeta(); err != nil {
		s.release()
		return nil, err
	}
	if err := s.loadTopics(); err != nil {
		s.Close()
		return nil, err
	}
	if _, err := s.EnforceRetention(); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

// prepareDir creates a new store or checks the format marker of an existing one.
func prepareDir(dir string) error {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	marker := filepath.Join(dir, markerFile)
	data, err := os.ReadFile(marker)
	if errors.Is(err, os.ErrNotExist) {
		entries, err := os.ReadDir(dir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if e.Name() != lockName && !strings.HasPrefix(e.Name(), ".") {
				return newErr(KindNotAStore,
					"%s is not empty and is not a Tidestream store (no %s file); refusing to use it", dir, markerFile)
			}
		}
		content := fmt.Sprintf("%s\nformat=%d\ncreated_at=%s\n", markerHead, FormatVersion,
			time.Now().UTC().Format(time.RFC3339))
		tmp := marker + ".tmp"
		if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
			return err
		}
		if f, err := os.Open(tmp); err == nil {
			_ = syncFile(f)
			f.Close()
		}
		if err := os.Rename(tmp, marker); err != nil {
			return err
		}
		return syncDir(dir)
	}
	if err != nil {
		return err
	}
	version, err := parseMarker(data)
	if err != nil {
		return newErr(KindNotAStore, "%s: %v", marker, err)
	}
	if version > FormatVersion {
		return newErr(KindIncompatibleStore,
			"store %s uses format version %d; this Tidestream build reads up to version %d. Upgrade Tidestream.",
			dir, version, FormatVersion)
	}
	return nil
}

func parseMarker(data []byte) (int, error) {
	sc := bufio.NewScanner(strings.NewReader(string(data)))
	if !sc.Scan() || sc.Text() != markerHead {
		return 0, errors.New("unrecognized marker file")
	}
	for sc.Scan() {
		if v, ok := strings.CutPrefix(sc.Text(), "format="); ok {
			return strconv.Atoi(v)
		}
	}
	return 0, errors.New("marker file has no format line")
}

const metaSchemaVersion = 1

func (s *Store) openMeta() error {
	dsn := "file:" + filepath.ToSlash(filepath.Join(s.dir, metaName)) +
		"?_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=busy_timeout(10000)&_pragma=foreign_keys(1)"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	db.SetMaxOpenConns(1)
	s.meta = db
	var v int
	if err := db.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		return fmt.Errorf("open %s: %w", metaName, err)
	}
	if v > metaSchemaVersion {
		return newErr(KindIncompatibleStore, "%s has schema version %d; this build knows up to %d", metaName, v, metaSchemaVersion)
	}
	if v == 0 {
		_, err := db.Exec(`
			CREATE TABLE IF NOT EXISTS topics (
				name       TEXT PRIMARY KEY,
				config     TEXT NOT NULL,
				created_at INTEGER NOT NULL
			);
			PRAGMA user_version = 1;`)
		if err != nil {
			return fmt.Errorf("initialize %s: %w", metaName, err)
		}
	}
	return nil
}

func (s *Store) loadTopics() error {
	rows, err := s.meta.Query("SELECT config, created_at FROM topics ORDER BY name")
	if err != nil {
		return err
	}
	type row struct {
		cfg     TopicConfig
		created int64
	}
	var all []row
	for rows.Next() {
		var raw string
		var r row
		if err := rows.Scan(&raw, &r.created); err != nil {
			rows.Close()
			return err
		}
		if err := json.Unmarshal([]byte(raw), &r.cfg); err != nil {
			rows.Close()
			return newErr(KindCorruptStore, "topic config %q: %v", raw, err)
		}
		all = append(all, r)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return err
	}
	for _, r := range all {
		t, err := s.openTopic(r.cfg, r.created)
		if err != nil {
			return err
		}
		s.topics[r.cfg.Name] = t
	}
	return nil
}

func (s *Store) openTopic(cfg TopicConfig, created int64) (*Topic, error) {
	t := &Topic{Config: cfg, CreatedAt: created}
	for i := 0; i < cfg.Partitions; i++ {
		p, err := openPartition(partitionDir(s.dir, cfg.Name, i), i, &t.Config, s.opts.Durability)
		if err != nil {
			for _, q := range t.partitions {
				q.close()
			}
			return nil, fmt.Errorf("topic %s partition %d: %w", cfg.Name, i, err)
		}
		t.partitions = append(t.partitions, p)
	}
	return t, nil
}

func (s *Store) checkOpen() error {
	if s.closed {
		return newErr(KindStoreClosed, "store %s is closed", s.dir)
	}
	return nil
}

// CreateTopic creates a topic. If it exists and ifNotExists is set, the existing
// topic is returned when its partition count matches the request (or the request
// leaves partitions at 0); otherwise KindTopicExists is returned.
func (s *Store) CreateTopic(cfg TopicConfig, ifNotExists bool) (*Topic, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpen(); err != nil {
		return nil, false, err
	}
	if t, ok := s.topics[cfg.Name]; ok {
		if !ifNotExists {
			return nil, false, newErr(KindTopicExists, "topic %q already exists", cfg.Name)
		}
		if cfg.Partitions != 0 && cfg.Partitions != t.Config.Partitions {
			return nil, false, newErr(KindInvalidArgument,
				"topic %q exists with %d partitions; changing the partition count is not supported",
				cfg.Name, t.Config.Partitions)
		}
		return t, false, nil
	}
	full, err := cfg.withDefaults()
	if err != nil {
		return nil, false, err
	}
	raw, _ := json.Marshal(full)
	created := time.Now().UnixMilli()
	// Metadata first: if the process dies before the directories exist, the next
	// open creates them (openPartition uses MkdirAll).
	if _, err := s.meta.Exec("INSERT INTO topics(name, config, created_at) VALUES (?, ?, ?)",
		full.Name, string(raw), created); err != nil {
		return nil, false, fmt.Errorf("record topic %s: %w", full.Name, err)
	}
	t, err := s.openTopic(full, created)
	if err != nil {
		return nil, false, err
	}
	if err := syncDir(filepath.Join(s.dir, "topics")); err != nil {
		return nil, false, err
	}
	s.topics[full.Name] = t
	return t, true, nil
}

// Topic returns the named topic.
func (s *Store) Topic(name string) (*Topic, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	t, ok := s.topics[name]
	if !ok {
		return nil, newErr(KindTopicNotFound, "topic %q does not exist", name)
	}
	return t, nil
}

// TopicNames lists topics in name order.
func (s *Store) TopicNames() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(s.topics))
	for n := range s.topics {
		names = append(names, n)
	}
	sort.Strings(names)
	return names, nil
}

// AppendRecord is one record to append; Partition -1 lets the store choose.
type AppendRecord struct {
	Partition int
	Record
}

// Appended reports where a record was written.
type Appended struct {
	Partition int
	Offset    int64
	Timestamp int64
}

// Append writes records to a topic. Records for the same partition keep their
// relative order. Each partition's share of the batch is written and synced as
// one unit; if a later partition fails, earlier partitions' records stay written.
func (s *Store) Append(topic string, recs []AppendRecord) ([]Appended, error) {
	t, err := s.Topic(topic)
	if err != nil {
		return nil, err
	}
	s.mu.RLock() // keeps Close from running mid-append
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	now := time.Now().UnixMilli()
	n := len(t.partitions)
	out := make([]Appended, len(recs))
	groups := make(map[int][]int) // partition -> indexes into recs
	var order []int
	for i := range recs {
		r := &recs[i]
		p := r.Partition
		switch {
		case p == -1 && r.HasKey:
			p = PartitionForKey(r.Key, n)
		case p == -1:
			p = int(t.rr.Add(1)-1) % n
		case p < 0 || p >= n:
			return nil, newErr(KindInvalidArgument, "partition %d out of range for topic %q with %d partitions", p, topic, n)
		}
		if r.Timestamp <= 0 {
			r.Timestamp = now
		}
		if _, seen := groups[p]; !seen {
			order = append(order, p)
		}
		groups[p] = append(groups[p], i)
	}
	for _, p := range order {
		idx := groups[p]
		batch := make([]*Record, len(idx))
		for j, i := range idx {
			batch[j] = &recs[i].Record
		}
		offsets, err := t.partitions[p].appendBatch(batch, now)
		if err != nil {
			return nil, err
		}
		for j, i := range idx {
			out[i] = Appended{Partition: p, Offset: offsets[j], Timestamp: recs[i].Timestamp}
		}
	}
	return out, nil
}

// PartitionForKey maps a key to a partition with 32-bit FNV-1a. This mapping is
// part of the storage contract: changing it would move keys between partitions.
func PartitionForKey(key []byte, partitions int) int {
	h := fnv.New32a()
	h.Write(key)
	return int(h.Sum32() % uint32(partitions))
}

// PollResult is the answer to Poll.
type PollResult struct {
	Start   int64
	End     int64
	Records []Record
}

// Poll reads records from one partition.
func (s *Store) Poll(topic string, partition int, offset int64, maxRecords int, maxBytes int64) (PollResult, error) {
	t, err := s.Topic(topic)
	if err != nil {
		return PollResult{}, err
	}
	if partition < 0 || partition >= len(t.partitions) {
		return PollResult{}, newErr(KindInvalidArgument,
			"partition %d out of range for topic %q with %d partitions", partition, topic, len(t.partitions))
	}
	if offset < 0 {
		return PollResult{}, newErr(KindInvalidArgument, "offset must be >= 0, got %d", offset)
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return PollResult{}, err
	}
	r, err := t.partitions[partition].read(offset, maxRecords, maxBytes)
	return PollResult(r), err
}

// PartitionOffsets is the retained offset range of one partition.
type PartitionOffsets struct {
	Start int64
	End   int64
}

// Offsets returns the start and end offset of every partition of a topic.
func (s *Store) Offsets(topic string) ([]PartitionOffsets, error) {
	t, err := s.Topic(topic)
	if err != nil {
		return nil, err
	}
	out := make([]PartitionOffsets, len(t.partitions))
	for i, p := range t.partitions {
		out[i].Start, out[i].End = p.offsets()
	}
	return out, nil
}

// EnforceRetention applies every topic's retention limits now.
func (s *Store) EnforceRetention() (int, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return 0, err
	}
	now := time.Now().UnixMilli()
	total := 0
	var errs []error
	for _, t := range s.topics {
		for _, p := range t.partitions {
			n, err := p.enforceRetention(now)
			total += n
			errs = append(errs, err)
		}
	}
	return total, errors.Join(errs...)
}

// Dir is the absolute path of the store.
func (s *Store) Dir() string { return s.dir }

// Close flushes and closes everything and releases the lock. It is idempotent.
func (s *Store) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	var errs []error
	for _, t := range s.topics {
		for _, p := range t.partitions {
			errs = append(errs, p.close())
		}
	}
	errs = append(errs, s.release())
	return errors.Join(errs...)
}

func (s *Store) release() error {
	var errs []error
	if s.meta != nil {
		errs = append(errs, s.meta.Close())
	}
	errs = append(errs, unlockFile(s.lock), s.lock.Close())
	return errors.Join(errs...)
}
