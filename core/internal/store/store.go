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
	markerFile = "BATCHLOOM"
	lockName   = "LOCK"
	metaName   = "meta.db"
	markerHead = "batchloom-store"
)

var errLocked = errors.New("locked")

// Options configure Open.
type Options struct {
	Durability Durability
}

// Store is an open Batchloom store directory. It is safe for concurrent use.
type Store struct {
	dir  string
	opts Options
	lock *os.File
	meta *sql.DB

	mu     sync.RWMutex
	topics map[string]*Topic
	closed bool

	now func() int64 // clock for group coordination, in Unix milliseconds
}

// Topic is a named set of partitions.
type Topic struct {
	Config     TopicConfig
	CreatedAt  int64
	partitions []*partition
	rr         atomic.Uint64 // round-robin counter for keyless records
}

// Open opens the store at dir, creating it if dir does not exist or is empty.
// Any number of processes (and Stores within a process) may have a store open at
// once (D9): the store LOCK is taken shared, and each partition serializes its
// writers with its own file lock.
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
	// Wait out a process that holds LOCK exclusively while it creates the store.
	if err := lockWithin(lock, false, createLockWait, nil); err != nil {
		lock.Close()
		if errors.Is(err, errLocked) {
			return nil, newErr(KindStoreLocked, "store %s is locked for maintenance by another process", abs)
		}
		return nil, fmt.Errorf("lock %s: %w", abs, err)
	}
	s := &Store{dir: abs, opts: opts, lock: lock, topics: map[string]*Topic{}, now: nowMillis}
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
		data, err = createStore(dir, marker)
	}
	if err != nil {
		return err
	}
	return checkMarker(dir, marker, data)
}

// createStore writes the marker of a new store, or returns the marker another process
// wrote meanwhile. Creation holds the LOCK file exclusively, so that a process opening
// the store at the same time never sees a half-created directory (a marker being
// renamed into place, a new meta.db) and refuses it as "not a Batchloom store". The
// lock is taken only when the marker is missing, so opening an existing store never
// waits for its users.
func createStore(dir, marker string) ([]byte, error) {
	lock, err := os.OpenFile(filepath.Join(dir, lockName), os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	defer lock.Close()
	// Bounded: if the marker of a store in use was deleted, the users' shared locks
	// would make a blocking wait last forever.
	var created []byte
	err = lockWithin(lock, true, createLockWait, func() bool {
		data, err := os.ReadFile(marker)
		created = data
		return err == nil
	})
	if created != nil {
		return created, nil // created by another process while we waited
	}
	if errors.Is(err, errLocked) {
		return nil, newErr(KindStoreLocked,
			"%s has no %s file but is locked by another process; refusing to create a store in it",
			dir, markerFile)
	}
	if err != nil {
		return nil, fmt.Errorf("lock %s: %w", dir, err)
	}
	defer func() { _ = unlockFile(lock) }()
	if data, err := os.ReadFile(marker); err == nil {
		return data, nil // another process finished creating it before we got the lock
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	tmp := marker + ".tmp"
	for _, e := range entries {
		if !creationFile(e.Name()) {
			return nil, newErr(KindNotAStore,
				"%s is not empty and is not a Batchloom store (no %s file); refusing to use it", dir, markerFile)
		}
	}
	// Create meta.db (WAL mode, schema) before the marker, while no other process can
	// open it: switching a new database to WAL while another process creates its schema
	// fails with SQLITE_BUSY. Once in WAL mode, the setting is kept in the file.
	db, err := openMetaDB(dir)
	if err != nil {
		return nil, err
	}
	if err := db.Close(); err != nil {
		return nil, err
	}
	content := fmt.Sprintf("%s\nformat=%d\ncreated_at=%s\n", markerHead, FormatVersion,
		time.Now().UTC().Format(time.RFC3339))
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return nil, err
	}
	if f, err := os.Open(tmp); err == nil {
		_ = syncFile(f)
		f.Close()
	}
	if err := os.Rename(tmp, marker); err != nil {
		return nil, err
	}
	return []byte(content), syncDir(dir)
}

// creationFile reports whether name may be in a directory that has no marker yet: the
// LOCK file, hidden files, and what a creator that crashed may have left behind (nobody
// else is creating while we hold LOCK exclusively).
func creationFile(name string) bool {
	switch name {
	case lockName, markerFile + ".tmp", metaName, metaName + "-wal", metaName + "-shm", metaName + "-journal":
		return true
	}
	return strings.HasPrefix(name, ".")
}

// createLockWait bounds how long opening a store waits for another process to finish
// creating it.
var createLockWait = 30 * time.Second

// lockWithin takes the lock, retrying for up to d while another process holds it in a
// conflicting mode; it returns errLocked if that lasts longer. If stop reports true
// while waiting, it gives up without the lock and returns nil.
func lockWithin(f *os.File, exclusive bool, d time.Duration, stop func() bool) error {
	deadline := time.Now().Add(d)
	for {
		err := lockFile(f, exclusive, false)
		if err == nil || !errors.Is(err, errLocked) {
			return err
		}
		if stop != nil && stop() {
			return nil
		}
		if time.Now().After(deadline) {
			return errLocked
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func checkMarker(dir, marker string, data []byte) error {
	version, err := parseMarker(data)
	if err != nil {
		return newErr(KindNotAStore, "%s: %v", marker, err)
	}
	if version > FormatVersion {
		return newErr(KindIncompatibleStore,
			"store %s uses format version %d; this Batchloom build reads up to version %d. Upgrade Batchloom.",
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

const metaSchemaVersion = 3

// metaMigrations[v] upgrades the schema from version v to v+1.
var metaMigrations = []string{
	0: `
		CREATE TABLE IF NOT EXISTS topics (
			name       TEXT PRIMARY KEY,
			config     TEXT NOT NULL,
			created_at INTEGER NOT NULL
		);`,
	1: `
		CREATE TABLE group_state (
			grp        TEXT NOT NULL,
			topic      TEXT NOT NULL,
			generation INTEGER NOT NULL,
			members    TEXT NOT NULL,
			created_at INTEGER NOT NULL,
			PRIMARY KEY (grp, topic)
		);
		CREATE TABLE group_members (
			grp          TEXT NOT NULL,
			topic        TEXT NOT NULL,
			member       TEXT NOT NULL,
			heartbeat_ms INTEGER NOT NULL,
			session_ms   INTEGER NOT NULL,
			joined_ms    INTEGER NOT NULL,
			PRIMARY KEY (grp, topic, member)
		);
		CREATE TABLE group_partitions (
			grp       TEXT NOT NULL,
			topic     TEXT NOT NULL,
			partition INTEGER NOT NULL,
			target    TEXT NOT NULL,
			owner     TEXT NOT NULL,
			PRIMARY KEY (grp, topic, partition)
		);
		CREATE TABLE group_offsets (
			grp          TEXT NOT NULL,
			topic        TEXT NOT NULL,
			partition    INTEGER NOT NULL,
			next_offset  INTEGER NOT NULL,
			committed_ms INTEGER NOT NULL,
			PRIMARY KEY (grp, topic, partition)
		);`,
	2: `
		CREATE TABLE pipelines (
			name        TEXT PRIMARY KEY,
			def         TEXT NOT NULL,
			next_due_ms INTEGER NOT NULL,
			updated_ms  INTEGER NOT NULL
		);
		CREATE TABLE runs (
			id          INTEGER PRIMARY KEY AUTOINCREMENT,
			pipeline    TEXT NOT NULL,
			kind        TEXT NOT NULL,
			logical_ms  INTEGER NOT NULL,
			dedupe      TEXT UNIQUE,
			status      TEXT NOT NULL,
			def         TEXT NOT NULL,
			params      BLOB,
			created_ms  INTEGER NOT NULL,
			finished_ms INTEGER
		);
		CREATE INDEX runs_by_status ON runs(status, pipeline);
		CREATE INDEX runs_by_pipeline ON runs(pipeline, id);
		CREATE TABLE task_runs (
			run_id        INTEGER NOT NULL,
			node          TEXT NOT NULL,
			task          TEXT NOT NULL,
			status        TEXT NOT NULL,
			attempt       INTEGER NOT NULL DEFAULT 0,
			not_before_ms INTEGER NOT NULL DEFAULT 0,
			worker        TEXT NOT NULL DEFAULT '',
			lease_ms      INTEGER NOT NULL DEFAULT 0,
			started_ms    INTEGER,
			finished_ms   INTEGER,
			error         TEXT NOT NULL DEFAULT '',
			result        BLOB,
			result_file   TEXT NOT NULL DEFAULT '',
			serializer    TEXT NOT NULL DEFAULT '',
			PRIMARY KEY (run_id, node)
		);
		CREATE INDEX task_runs_by_status ON task_runs(status);`,
}

func (s *Store) openMeta() error {
	db, err := openMetaDB(s.dir)
	if err != nil {
		return err
	}
	s.meta = db
	return nil
}

// openMetaDB opens meta.db in dir, creating or migrating its schema.
func openMetaDB(dir string) (*sql.DB, error) {
	// busy_timeout comes first: pragmas run in order.
	dsn := "file:" + filepath.ToSlash(filepath.Join(dir, metaName)) +
		"?_pragma=busy_timeout(30000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)" +
		"&_pragma=foreign_keys(1)&_pragma=fullfsync(1)&_txlock=immediate"
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(1)
	if err := migrateMeta(db); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}

// migrateMeta brings the schema up to date in one immediate transaction, so concurrent
// openers of an older store queue up and the second one sees the finished schema.
func migrateMeta(db *sql.DB) error {
	tx, err := db.Begin()
	if err != nil {
		return fmt.Errorf("open %s: %w", metaName, err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit
	var v int
	if err := tx.QueryRow("PRAGMA user_version").Scan(&v); err != nil {
		return fmt.Errorf("open %s: %w", metaName, err)
	}
	if v > metaSchemaVersion {
		return newErr(KindIncompatibleStore, "%s has schema version %d; this build knows up to %d. Upgrade Batchloom.",
			metaName, v, metaSchemaVersion)
	}
	if v == metaSchemaVersion {
		return nil
	}
	for ; v < metaSchemaVersion; v++ {
		if _, err := tx.Exec(metaMigrations[v]); err != nil {
			return fmt.Errorf("migrate %s to schema %d: %w", metaName, v+1, err)
		}
	}
	if _, err := tx.Exec(fmt.Sprintf("PRAGMA user_version = %d", metaSchemaVersion)); err != nil {
		return err
	}
	return tx.Commit()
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

// topicLocked returns the named topic, opening it if another process created it
// since this Store loaded its catalog. The caller holds s.mu exclusively.
func (s *Store) topicLocked(name string) (*Topic, error) {
	if t, ok := s.topics[name]; ok {
		return t, nil
	}
	var raw string
	var created int64
	err := s.meta.QueryRow("SELECT config, created_at FROM topics WHERE name = ?", name).Scan(&raw, &created)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, newErr(KindTopicNotFound, "topic %q does not exist", name)
	}
	if err != nil {
		return nil, err
	}
	var cfg TopicConfig
	if err := json.Unmarshal([]byte(raw), &cfg); err != nil {
		return nil, newErr(KindCorruptStore, "topic config %q: %v", raw, err)
	}
	t, err := s.openTopic(cfg, created)
	if err != nil {
		return nil, err
	}
	s.topics[name] = t
	return t, nil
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
	existing := func() (*Topic, bool, error) {
		t, err := s.topicLocked(cfg.Name)
		if err != nil {
			return nil, false, err
		}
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
	if _, err := s.topicLocked(cfg.Name); err == nil {
		return existing()
	} else if KindOf(err) != KindTopicNotFound {
		return nil, false, err
	}
	full, err := cfg.withDefaults()
	if err != nil {
		return nil, false, err
	}
	raw, _ := json.Marshal(full)
	created := time.Now().UnixMilli()
	// Metadata first: if the process dies before the directories exist, the next
	// open creates them (openPartition uses MkdirAll).
	res, err := s.meta.Exec("INSERT INTO topics(name, config, created_at) VALUES (?, ?, ?) ON CONFLICT(name) DO NOTHING",
		full.Name, string(raw), created)
	if err != nil {
		return nil, false, fmt.Errorf("record topic %s: %w", full.Name, err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return existing() // another process created it first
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
	if err := s.checkOpen(); err != nil {
		s.mu.RUnlock()
		return nil, err
	}
	t, ok := s.topics[name]
	s.mu.RUnlock()
	if ok {
		return t, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	return s.topicLocked(name)
}

// TopicNames lists topics in name order.
func (s *Store) TopicNames() ([]string, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	// The catalog, not this Store's cache, so topics made by other processes show.
	rows, err := s.meta.Query("SELECT name FROM topics ORDER BY name")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := []string{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		names = append(names, n)
	}
	sort.Strings(names)
	return names, rows.Err()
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
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	out := make([]PartitionOffsets, len(t.partitions))
	for i, p := range t.partitions {
		start, end, err := p.offsets()
		if err != nil {
			return nil, err
		}
		out[i].Start, out[i].End = start, end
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
