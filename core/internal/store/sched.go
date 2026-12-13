package store

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

// The scheduler (D10, D11). Python traces each pipeline into a graph of task nodes
// and registers it; the store owns pipelines, runs and task runs in meta.db and
// decides what is due and what may run. Any number of processes can run the
// scheduler: runs are unique per schedule slot, and a task run is claimed by one
// worker at a time under a renewable lease, so a worker that dies (kill -9) loses
// only its unfinished tasks, which are retried by whoever ticks next.

// Task run states.
const (
	TaskWaiting = "waiting" // dependencies not finished
	TaskReady   = "ready"   // may be claimed (after not_before)
	TaskRunning = "running" // claimed by a worker
	TaskSuccess = "success"
	TaskFailed  = "failed"
	TaskSkipped = "skipped" // a dependency failed
)

// Run states.
const (
	RunRunning = "running"
	RunSuccess = "success"
	RunFailed  = "failed"
)

// Run kinds.
const (
	RunScheduled = "schedule"
	RunManual    = "manual"
	RunTriggered = "trigger"
	RunBackfill  = "backfill" // created by backfills (M5)
)

const (
	// inlineResultMax is the largest task result kept in meta.db; larger results go
	// to files under results/ (D10).
	inlineResultMax = 256 << 10
	// runRetentionMs is how long finished runs and their results are kept.
	runRetentionMs = 30 * 24 * 60 * 60 * 1000
	// maxCatchupRuns caps the runs one tick creates for one pipeline.
	maxCatchupRuns = 100
	maxErrorLen    = 8 << 10
)

var nameRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_.-]{0,199}$`)

// TaskNode is one node of a pipeline graph.
type TaskNode struct {
	ID           string   `json:"id" msgpack:"id"`
	Task         string   `json:"task" msgpack:"task"`
	Deps         []string `json:"deps" msgpack:"deps"`
	Args         []byte   `json:"args" msgpack:"args"` // opaque to the store
	Retries      int      `json:"retries" msgpack:"retries"`
	RetryDelayMs int64    `json:"retry_delay_ms" msgpack:"retry_delay_ms"`
	TimeoutMs    int64    `json:"timeout_ms" msgpack:"timeout_ms"`
}

// PipelineDef is a registered pipeline.
type PipelineDef struct {
	Name     string     `json:"name" msgpack:"name"`
	Schedule string     `json:"schedule" msgpack:"schedule"` // "" for none
	Timezone string     `json:"timezone" msgpack:"timezone"`
	Catchup  bool       `json:"catchup" msgpack:"catchup"`
	Trigger  string     `json:"trigger" msgpack:"trigger"` // topic, for event-triggered pipelines
	Nodes    []TaskNode `json:"nodes" msgpack:"nodes"`
}

func (d *PipelineDef) node(id string) *TaskNode {
	for i := range d.Nodes {
		if d.Nodes[i].ID == id {
			return &d.Nodes[i]
		}
	}
	return nil
}

func (d *PipelineDef) schedule() (Schedule, error) {
	if d.Schedule == "" {
		return nil, nil
	}
	loc, err := loadLocation(d.Timezone)
	if err != nil {
		return nil, err
	}
	return ParseSchedule(d.Schedule, loc)
}

func loadLocation(name string) (*time.Location, error) {
	if name == "" {
		return time.UTC, nil
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, newErr(KindInvalidArgument, "unknown timezone %q", name)
	}
	return loc, nil
}

func (d *PipelineDef) validate() error {
	if !nameRe.MatchString(d.Name) {
		return newErr(KindInvalidArgument, "pipeline name %q: use letters, digits, '_', '.', '-'", d.Name)
	}
	if _, err := d.schedule(); err != nil {
		return err
	}
	if _, err := loadLocation(d.Timezone); err != nil {
		return err
	}
	if len(d.Nodes) == 0 {
		return newErr(KindInvalidArgument, "pipeline %q calls no tasks", d.Name)
	}
	seen := map[string]bool{}
	for _, n := range d.Nodes {
		if !nameRe.MatchString(n.ID) || n.Task == "" {
			return newErr(KindInvalidArgument, "pipeline %q: bad task node %q", d.Name, n.ID)
		}
		if seen[n.ID] {
			return newErr(KindInvalidArgument, "pipeline %q: duplicate task node %q", d.Name, n.ID)
		}
		for _, dep := range n.Deps {
			if !seen[dep] {
				return newErr(KindInvalidArgument, "pipeline %q: node %q depends on %q, which is not before it",
					d.Name, n.ID, dep)
			}
		}
		if n.Retries < 0 || n.RetryDelayMs < 0 || n.TimeoutMs < 0 {
			return newErr(KindInvalidArgument, "pipeline %q node %q: negative retries, delay or timeout", d.Name, n.ID)
		}
		seen[n.ID] = true
	}
	return nil
}

// RegisterPipelines stores pipeline definitions, replacing earlier ones of the same
// name. A pipeline whose schedule is new or changed is next due at its first slot
// after now; an unchanged schedule keeps its place, so restarts do not skip slots.
func (s *Store) RegisterPipelines(defs []PipelineDef) error {
	for i := range defs {
		if err := defs[i].validate(); err != nil {
			return err
		}
	}
	return s.metaTx(func(tx *sql.Tx, now int64) error {
		for _, d := range defs {
			var raw string
			var nextDue int64
			err := tx.QueryRow(`SELECT def, next_due_ms FROM pipelines WHERE name = ?`, d.Name).Scan(&raw, &nextDue)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			var old PipelineDef
			fresh := errors.Is(err, sql.ErrNoRows) || json.Unmarshal([]byte(raw), &old) != nil
			if fresh || old.Schedule != d.Schedule || old.Timezone != d.Timezone {
				nextDue = 0
				if sched, _ := d.schedule(); sched != nil {
					nextDue = sched.Next(time.UnixMilli(now)).UnixMilli()
				}
			}
			data, _ := json.Marshal(d)
			if _, err := tx.Exec(`INSERT INTO pipelines(name, def, next_due_ms, updated_ms) VALUES (?, ?, ?, ?)
				ON CONFLICT(name) DO UPDATE SET def = excluded.def, next_due_ms = excluded.next_due_ms,
					updated_ms = excluded.updated_ms`, d.Name, string(data), nextDue, now); err != nil {
				return err
			}
		}
		return nil
	})
}

// metaTx runs fn in one immediate transaction.
func (s *Store) metaTx(fn func(tx *sql.Tx, now int64) error) error {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return err
	}
	tx, err := s.meta.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit
	if err := fn(tx, s.now()); err != nil {
		return err
	}
	return tx.Commit()
}

func loadPipeline(tx *sql.Tx, name string) (PipelineDef, int64, error) {
	var raw string
	var nextDue int64
	err := tx.QueryRow(`SELECT def, next_due_ms FROM pipelines WHERE name = ?`, name).Scan(&raw, &nextDue)
	if errors.Is(err, sql.ErrNoRows) {
		return PipelineDef{}, 0, newErr(KindPipelineNotFound, "pipeline %q is not registered", name)
	}
	if err != nil {
		return PipelineDef{}, 0, err
	}
	var d PipelineDef
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		return PipelineDef{}, 0, newErr(KindCorruptStore, "pipeline %q definition: %v", name, err)
	}
	return d, nextDue, nil
}

// createRun inserts a run of def and its task runs. With a dedupe key, a second run
// with the same key is not created; the existing run's id is returned instead.
func createRun(tx *sql.Tx, def PipelineDef, kind string, logicalMs int64, params []byte, dedupe string,
	now int64) (int64, bool, error) {
	data, _ := json.Marshal(def)
	var dd any
	if dedupe != "" {
		dd = dedupe
	}
	res, err := tx.Exec(`INSERT INTO runs(pipeline, kind, logical_ms, dedupe, status, def, params, created_ms)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?) ON CONFLICT(dedupe) DO NOTHING`,
		def.Name, kind, logicalMs, dd, RunRunning, string(data), params, now)
	if err != nil {
		return 0, false, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		var id int64
		err := tx.QueryRow(`SELECT id FROM runs WHERE dedupe = ?`, dedupe).Scan(&id)
		return id, false, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, false, err
	}
	for _, n := range def.Nodes {
		if _, err := tx.Exec(`INSERT INTO task_runs(run_id, node, task, status) VALUES (?, ?, ?, ?)`,
			id, n.ID, n.Task, TaskWaiting); err != nil {
			return 0, false, err
		}
	}
	return id, true, promote(tx, id, def, now)
}

func slotKey(pipeline string, logicalMs int64) string {
	return fmt.Sprintf("slot:%s:%d", pipeline, logicalMs)
}

// TriggerRun starts a run of a registered pipeline now. kind is RunManual or
// RunTriggered; a non-empty dedupe key makes the call idempotent.
func (s *Store) TriggerRun(pipeline, kind string, logicalMs int64, params []byte, dedupe string) (int64, bool, error) {
	if kind != RunManual && kind != RunTriggered {
		return 0, false, newErr(KindInvalidArgument, "run kind %q", kind)
	}
	var id int64
	var created bool
	err := s.metaTx(func(tx *sql.Tx, now int64) error {
		def, _, err := loadPipeline(tx, pipeline)
		if err != nil {
			return err
		}
		if logicalMs <= 0 {
			logicalMs = now
		}
		id, created, err = createRun(tx, def, kind, logicalMs, params, dedupe, now)
		return err
	})
	return id, created, err
}

// TaskKey identifies one attempt of one task run.
type TaskKey struct {
	RunID   int64  `msgpack:"run_id"`
	Node    string `msgpack:"node"`
	Attempt int    `msgpack:"attempt"`
}

// TickRequest is what a worker sends each scheduler tick.
type TickRequest struct {
	Worker    string    `msgpack:"worker"`
	Pipelines []string  `msgpack:"pipelines"` // the pipelines this worker can execute
	Capacity  int       `msgpack:"capacity"`  // task runs it can start now
	LeaseMs   int64     `msgpack:"lease_ms"`
	Renew     []TaskKey `msgpack:"renew"` // task runs it is still executing
}

// Result is a stored task result.
type Result struct {
	Serializer string `msgpack:"serializer"`
	Data       []byte `msgpack:"data"`
}

// Claim is a task run handed to a worker.
type Claim struct {
	TaskKey
	Pipeline  string            `msgpack:"pipeline"`
	Kind      string            `msgpack:"kind"`
	LogicalMs int64             `msgpack:"logical_ms"`
	Params    []byte            `msgpack:"params"`
	Task      TaskNode          `msgpack:"task"`
	Inputs    map[string]Result `msgpack:"inputs"`
}

// TickResponse is the scheduler's answer to a tick.
type TickResponse struct {
	Claims []Claim   `msgpack:"claims"`
	Lost   []TaskKey `msgpack:"lost"`   // renewals refused: the attempt was given up
	Active int       `msgpack:"active"` // unfinished runs of the worker's pipelines
	// WakeMs is when something is next due (a schedule slot or a retry), 0 if never.
	WakeMs int64 `msgpack:"wake_ms"`
}

// Tick creates due runs, renews the worker's leases, expires dead workers' leases,
// and claims up to Capacity ready task runs for the worker.
func (s *Store) Tick(req TickRequest) (TickResponse, error) {
	resp := TickResponse{Claims: []Claim{}, Lost: []TaskKey{}}
	if req.LeaseMs < 1000 {
		return resp, newErr(KindInvalidArgument, "lease must be at least 1000 ms")
	}
	err := s.metaTx(func(tx *sql.Tx, now int64) error {
		known := map[string]PipelineDef{}
		for _, name := range req.Pipelines {
			def, nextDue, err := loadPipeline(tx, name)
			if err != nil {
				return err
			}
			known[name] = def
			wake, err := scheduleDue(tx, def, nextDue, now)
			if err != nil {
				return err
			}
			if wake > 0 && (resp.WakeMs == 0 || wake < resp.WakeMs) {
				resp.WakeMs = wake
			}
		}
		for _, k := range req.Renew {
			res, err := tx.Exec(`UPDATE task_runs SET lease_ms = ? WHERE run_id = ? AND node = ? AND attempt = ?
				AND worker = ? AND status = ?`, now+req.LeaseMs, k.RunID, k.Node, k.Attempt, req.Worker, TaskRunning)
			if err != nil {
				return err
			}
			if n, _ := res.RowsAffected(); n == 0 {
				resp.Lost = append(resp.Lost, k)
			}
		}
		if err := expireLeases(tx, now); err != nil {
			return err
		}
		if err := s.cleanupRuns(tx, now); err != nil {
			return err
		}
		if len(known) == 0 {
			return nil
		}
		names := make([]any, 0, len(known))
		for n := range known {
			names = append(names, n)
		}
		in := "?" + strings.Repeat(",?", len(names)-1)
		if err := tx.QueryRow(`SELECT COUNT(*) FROM runs WHERE status = ? AND pipeline IN (`+in+`)`,
			append([]any{RunRunning}, names...)...).Scan(&resp.Active); err != nil {
			return err
		}
		var retryAt sql.NullInt64
		if err := tx.QueryRow(`SELECT MIN(t.not_before_ms) FROM task_runs t JOIN runs r ON r.id = t.run_id
			WHERE t.status = ? AND t.not_before_ms > ? AND r.pipeline IN (`+in+`)`,
			append([]any{TaskReady, now}, names...)...).Scan(&retryAt); err != nil {
			return err
		}
		if retryAt.Valid && (resp.WakeMs == 0 || retryAt.Int64 < resp.WakeMs) {
			resp.WakeMs = retryAt.Int64
		}
		if req.Capacity <= 0 {
			return nil
		}
		rows, err := tx.Query(`SELECT t.run_id, t.node, t.attempt FROM task_runs t JOIN runs r ON r.id = t.run_id
			WHERE t.status = ? AND t.not_before_ms <= ? AND r.pipeline IN (`+in+`)
			ORDER BY t.run_id, t.rowid LIMIT ?`, append(append([]any{TaskReady, now}, names...), req.Capacity)...)
		if err != nil {
			return err
		}
		var keys []TaskKey
		for rows.Next() {
			var k TaskKey
			if err := rows.Scan(&k.RunID, &k.Node, &k.Attempt); err != nil {
				rows.Close()
				return err
			}
			keys = append(keys, k)
		}
		rows.Close()
		for _, k := range keys {
			c, err := s.claim(tx, k, req.Worker, now, req.LeaseMs)
			if err != nil {
				return err
			}
			resp.Claims = append(resp.Claims, c)
		}
		return nil
	})
	return resp, err
}

// scheduleDue creates the runs a pipeline's schedule has made due and returns
// the next due time.
func scheduleDue(tx *sql.Tx, def PipelineDef, nextDue, now int64) (int64, error) {
	sched, err := def.schedule()
	if err != nil || sched == nil || nextDue <= 0 {
		return 0, err
	}
	if nextDue > now {
		return nextDue, nil
	}
	slot := time.UnixMilli(nextDue)
	if e, ok := sched.(every); ok && !def.Catchup {
		// Jump straight to the latest missed slot instead of stepping through them.
		last := time.Unix(0, time.UnixMilli(now).UnixNano()/int64(e.d)*int64(e.d))
		if last.After(slot) {
			slot = last
		}
	}
	var slots []int64
	for !slot.IsZero() && slot.UnixMilli() <= now {
		slots = append(slots, slot.UnixMilli())
		if def.Catchup && len(slots) >= maxCatchupRuns {
			break
		}
		if !def.Catchup && len(slots) > 1 {
			slots = slots[1:] // without catch-up only the latest missed slot runs
		}
		slot = sched.Next(slot)
	}
	for _, ms := range slots {
		if _, _, err := createRun(tx, def, RunScheduled, ms, nil, slotKey(def.Name, ms), now); err != nil {
			return 0, err
		}
	}
	next := int64(0)
	if !slot.IsZero() {
		next = slot.UnixMilli()
	}
	if _, err := tx.Exec(`UPDATE pipelines SET next_due_ms = ? WHERE name = ?`, next, def.Name); err != nil {
		return 0, err
	}
	return next, nil
}

func runDef(tx *sql.Tx, runID int64) (PipelineDef, error) {
	var raw string
	if err := tx.QueryRow(`SELECT def FROM runs WHERE id = ?`, runID).Scan(&raw); err != nil {
		return PipelineDef{}, err
	}
	var d PipelineDef
	if err := json.Unmarshal([]byte(raw), &d); err != nil {
		return PipelineDef{}, newErr(KindCorruptStore, "run %d definition: %v", runID, err)
	}
	return d, nil
}

func (s *Store) claim(tx *sql.Tx, k TaskKey, worker string, now, leaseMs int64) (Claim, error) {
	c := Claim{TaskKey: TaskKey{RunID: k.RunID, Node: k.Node, Attempt: k.Attempt + 1}, Inputs: map[string]Result{}}
	if _, err := tx.Exec(`UPDATE task_runs SET status = ?, attempt = ?, worker = ?, lease_ms = ?, started_ms = ?
		WHERE run_id = ? AND node = ?`, TaskRunning, c.Attempt, worker, now+leaseMs, now, k.RunID, k.Node); err != nil {
		return c, err
	}
	if err := tx.QueryRow(`SELECT pipeline, kind, logical_ms, params FROM runs WHERE id = ?`, k.RunID).
		Scan(&c.Pipeline, &c.Kind, &c.LogicalMs, &c.Params); err != nil {
		return c, err
	}
	def, err := runDef(tx, k.RunID)
	if err != nil {
		return c, err
	}
	n := def.node(k.Node)
	if n == nil {
		return c, newErr(KindCorruptStore, "run %d has no node %q", k.RunID, k.Node)
	}
	c.Task = *n
	for _, dep := range n.Deps {
		r, err := s.result(tx, k.RunID, dep)
		if err != nil {
			return c, err
		}
		c.Inputs[dep] = r
	}
	return c, nil
}

// expireLeases fails the attempts of workers that stopped renewing (D7: a killed
// worker's finished tasks stay finished; its unfinished ones are retried).
func expireLeases(tx *sql.Tx, now int64) error {
	rows, err := tx.Query(`SELECT run_id, node FROM task_runs WHERE status = ? AND lease_ms < ?`, TaskRunning, now)
	if err != nil {
		return err
	}
	type key struct {
		run  int64
		node string
	}
	var lost []key
	for rows.Next() {
		var k key
		if err := rows.Scan(&k.run, &k.node); err != nil {
			rows.Close()
			return err
		}
		lost = append(lost, k)
	}
	rows.Close()
	for _, k := range lost {
		if err := failAttempt(tx, k.run, k.node, "worker stopped (its lease expired)", now); err != nil {
			return err
		}
	}
	return nil
}

// failAttempt records a failed attempt and either schedules a retry or fails the
// task run (and with it its dependents and the run).
func failAttempt(tx *sql.Tx, runID int64, node, msg string, now int64) error {
	def, err := runDef(tx, runID)
	if err != nil {
		return err
	}
	n := def.node(node)
	if n == nil {
		return newErr(KindCorruptStore, "run %d has no node %q", runID, node)
	}
	var attempt int
	if err := tx.QueryRow(`SELECT attempt FROM task_runs WHERE run_id = ? AND node = ?`, runID, node).
		Scan(&attempt); err != nil {
		return err
	}
	if len(msg) > maxErrorLen {
		msg = msg[:maxErrorLen] + "…"
	}
	if attempt <= n.Retries {
		_, err := tx.Exec(`UPDATE task_runs SET status = ?, not_before_ms = ?, worker = '', lease_ms = 0, error = ?
			WHERE run_id = ? AND node = ?`, TaskReady, now+n.RetryDelayMs, msg, runID, node)
		return err
	}
	if _, err := tx.Exec(`UPDATE task_runs SET status = ?, worker = '', lease_ms = 0, error = ?, finished_ms = ?
		WHERE run_id = ? AND node = ?`, TaskFailed, msg, now, runID, node); err != nil {
		return err
	}
	return promote(tx, runID, def, now)
}

// promote moves waiting task runs whose dependencies finished to ready (or skipped)
// and finishes the run once every task run has finished.
func promote(tx *sql.Tx, runID int64, def PipelineDef, now int64) error {
	rows, err := tx.Query(`SELECT node, status FROM task_runs WHERE run_id = ?`, runID)
	if err != nil {
		return err
	}
	status := map[string]string{}
	for rows.Next() {
		var n, st string
		if err := rows.Scan(&n, &st); err != nil {
			rows.Close()
			return err
		}
		status[n] = st
	}
	rows.Close()
	for _, n := range def.Nodes { // nodes are in dependency order
		if status[n.ID] != TaskWaiting {
			continue
		}
		next := TaskReady
		for _, dep := range n.Deps {
			switch status[dep] {
			case TaskFailed, TaskSkipped:
				next = TaskSkipped
			case TaskSuccess:
			default:
				if next != TaskSkipped {
					next = TaskWaiting
				}
			}
		}
		if next == TaskWaiting {
			continue
		}
		status[n.ID] = next
		var finished any
		if next == TaskSkipped {
			finished = now
		}
		if _, err := tx.Exec(`UPDATE task_runs SET status = ?, finished_ms = ? WHERE run_id = ? AND node = ?`,
			next, finished, runID, n.ID); err != nil {
			return err
		}
	}
	runStatus := RunSuccess
	for _, st := range status {
		switch st {
		case TaskSuccess:
		case TaskFailed, TaskSkipped:
			if runStatus == RunSuccess {
				runStatus = RunFailed
			}
		default:
			return nil // still going
		}
	}
	_, err = tx.Exec(`UPDATE runs SET status = ?, finished_ms = ? WHERE id = ? AND status = ?`,
		runStatus, now, runID, RunRunning)
	return err
}

// TaskDoneRequest reports the outcome of one attempt.
type TaskDoneRequest struct {
	TaskKey
	Worker     string `msgpack:"worker"`
	OK         bool   `msgpack:"ok"`
	Result     []byte `msgpack:"result"`
	Serializer string `msgpack:"serializer"`
	Error      string `msgpack:"error"`
}

// TaskDone records an attempt's outcome. It returns false (and changes nothing) if
// the attempt is no longer the current one, for example because its lease expired
// and the task was retried elsewhere.
func (s *Store) TaskDone(req TaskDoneRequest) (bool, error) {
	accepted := false
	err := s.metaTx(func(tx *sql.Tx, now int64) error {
		var st, worker string
		var attempt int
		err := tx.QueryRow(`SELECT status, worker, attempt FROM task_runs WHERE run_id = ? AND node = ?`,
			req.RunID, req.Node).Scan(&st, &worker, &attempt)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		if st != TaskRunning || worker != req.Worker || attempt != req.Attempt {
			return nil
		}
		accepted = true
		if !req.OK {
			return failAttempt(tx, req.RunID, req.Node, req.Error, now)
		}
		var inline []byte
		file := ""
		if len(req.Result) > inlineResultMax {
			file = filepath.ToSlash(filepath.Join(fmt.Sprint(req.RunID), fmt.Sprintf("%s-%d.bin", req.Node, attempt)))
			if err := s.writeResultFile(file, req.Result); err != nil {
				return err
			}
		} else {
			inline = req.Result
			if inline == nil {
				inline = []byte{}
			}
		}
		if _, err := tx.Exec(`UPDATE task_runs SET status = ?, worker = '', lease_ms = 0, finished_ms = ?, error = '',
			result = ?, result_file = ?, serializer = ? WHERE run_id = ? AND node = ?`,
			TaskSuccess, now, inline, file, req.Serializer, req.RunID, req.Node); err != nil {
			return err
		}
		def, err := runDef(tx, req.RunID)
		if err != nil {
			return err
		}
		return promote(tx, req.RunID, def, now)
	})
	return accepted, err
}

func (s *Store) resultsDir() string { return filepath.Join(s.dir, "results") }

func (s *Store) writeResultFile(rel string, data []byte) error {
	path := filepath.Join(s.resultsDir(), filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return err
	}
	_, werr := f.Write(data)
	serr := syncFile(f)
	cerr := f.Close()
	if err := errors.Join(werr, serr, cerr); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	return syncDir(filepath.Dir(path))
}

func (s *Store) result(tx *sql.Tx, runID int64, node string) (Result, error) {
	var r Result
	var st, file string
	err := tx.QueryRow(`SELECT status, result, result_file, serializer FROM task_runs WHERE run_id = ? AND node = ?`,
		runID, node).Scan(&st, &r.Data, &file, &r.Serializer)
	if errors.Is(err, sql.ErrNoRows) {
		return r, newErr(KindInvalidArgument, "run %d has no task %q", runID, node)
	}
	if err != nil {
		return r, err
	}
	if st != TaskSuccess {
		return r, newErr(KindInvalidArgument, "task %q of run %d has no result (it is %s)", node, runID, st)
	}
	if file != "" {
		data, err := os.ReadFile(filepath.Join(s.resultsDir(), filepath.FromSlash(file)))
		if err != nil {
			return r, newErr(KindCorruptStore, "result of task %q of run %d: %v", node, runID, err)
		}
		r.Data = data
	}
	return r, nil
}

// TaskResult returns the stored result of a finished task run.
func (s *Store) TaskResult(runID int64, node string) (Result, error) {
	var r Result
	err := s.metaTx(func(tx *sql.Tx, _ int64) error {
		var err error
		r, err = s.result(tx, runID, node)
		return err
	})
	return r, err
}

// cleanupRuns deletes finished runs older than runRetentionMs, a few per tick.
func (s *Store) cleanupRuns(tx *sql.Tx, now int64) error {
	rows, err := tx.Query(`SELECT id FROM runs WHERE status != ? AND finished_ms < ? LIMIT 100`,
		RunRunning, now-runRetentionMs)
	if err != nil {
		return err
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	rows.Close()
	for _, id := range ids {
		if _, err := tx.Exec(`DELETE FROM task_runs WHERE run_id = ?`, id); err != nil {
			return err
		}
		if _, err := tx.Exec(`DELETE FROM runs WHERE id = ?`, id); err != nil {
			return err
		}
		_ = os.RemoveAll(filepath.Join(s.resultsDir(), fmt.Sprint(id)))
	}
	return nil
}

// TaskRunInfo describes one task run.
type TaskRunInfo struct {
	Node       string `msgpack:"node"`
	Task       string `msgpack:"task"`
	Status     string `msgpack:"status"`
	Attempt    int    `msgpack:"attempt"`
	Worker     string `msgpack:"worker"`
	StartedMs  int64  `msgpack:"started_ms"`
	FinishedMs int64  `msgpack:"finished_ms"`
	Error      string `msgpack:"error"`
}

// RunInfo describes one run.
type RunInfo struct {
	ID         int64         `msgpack:"id"`
	Pipeline   string        `msgpack:"pipeline"`
	Kind       string        `msgpack:"kind"`
	Status     string        `msgpack:"status"`
	LogicalMs  int64         `msgpack:"logical_ms"`
	CreatedMs  int64         `msgpack:"created_ms"`
	FinishedMs int64         `msgpack:"finished_ms"`
	Params     []byte        `msgpack:"params"`
	Tasks      []TaskRunInfo `msgpack:"tasks"`
}

// RunFilter selects runs for ListRuns.
type RunFilter struct {
	Pipeline string `msgpack:"pipeline"`
	Status   string `msgpack:"status"`
	Kind     string `msgpack:"kind"`
	Limit    int    `msgpack:"limit"`
	BeforeID int64  `msgpack:"before_id"`
	ID       int64  `msgpack:"id"`
}

// ListRuns returns runs, newest first.
func (s *Store) ListRuns(f RunFilter) ([]RunInfo, error) {
	if f.Limit <= 0 || f.Limit > 10_000 {
		f.Limit = 100
	}
	out := []RunInfo{}
	err := s.metaTx(func(tx *sql.Tx, _ int64) error {
		q := `SELECT id, pipeline, kind, status, logical_ms, created_ms, COALESCE(finished_ms, 0), params FROM runs WHERE 1=1`
		var args []any
		if f.ID > 0 {
			q += " AND id = ?"
			args = append(args, f.ID)
		}
		if f.Pipeline != "" {
			q += " AND pipeline = ?"
			args = append(args, f.Pipeline)
		}
		if f.Status != "" {
			q += " AND status = ?"
			args = append(args, f.Status)
		}
		if f.Kind != "" {
			q += " AND kind = ?"
			args = append(args, f.Kind)
		}
		if f.BeforeID > 0 {
			q += " AND id < ?"
			args = append(args, f.BeforeID)
		}
		q += " ORDER BY id DESC LIMIT ?"
		args = append(args, f.Limit)
		rows, err := tx.Query(q, args...)
		if err != nil {
			return err
		}
		for rows.Next() {
			var r RunInfo
			if err := rows.Scan(&r.ID, &r.Pipeline, &r.Kind, &r.Status, &r.LogicalMs, &r.CreatedMs, &r.FinishedMs,
				&r.Params); err != nil {
				rows.Close()
				return err
			}
			out = append(out, r)
		}
		rows.Close()
		for i := range out {
			def, err := runDef(tx, out[i].ID)
			if err != nil {
				return err
			}
			order := map[string]int{}
			for j, n := range def.Nodes {
				order[n.ID] = j
			}
			tasks := make([]TaskRunInfo, len(def.Nodes))
			trows, err := tx.Query(`SELECT node, task, status, attempt, worker, COALESCE(started_ms, 0),
				COALESCE(finished_ms, 0), error FROM task_runs WHERE run_id = ?`, out[i].ID)
			if err != nil {
				return err
			}
			for trows.Next() {
				var t TaskRunInfo
				if err := trows.Scan(&t.Node, &t.Task, &t.Status, &t.Attempt, &t.Worker, &t.StartedMs, &t.FinishedMs,
					&t.Error); err != nil {
					trows.Close()
					return err
				}
				if j, ok := order[t.Node]; ok {
					tasks[j] = t
				}
			}
			trows.Close()
			out[i].Tasks = tasks
		}
		return nil
	})
	return out, err
}

// PipelineInfo describes a registered pipeline.
type PipelineInfo struct {
	Def       PipelineDef `msgpack:"def"`
	NextDueMs int64       `msgpack:"next_due_ms"`
	UpdatedMs int64       `msgpack:"updated_ms"`
}

// ListPipelines returns registered pipelines by name.
func (s *Store) ListPipelines() ([]PipelineInfo, error) {
	out := []PipelineInfo{}
	err := s.metaTx(func(tx *sql.Tx, _ int64) error {
		rows, err := tx.Query(`SELECT def, next_due_ms, updated_ms FROM pipelines ORDER BY name`)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var raw string
			var p PipelineInfo
			if err := rows.Scan(&raw, &p.NextDueMs, &p.UpdatedMs); err != nil {
				return err
			}
			if err := json.Unmarshal([]byte(raw), &p.Def); err != nil {
				return newErr(KindCorruptStore, "pipeline definition: %v", err)
			}
			out = append(out, p)
		}
		return rows.Err()
	})
	return out, err
}
