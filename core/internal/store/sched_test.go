package store

import (
	"bytes"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"
)

// t0 is a whole hour, so hourly slots fall on t0 + k hours.
var t0 = time.Date(2026, 12, 13, 10, 0, 0, 0, time.UTC).UnixMilli()

const hour = int64(time.Hour / time.Millisecond)

func schedStore(t *testing.T, dir string) (*Store, *clock) {
	t.Helper()
	s := openT(t, dir)
	c := &clock{ms: t0}
	s.now = c.now
	return s, c
}

func etl(name, schedule string) PipelineDef {
	return PipelineDef{Name: name, Schedule: schedule, Nodes: []TaskNode{
		{ID: "extract", Task: "extract", Retries: 1, RetryDelayMs: 1000},
		{ID: "transform", Task: "transform", Deps: []string{"extract"}},
		{ID: "load", Task: "load", Deps: []string{"transform"}},
	}}
}

func tick(t *testing.T, s *Store, worker string, capacity int, renew ...TaskKey) TickResponse {
	t.Helper()
	resp, err := s.Tick(TickRequest{Worker: worker, Pipelines: []string{"etl"}, Capacity: capacity,
		LeaseMs: 5000, Renew: renew})
	if err != nil {
		t.Fatalf("Tick: %v", err)
	}
	return resp
}

func done(t *testing.T, s *Store, c Claim, worker string, ok bool, result []byte) bool {
	t.Helper()
	accepted, err := s.TaskDone(TaskDoneRequest{TaskKey: c.TaskKey, Worker: worker, OK: ok, Result: result,
		Serializer: "msgpack", Error: "boom"})
	if err != nil {
		t.Fatalf("TaskDone: %v", err)
	}
	return accepted
}

func runStatus(t *testing.T, s *Store, id int64) (string, map[string]string) {
	t.Helper()
	runs, err := s.ListRuns(RunFilter{ID: id})
	if err != nil || len(runs) != 1 {
		t.Fatalf("ListRuns(%d): %v %v", id, runs, err)
	}
	tasks := map[string]string{}
	for _, tr := range runs[0].Tasks {
		tasks[tr.Node] = tr.Status
	}
	return runs[0].Status, tasks
}

func TestRegisterValidation(t *testing.T) {
	s, _ := schedStore(t, t.TempDir())
	bad := []PipelineDef{
		{Name: "", Nodes: []TaskNode{{ID: "a", Task: "a"}}},
		{Name: "bad name", Nodes: []TaskNode{{ID: "a", Task: "a"}}},
		{Name: "p"},
		{Name: "p", Schedule: "nope", Nodes: []TaskNode{{ID: "a", Task: "a"}}},
		{Name: "p", Timezone: "Mars/Olympus", Nodes: []TaskNode{{ID: "a", Task: "a"}}},
		{Name: "p", Nodes: []TaskNode{{ID: "a", Task: "a"}, {ID: "a", Task: "a"}}},
		{Name: "p", Nodes: []TaskNode{{ID: "b", Task: "b", Deps: []string{"a"}}, {ID: "a", Task: "a"}}},
		{Name: "p", Nodes: []TaskNode{{ID: "a", Task: "a", Retries: -1}}},
	}
	for i, d := range bad {
		if err := s.RegisterPipelines([]PipelineDef{d}); KindOf(err) != KindInvalidArgument {
			t.Errorf("case %d: %v, want InvalidArgument", i, err)
		}
	}
	if _, err := s.Tick(TickRequest{Worker: "w", Pipelines: []string{"missing"}, LeaseMs: 5000}); KindOf(err) != KindPipelineNotFound {
		t.Fatalf("unknown pipeline: %v", err)
	}
}

func TestPipelineRunsInDependencyOrderAndPassesResults(t *testing.T) {
	s, c := schedStore(t, t.TempDir())
	if err := s.RegisterPipelines([]PipelineDef{etl("etl", "")}); err != nil {
		t.Fatal(err)
	}
	id, created, err := s.TriggerRun("etl", RunManual, 0, []byte("params"), "")
	if err != nil || !created {
		t.Fatal(err)
	}
	want := []string{"extract", "transform", "load"}
	var prev []byte
	for i, node := range want {
		resp := tick(t, s, "w", 10)
		if len(resp.Claims) != 1 || resp.Claims[0].Node != node {
			t.Fatalf("step %d: claims %+v, want %s", i, resp.Claims, node)
		}
		cl := resp.Claims[0]
		if !bytes.Equal(cl.Params, []byte("params")) || cl.Kind != RunManual || cl.Attempt != 1 {
			t.Fatalf("claim %+v", cl)
		}
		if i > 0 && !bytes.Equal(cl.Inputs[want[i-1]].Data, prev) {
			t.Fatalf("%s got inputs %+v", node, cl.Inputs)
		}
		if again := tick(t, s, "other", 10); len(again.Claims) != 0 {
			t.Fatalf("a claimed task was handed out twice: %+v", again.Claims)
		}
		prev = []byte("result-of-" + node)
		if !done(t, s, cl, "w", true, prev) {
			t.Fatal("TaskDone not accepted")
		}
		c.ms += 10
	}
	st, tasks := runStatus(t, s, id)
	if st != RunSuccess || tasks["load"] != TaskSuccess {
		t.Fatalf("run %s %v", st, tasks)
	}
	r, err := s.TaskResult(id, "load")
	if err != nil || string(r.Data) != "result-of-load" || r.Serializer != "msgpack" {
		t.Fatalf("result %+v %v", r, err)
	}
	if _, err := s.TaskResult(id, "nope"); KindOf(err) != KindInvalidArgument {
		t.Fatalf("missing node: %v", err)
	}
}

func TestRetryDelayThenFailureSkipsDownstream(t *testing.T) {
	s, c := schedStore(t, t.TempDir())
	_ = s.RegisterPipelines([]PipelineDef{etl("etl", "")})
	id, _, _ := s.TriggerRun("etl", RunManual, 0, nil, "")
	cl := tick(t, s, "w", 10).Claims[0]
	done(t, s, cl, "w", false, nil)
	resp := tick(t, s, "w", 10)
	if len(resp.Claims) != 0 || resp.WakeMs != c.ms+1000 {
		t.Fatalf("retry must wait for its delay: %+v", resp)
	}
	c.ms += 1000
	cl = tick(t, s, "w", 10).Claims[0]
	if cl.Node != "extract" || cl.Attempt != 2 {
		t.Fatalf("retry claim %+v", cl)
	}
	done(t, s, cl, "w", false, nil) // retries=1: second failure is final
	st, tasks := runStatus(t, s, id)
	want := map[string]string{"extract": TaskFailed, "transform": TaskSkipped, "load": TaskSkipped}
	if st != RunFailed || !reflect.DeepEqual(tasks, want) {
		t.Fatalf("run %s %v", st, tasks)
	}
	runs, _ := s.ListRuns(RunFilter{ID: id})
	if runs[0].Tasks[0].Error != "boom" || runs[0].Tasks[0].Attempt != 2 {
		t.Fatalf("task info %+v", runs[0].Tasks[0])
	}
}

func TestLeaseExpiryRetriesAndStaleDoneIsIgnored(t *testing.T) {
	s, c := schedStore(t, t.TempDir())
	_ = s.RegisterPipelines([]PipelineDef{etl("etl", "")})
	id, _, _ := s.TriggerRun("etl", RunManual, 0, nil, "")
	first := tick(t, s, "dead", 10).Claims[0]
	// A live worker renews its lease; a dead one does not.
	c.ms += 4000
	if lost := tick(t, s, "dead", 0, first.TaskKey).Lost; len(lost) != 0 {
		t.Fatalf("renewal refused: %v", lost)
	}
	c.ms += 6000 // lease (5 s) expired
	resp := tick(t, s, "live", 0)
	if len(resp.Claims) != 0 {
		t.Fatalf("capacity 0 claimed %v", resp.Claims)
	}
	c.ms += 1000 // retry delay
	second := tick(t, s, "live", 10).Claims[0]
	if second.Node != "extract" || second.Attempt != 2 {
		t.Fatalf("after expiry %+v", second)
	}
	if done(t, s, first, "dead", true, []byte("late")) {
		t.Fatal("late result from the expired attempt was accepted")
	}
	if lost := tick(t, s, "dead", 0, first.TaskKey).Lost; len(lost) != 1 {
		t.Fatalf("renewing a lost attempt must report it lost: %v", lost)
	}
	if !done(t, s, second, "live", true, []byte("ok")) {
		t.Fatal("current attempt refused")
	}
	if _, tasks := runStatus(t, s, id); tasks["extract"] != TaskSuccess {
		t.Fatalf("tasks %v", tasks)
	}
}

func TestScheduleSlotsAreDedupedAcrossStores(t *testing.T) {
	dir := t.TempDir()
	a, ca := schedStore(t, dir)
	b, cb := schedStore(t, dir)
	def := etl("etl", "@hourly")
	if err := a.RegisterPipelines([]PipelineDef{def}); err != nil {
		t.Fatal(err)
	}
	if err := b.RegisterPipelines([]PipelineDef{def}); err != nil { // re-register keeps next due
		t.Fatal(err)
	}
	if resp := tick(t, a, "a", 0); resp.WakeMs != t0+hour || resp.Active != 0 {
		t.Fatalf("before first slot: %+v", resp)
	}
	ca.ms, cb.ms = t0+hour+5, t0+hour+7
	tick(t, a, "a", 0)
	tick(t, b, "b", 0)
	runs, _ := a.ListRuns(RunFilter{Pipeline: "etl"})
	if len(runs) != 1 || runs[0].LogicalMs != t0+hour || runs[0].Kind != RunScheduled {
		t.Fatalf("runs %+v", runs)
	}
	// Both workers ask for work at once: the first task goes to exactly one.
	ra, rb := tick(t, a, "a", 5), tick(t, b, "b", 5)
	if len(ra.Claims)+len(rb.Claims) != 1 {
		t.Fatalf("claims a=%v b=%v", ra.Claims, rb.Claims)
	}
}

func TestMissedSlotsCatchupOrLatestOnly(t *testing.T) {
	for _, catchup := range []bool{false, true} {
		s, c := schedStore(t, t.TempDir())
		def := etl("etl", "@hourly")
		def.Catchup = catchup
		_ = s.RegisterPipelines([]PipelineDef{def})
		c.ms = t0 + 5*hour + 30 // down for five slots
		resp := tick(t, s, "w", 0)
		runs, _ := s.ListRuns(RunFilter{Pipeline: "etl"})
		want := 1
		if catchup {
			want = 5
		}
		if len(runs) != want || runs[0].LogicalMs != t0+5*hour || resp.WakeMs != t0+6*hour {
			t.Fatalf("catchup=%v: %d runs, newest %d, wake %d", catchup, len(runs), runs[0].LogicalMs, resp.WakeMs)
		}
	}
	// @every jumps straight to the latest slot without stepping through all of them.
	s, c := schedStore(t, t.TempDir())
	_ = s.RegisterPipelines([]PipelineDef{etl("etl", "@every 1s")})
	c.ms = t0 + 365*24*hour
	start := time.Now()
	tick(t, s, "w", 0)
	if time.Since(start) > 2*time.Second {
		t.Fatal("catching up a year of @every 1s was slow")
	}
	if runs, _ := s.ListRuns(RunFilter{Pipeline: "etl"}); len(runs) != 1 {
		t.Fatalf("%d runs", len(runs))
	}
}

func TestChangingScheduleResetsNextDue(t *testing.T) {
	s, c := schedStore(t, t.TempDir())
	_ = s.RegisterPipelines([]PipelineDef{etl("etl", "@daily")})
	c.ms += 10 * 60 * 1000
	_ = s.RegisterPipelines([]PipelineDef{etl("etl", "@hourly")})
	ps, _ := s.ListPipelines()
	if len(ps) != 1 || ps[0].NextDueMs != t0+hour || ps[0].Def.Schedule != "@hourly" {
		t.Fatalf("pipelines %+v", ps)
	}
}

func TestTriggerDedupeAndRunSnapshot(t *testing.T) {
	s, _ := schedStore(t, t.TempDir())
	_ = s.RegisterPipelines([]PipelineDef{etl("etl", "")})
	a, created, _ := s.TriggerRun("etl", RunManual, 0, nil, "manual:etl:k1")
	b, again, _ := s.TriggerRun("etl", RunManual, 0, nil, "manual:etl:k1")
	if !created || again || a != b {
		t.Fatalf("dedupe: %d %v, %d %v", a, created, b, again)
	}
	if _, _, err := s.TriggerRun("nope", RunManual, 0, nil, ""); KindOf(err) != KindPipelineNotFound {
		t.Fatalf("unknown pipeline: %v", err)
	}
	// Changing the pipeline does not change a run already created.
	changed := etl("etl", "")
	changed.Nodes = changed.Nodes[:1]
	_ = s.RegisterPipelines([]PipelineDef{changed})
	if _, tasks := runStatus(t, s, a); len(tasks) != 3 {
		t.Fatalf("run lost its snapshot: %v", tasks)
	}
}

func TestLargeResultsGoToFilesAndOldRunsAreCleaned(t *testing.T) {
	dir := t.TempDir()
	s, c := schedStore(t, dir)
	_ = s.RegisterPipelines([]PipelineDef{{Name: "etl", Nodes: []TaskNode{{ID: "big", Task: "big"}}}})
	id, _, _ := s.TriggerRun("etl", RunManual, 0, nil, "")
	cl := tick(t, s, "w", 1).Claims[0]
	big := bytes.Repeat([]byte("x"), inlineResultMax+1)
	done(t, s, cl, "w", true, big)
	files, _ := filepath.Glob(filepath.Join(dir, "results", "*", "*.bin"))
	if len(files) != 1 {
		t.Fatalf("result files %v", files)
	}
	if r, err := s.TaskResult(id, "big"); err != nil || !bytes.Equal(r.Data, big) {
		t.Fatalf("big result: %d bytes, %v", len(r.Data), err)
	}
	c.ms += runRetentionMs + 1
	tick(t, s, "w", 0)
	if runs, _ := s.ListRuns(RunFilter{}); len(runs) != 0 {
		t.Fatalf("old run kept: %+v", runs)
	}
	if _, err := os.Stat(filepath.Dir(files[0])); !os.IsNotExist(err) {
		t.Fatalf("result files kept: %v", err)
	}
}

// A store written with the v1 meta schema (0.1.0a1/a2) is migrated to the current one.
func TestMetaMigrationFromV1(t *testing.T) {
	dir := t.TempDir()
	s := openT(t, dir)
	mustTopic(t, s, TopicConfig{Name: "t", Partitions: 1})
	appendN(t, s, "t", 0, 3, 0)
	s.Close()
	// Rewind meta.db to exactly what 0.1.0a2 wrote: the topics table at user_version 1.
	db, err := sql.Open("sqlite", filepath.Join(dir, metaName))
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		"DROP TABLE group_state", "DROP TABLE group_members", "DROP TABLE group_partitions",
		"DROP TABLE group_offsets", "DROP TABLE pipelines", "DROP TABLE runs", "DROP TABLE task_runs",
		"PRAGMA user_version = 1",
	} {
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
	}
	db.Close()
	s2 := openT(t, dir)
	var v int
	if err := s2.meta.QueryRow("PRAGMA user_version").Scan(&v); err != nil || v != metaSchemaVersion {
		t.Fatalf("user_version %d %v", v, err)
	}
	if res, err := s2.Poll("t", 0, 0, 10, 1<<20); err != nil || len(res.Records) != 3 {
		t.Fatalf("data after migration: %v %v", res, err)
	}
	if err := s2.RegisterPipelines([]PipelineDef{etl("etl", "")}); err != nil {
		t.Fatal(err)
	}
}
