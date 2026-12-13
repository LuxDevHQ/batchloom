package store

import (
	"reflect"
	"testing"
)

func TestAssignIsBalancedDeterministicAndSticky(t *testing.T) {
	members := []string{"a", "b", "c"}
	first := assign(8, members, make([]string, 8))
	want := []string{"a", "a", "a", "b", "b", "b", "c", "c"}
	if !reflect.DeepEqual(first, want) {
		t.Fatalf("initial assignment %v, want contiguous ranges %v", first, want)
	}
	// d joins: only partitions needed for balance move.
	next := assign(8, []string{"a", "b", "c", "d"}, first)
	moved := 0
	count := map[string]int{}
	for p := range next {
		count[next[p]]++
		if next[p] != first[p] {
			moved++
		}
	}
	for _, m := range []string{"a", "b", "c", "d"} {
		if count[m] != 2 {
			t.Fatalf("unbalanced: %v", next)
		}
	}
	if moved != 2 {
		t.Fatalf("moved %d partitions, want 2: %v -> %v", moved, first, next)
	}
	// b leaves: its partitions are shared out, nobody else's move.
	after := assign(8, []string{"a", "c", "d"}, next)
	for p := range after {
		if next[p] != "b" && after[p] != next[p] {
			t.Fatalf("partition %d moved from %s to %s although %s stayed", p, next[p], after[p], next[p])
		}
	}
	if got := assign(3, nil, make([]string, 3)); !reflect.DeepEqual(got, []string{"", "", ""}) {
		t.Fatalf("no members: %v", got)
	}
}

type clock struct{ ms int64 }

func (c *clock) now() int64 { return c.ms }

func groupStore(t *testing.T, partitions int) (*Store, *clock) {
	s := openT(t, t.TempDir())
	c := &clock{ms: 1_000_000}
	s.now = c.now
	mustTopic(t, s, TopicConfig{Name: "t", Partitions: partitions})
	return s, c
}

func TestGroupHandoverWaitsForRelease(t *testing.T) {
	s, c := groupStore(t, 4)
	a, err := s.GroupJoin("g", "t", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a.Owned, []int{0, 1, 2, 3}) || a.Generation != 1 {
		t.Fatalf("sole member: %+v", a)
	}
	c.ms += 10
	b, err := s.GroupJoin("g", "t", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if len(b.Assigned) != 2 || len(b.Owned) != 0 || b.Generation != 2 {
		t.Fatalf("b must wait for a to release: %+v", b)
	}
	// a's heartbeat without release keeps everything.
	a, _ = s.GroupSync("g", "t", a.Member, false)
	if len(a.Owned) != 4 || len(a.Assigned) != 2 {
		t.Fatalf("a before release: %+v", a)
	}
	// A commit for a partition a still owns works; b cannot commit it.
	moving := b.Assigned[0]
	if err := s.GroupCommit("g", "t", b.Member, map[int]int64{moving: 5}); KindOf(err) != KindStaleGeneration {
		t.Fatalf("commit by non-owner: %v", err)
	}
	if err := s.GroupCommit("g", "t", a.Member, map[int]int64{moving: 7}); err != nil {
		t.Fatal(err)
	}
	a, _ = s.GroupSync("g", "t", a.Member, true)
	if len(a.Owned) != 2 {
		t.Fatalf("a after release: %+v", a)
	}
	b, _ = s.GroupSync("g", "t", b.Member, true)
	if !reflect.DeepEqual(b.Owned, b.Assigned) || b.Committed[moving] != 7 {
		t.Fatalf("b after a released: %+v", b)
	}
	if err := s.GroupCommit("g", "t", a.Member, map[int]int64{moving: 9}); KindOf(err) != KindStaleGeneration {
		t.Fatalf("old owner commit after handover: %v", err)
	}
}

func TestGroupEvictionAndLeave(t *testing.T) {
	s, c := groupStore(t, 3)
	a, _ := s.GroupJoin("g", "t", 1000)
	b, _ := s.GroupJoin("g", "t", 1000)
	_, _ = s.GroupSync("g", "t", a.Member, true)
	b, _ = s.GroupSync("g", "t", b.Member, true)
	if len(b.Owned) == 0 {
		t.Fatalf("b owns nothing: %+v", b)
	}
	// a stops heartbeating; after the session timeout b takes everything at once.
	for i := 0; i < 3; i++ {
		c.ms += 400
		b, _ = s.GroupSync("g", "t", b.Member, true)
	}
	if len(b.Owned) != 3 {
		t.Fatalf("after eviction b owns %v", b.Owned)
	}
	gone, err := s.GroupSync("g", "t", a.Member, true)
	if err != nil || gone.Alive {
		t.Fatalf("evicted member: %+v %v", gone, err)
	}
	if err := s.GroupCommit("g", "t", a.Member, map[int]int64{0: 1}); KindOf(err) != KindStaleGeneration {
		t.Fatalf("evicted member commit: %v", err)
	}
	// Leaving hands partitions over without waiting for the timeout.
	a2, _ := s.GroupJoin("g", "t", 1000)
	if err := s.GroupLeave("g", "t", b.Member); err != nil {
		t.Fatal(err)
	}
	a2, _ = s.GroupSync("g", "t", a2.Member, true)
	if len(a2.Owned) != 3 {
		t.Fatalf("after leave: %+v", a2)
	}
	d, err := s.GroupDescribe("g", "t")
	if err != nil || len(d.Members) != 1 || d.Members[0].ID != a2.Member {
		t.Fatalf("describe: %+v %v", d, err)
	}
	if _, err := s.GroupDescribe("nope", "t"); KindOf(err) != KindGroupNotFound {
		t.Fatalf("describe missing: %v", err)
	}
	refs, _ := s.GroupList()
	if !reflect.DeepEqual(refs, []GroupRef{{"g", "t"}}) {
		t.Fatalf("list: %v", refs)
	}
}

func TestGroupSetOffsetsAndValidation(t *testing.T) {
	s, _ := groupStore(t, 2)
	if _, err := s.GroupJoin("", "t", 1000); KindOf(err) != KindInvalidArgument {
		t.Fatalf("empty name: %v", err)
	}
	if _, err := s.GroupJoin("g", "t", 5); KindOf(err) != KindInvalidArgument {
		t.Fatalf("tiny session: %v", err)
	}
	if _, err := s.GroupJoin("g", "missing", 1000); KindOf(err) != KindTopicNotFound {
		t.Fatalf("missing topic: %v", err)
	}
	m, _ := s.GroupJoin("g", "t", 1000)
	if err := s.GroupSetOffsets("g", "t", map[int]int64{0: 3}, false); KindOf(err) != KindInvalidArgument {
		t.Fatalf("set offsets with live member: %v", err)
	}
	_ = s.GroupLeave("g", "t", m.Member)
	if err := s.GroupSetOffsets("g", "t", map[int]int64{0: 3, 1: -1}, false); err != nil {
		t.Fatal(err)
	}
	d, _ := s.GroupDescribe("g", "t")
	if !reflect.DeepEqual(d.Committed, map[int]int64{0: 3}) {
		t.Fatalf("committed %v", d.Committed)
	}
}

func TestGroupsSharedAcrossStores(t *testing.T) {
	dir := t.TempDir()
	a, b := openT(t, dir), openT(t, dir)
	mustTopic(t, a, TopicConfig{Name: "t", Partitions: 2})
	ma, _ := a.GroupJoin("g", "t", 5000)
	mb, err := b.GroupJoin("g", "t", 5000)
	if err != nil {
		t.Fatal(err)
	}
	ma, _ = a.GroupSync("g", "t", ma.Member, true)
	mb, _ = b.GroupSync("g", "t", mb.Member, true)
	if len(ma.Owned) != 1 || len(mb.Owned) != 1 || ma.Owned[0] == mb.Owned[0] {
		t.Fatalf("a %v b %v", ma.Owned, mb.Owned)
	}
}
