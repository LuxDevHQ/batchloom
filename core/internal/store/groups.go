package store

import (
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"sort"
	"strings"
	"time"
	"unicode"
)

// Consumer groups (D9). All coordination state lives in meta.db and every change
// happens in one immediate SQLite transaction, so any number of processes can take
// part without a server.
//
// Each partition of a group has a target (the member the current assignment gives
// it to) and an owner (the member allowed to process it now). A partition moves to
// its new target only after the old owner releases it between batches, or stops
// heartbeating and is evicted. So no partition has two live owners at once, and a
// commit from anyone but the owner is refused with KindStaleGeneration.

const (
	MinSessionMs     = 100
	MaxSessionMs     = 24 * 60 * 60 * 1000
	DefaultSessionMs = 10_000
	maxGroupNameLen  = 255
)

// GroupStatus is one member's view of its group after a join or sync.
type GroupStatus struct {
	Member     string
	Alive      bool
	Generation int64
	// Owned are the partitions the member may process now.
	Owned []int
	// Assigned are the partitions the current generation gives the member. Those not
	// yet Owned are waiting for their previous owner to release them.
	Assigned []int
	// Committed holds the committed next offset of each owned partition that has one.
	Committed map[int]int64
}

// GroupMember describes one live member.
type GroupMember struct {
	ID          string
	JoinedMs    int64
	HeartbeatMs int64
	SessionMs   int64
	Owned       []int
	Assigned    []int
}

// GroupDescription is the full state of a group.
type GroupDescription struct {
	Group      string
	Topic      string
	Generation int64
	CreatedMs  int64
	Members    []GroupMember
	Committed  map[int]int64
}

// GroupRef names a group.
type GroupRef struct {
	Group string
	Topic string
}

func validGroupName(name string) error {
	if name == "" || len(name) > maxGroupNameLen {
		return newErr(KindInvalidArgument, "group name must be 1-%d bytes, got %d", maxGroupNameLen, len(name))
	}
	for _, r := range name {
		if unicode.IsControl(r) {
			return newErr(KindInvalidArgument, "group name %q contains a control character", name)
		}
	}
	return nil
}

func newMemberID() string {
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "host"
	}
	host = strings.Map(func(r rune) rune {
		if r == '-' || r == '.' || r == '_' || unicode.IsLetter(r) || unicode.IsDigit(r) {
			return r
		}
		return '_'
	}, host)
	if len(host) > 64 {
		host = host[:64]
	}
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%d-%s", host, os.Getpid(), hex.EncodeToString(b[:]))
}

// groupTx runs fn in an immediate transaction for a group of an existing topic.
func (s *Store) groupTx(group, topic string, fn func(tx *sql.Tx, n int, now int64) error) error {
	if err := validGroupName(group); err != nil {
		return err
	}
	t, err := s.Topic(topic)
	if err != nil {
		return err
	}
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
	if err := fn(tx, t.Config.Partitions, s.now()); err != nil {
		return err
	}
	return tx.Commit()
}

// GroupJoin adds a new member to a group (creating the group on first use) and
// returns its status. sessionMs is how long the member may go without a heartbeat
// before it is evicted; 0 picks DefaultSessionMs.
func (s *Store) GroupJoin(group, topic string, sessionMs int64) (GroupStatus, error) {
	if sessionMs == 0 {
		sessionMs = DefaultSessionMs
	}
	if sessionMs < MinSessionMs || sessionMs > MaxSessionMs {
		return GroupStatus{}, newErr(KindInvalidArgument, "session timeout must be %d-%d ms, got %d",
			MinSessionMs, MaxSessionMs, sessionMs)
	}
	member := newMemberID()
	var st GroupStatus
	err := s.groupTx(group, topic, func(tx *sql.Tx, n int, now int64) error {
		if _, err := tx.Exec(`INSERT INTO group_members(grp, topic, member, heartbeat_ms, session_ms, joined_ms)
			VALUES (?, ?, ?, ?, ?, ?)`, group, topic, member, now, sessionMs, now); err != nil {
			return err
		}
		gen, err := coordinate(tx, group, topic, n, now, "", false)
		if err != nil {
			return err
		}
		st, err = memberStatus(tx, group, topic, member, gen)
		st.Alive = true
		return err
	})
	return st, err
}

// GroupSync records a heartbeat for member and returns its current status. With
// release set, the member also gives up partitions that were reassigned away from
// it: it promises that it is between batches and no longer processing them.
// If the member was evicted, Alive is false and it must join again.
func (s *Store) GroupSync(group, topic, member string, release bool) (GroupStatus, error) {
	var st GroupStatus
	err := s.groupTx(group, topic, func(tx *sql.Tx, n int, now int64) error {
		alive, err := renewMember(tx, group, topic, member, now)
		if err != nil {
			return err
		}
		gen, err := coordinate(tx, group, topic, n, now, member, release && alive)
		if err != nil {
			return err
		}
		if !alive {
			st = GroupStatus{Member: member, Generation: gen, Committed: map[int]int64{}}
			return nil
		}
		st, err = memberStatus(tx, group, topic, member, gen)
		st.Alive = true
		return err
	})
	return st, err
}

// renewMember updates member's heartbeat if it is still live.
func renewMember(tx *sql.Tx, group, topic, member string, now int64) (bool, error) {
	res, err := tx.Exec(`UPDATE group_members SET heartbeat_ms = ?
		WHERE grp = ? AND topic = ? AND member = ? AND heartbeat_ms + session_ms >= ?`,
		now, group, topic, member, now)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

// GroupCommit stores the next offset to read for each given partition. Every
// partition must be owned by member, which must be live; otherwise nothing is
// stored and a KindStaleGeneration error is returned.
func (s *Store) GroupCommit(group, topic, member string, offsets map[int]int64) error {
	return s.groupTx(group, topic, func(tx *sql.Tx, n int, now int64) error {
		alive, err := renewMember(tx, group, topic, member, now)
		if err != nil {
			return err
		}
		if !alive {
			return newErr(KindStaleGeneration,
				"member %s of group %q is no longer in the group (session expired); its commit was refused", member, group)
		}
		for p, off := range offsets {
			if p < 0 || p >= n {
				return newErr(KindInvalidArgument, "partition %d out of range for topic %q with %d partitions", p, topic, n)
			}
			if off < 0 {
				return newErr(KindInvalidArgument, "offset must be >= 0, got %d", off)
			}
			var owner string
			err := tx.QueryRow(`SELECT owner FROM group_partitions WHERE grp = ? AND topic = ? AND partition = ?`,
				group, topic, p).Scan(&owner)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if owner != member {
				return newErr(KindStaleGeneration,
					"partition %d of group %q is no longer owned by member %s; its commit was refused", p, group, member)
			}
			if _, err := tx.Exec(`INSERT INTO group_offsets(grp, topic, partition, next_offset, committed_ms)
				VALUES (?, ?, ?, ?, ?)
				ON CONFLICT(grp, topic, partition) DO UPDATE SET next_offset = excluded.next_offset,
					committed_ms = excluded.committed_ms`, group, topic, p, off, now); err != nil {
				return err
			}
		}
		return nil
	})
}

// GroupLeave removes member from its group; its partitions go to their new owners.
func (s *Store) GroupLeave(group, topic, member string) error {
	return s.groupTx(group, topic, func(tx *sql.Tx, n int, now int64) error {
		if _, err := tx.Exec(`DELETE FROM group_members WHERE grp = ? AND topic = ? AND member = ?`,
			group, topic, member); err != nil {
			return err
		}
		_, err := coordinate(tx, group, topic, n, now, "", false)
		return err
	})
}

// GroupSetOffsets overwrites committed offsets (for replay). It is refused while
// the group has live members, unless force is set. A negative offset deletes the
// partition's commit, so the next owner starts from the group's start position.
func (s *Store) GroupSetOffsets(group, topic string, offsets map[int]int64, force bool) error {
	return s.groupTx(group, topic, func(tx *sql.Tx, n int, now int64) error {
		if _, err := coordinate(tx, group, topic, n, now, "", false); err != nil {
			return err
		}
		var live int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM group_members WHERE grp = ? AND topic = ?`,
			group, topic).Scan(&live); err != nil {
			return err
		}
		if live > 0 && !force {
			return newErr(KindInvalidArgument,
				"group %q has %d live member(s); stop them first (or force the change)", group, live)
		}
		for p, off := range offsets {
			if p < 0 || p >= n {
				return newErr(KindInvalidArgument, "partition %d out of range for topic %q with %d partitions", p, topic, n)
			}
			var err error
			if off < 0 {
				_, err = tx.Exec(`DELETE FROM group_offsets WHERE grp = ? AND topic = ? AND partition = ?`, group, topic, p)
			} else {
				_, err = tx.Exec(`INSERT INTO group_offsets(grp, topic, partition, next_offset, committed_ms)
					VALUES (?, ?, ?, ?, ?)
					ON CONFLICT(grp, topic, partition) DO UPDATE SET next_offset = excluded.next_offset,
						committed_ms = excluded.committed_ms`, group, topic, p, off, now)
			}
			if err != nil {
				return err
			}
		}
		return nil
	})
}

// GroupDescribe returns a group's members, assignment and committed offsets.
// Expired members are evicted first, so the answer reflects live members only.
func (s *Store) GroupDescribe(group, topic string) (GroupDescription, error) {
	d := GroupDescription{Group: group, Topic: topic, Committed: map[int]int64{}, Members: []GroupMember{}}
	err := s.groupTx(group, topic, func(tx *sql.Tx, n int, now int64) error {
		var exists int
		if err := tx.QueryRow(`SELECT COUNT(*) FROM group_state WHERE grp = ? AND topic = ?`, group, topic).
			Scan(&exists); err != nil {
			return err
		}
		if exists == 0 {
			return newErr(KindGroupNotFound, "group %q of topic %q does not exist", group, topic)
		}
		gen, err := coordinate(tx, group, topic, n, now, "", false)
		if err != nil {
			return err
		}
		d.Generation = gen
		if err := tx.QueryRow(`SELECT created_at FROM group_state WHERE grp = ? AND topic = ?`, group, topic).
			Scan(&d.CreatedMs); err != nil {
			return err
		}
		rows, err := tx.Query(`SELECT member, joined_ms, heartbeat_ms, session_ms FROM group_members
			WHERE grp = ? AND topic = ? ORDER BY member`, group, topic)
		if err != nil {
			return err
		}
		idx := map[string]int{}
		for rows.Next() {
			var m GroupMember
			if err := rows.Scan(&m.ID, &m.JoinedMs, &m.HeartbeatMs, &m.SessionMs); err != nil {
				rows.Close()
				return err
			}
			m.Owned, m.Assigned = []int{}, []int{}
			idx[m.ID] = len(d.Members)
			d.Members = append(d.Members, m)
		}
		rows.Close()
		targets, owners, _, err := loadPartitions(tx, group, topic, n)
		if err != nil {
			return err
		}
		for p := 0; p < n; p++ {
			if i, ok := idx[owners[p]]; ok {
				d.Members[i].Owned = append(d.Members[i].Owned, p)
			}
			if i, ok := idx[targets[p]]; ok {
				d.Members[i].Assigned = append(d.Members[i].Assigned, p)
			}
		}
		d.Committed, err = loadCommitted(tx, group, topic, nil)
		return err
	})
	return d, err
}

// GroupList names every group, ordered by topic then group.
func (s *Store) GroupList() ([]GroupRef, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := s.checkOpen(); err != nil {
		return nil, err
	}
	rows, err := s.meta.Query(`SELECT grp, topic FROM group_state ORDER BY topic, grp`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []GroupRef{}
	for rows.Next() {
		var r GroupRef
		if err := rows.Scan(&r.Group, &r.Topic); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// coordinate evicts expired members, recomputes the assignment when membership
// changed (bumping the generation), applies caller's release, and hands every
// partition whose owner is gone to its target. It returns the generation.
func coordinate(tx *sql.Tx, group, topic string, n int, now int64, caller string, release bool) (int64, error) {
	var gen int64
	var stored string
	err := tx.QueryRow(`SELECT generation, members FROM group_state WHERE grp = ? AND topic = ?`, group, topic).
		Scan(&gen, &stored)
	if errors.Is(err, sql.ErrNoRows) {
		_, err = tx.Exec(`INSERT INTO group_state(grp, topic, generation, members, created_at) VALUES (?, ?, 0, '', ?)`,
			group, topic, now)
	}
	if err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM group_members WHERE grp = ? AND topic = ? AND heartbeat_ms + session_ms < ?`,
		group, topic, now); err != nil {
		return 0, err
	}
	members, err := liveMembers(tx, group, topic)
	if err != nil {
		return 0, err
	}
	targets, owners, known, err := loadPartitions(tx, group, topic, n)
	if err != nil {
		return 0, err
	}
	newTargets := targets
	if list := strings.Join(members, "\n"); list != stored {
		newTargets = assign(n, members, targets)
		gen++
		if _, err := tx.Exec(`UPDATE group_state SET generation = ?, members = ? WHERE grp = ? AND topic = ?`,
			gen, list, group, topic); err != nil {
			return 0, err
		}
	}
	alive := make(map[string]bool, len(members))
	for _, m := range members {
		alive[m] = true
	}
	newOwners := append([]string(nil), owners...)
	for p := 0; p < n; p++ {
		if release && newOwners[p] == caller && newTargets[p] != caller {
			newOwners[p] = ""
		}
		if newOwners[p] == "" || !alive[newOwners[p]] {
			newOwners[p] = newTargets[p]
		}
	}
	for p := 0; p < n; p++ {
		if known[p] && newTargets[p] == targets[p] && newOwners[p] == owners[p] {
			continue
		}
		if _, err := tx.Exec(`INSERT INTO group_partitions(grp, topic, partition, target, owner) VALUES (?, ?, ?, ?, ?)
			ON CONFLICT(grp, topic, partition) DO UPDATE SET target = excluded.target, owner = excluded.owner`,
			group, topic, p, newTargets[p], newOwners[p]); err != nil {
			return 0, err
		}
	}
	return gen, nil
}

func liveMembers(tx *sql.Tx, group, topic string) ([]string, error) {
	rows, err := tx.Query(`SELECT member FROM group_members WHERE grp = ? AND topic = ? ORDER BY member`, group, topic)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var m string
		if err := rows.Scan(&m); err != nil {
			return nil, err
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

func loadPartitions(tx *sql.Tx, group, topic string, n int) (targets, owners []string, known []bool, err error) {
	targets, owners, known = make([]string, n), make([]string, n), make([]bool, n)
	rows, err := tx.Query(`SELECT partition, target, owner FROM group_partitions WHERE grp = ? AND topic = ?`, group, topic)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var p int
		var t, o string
		if err := rows.Scan(&p, &t, &o); err != nil {
			return nil, nil, nil, err
		}
		if p >= 0 && p < n {
			targets[p], owners[p], known[p] = t, o, true
		}
	}
	return targets, owners, known, rows.Err()
}

func loadCommitted(tx *sql.Tx, group, topic string, only []int) (map[int]int64, error) {
	out := map[int]int64{}
	rows, err := tx.Query(`SELECT partition, next_offset FROM group_offsets WHERE grp = ? AND topic = ?`, group, topic)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	want := map[int]bool{}
	for _, p := range only {
		want[p] = true
	}
	for rows.Next() {
		var p int
		var off int64
		if err := rows.Scan(&p, &off); err != nil {
			return nil, err
		}
		if only == nil || want[p] {
			out[p] = off
		}
	}
	return out, rows.Err()
}

func memberStatus(tx *sql.Tx, group, topic, member string, gen int64) (GroupStatus, error) {
	st := GroupStatus{Member: member, Generation: gen, Owned: []int{}, Assigned: []int{}}
	rows, err := tx.Query(`SELECT partition, target, owner FROM group_partitions
		WHERE grp = ? AND topic = ? AND (target = ? OR owner = ?) ORDER BY partition`, group, topic, member, member)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		var p int
		var t, o string
		if err := rows.Scan(&p, &t, &o); err != nil {
			rows.Close()
			return st, err
		}
		if o == member {
			st.Owned = append(st.Owned, p)
		}
		if t == member {
			st.Assigned = append(st.Assigned, p)
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return st, err
	}
	st.Committed, err = loadCommitted(tx, group, topic, st.Owned)
	return st, err
}

// assign spreads n partitions over members (sorted) as evenly as possible while
// keeping each member's previous partitions where it can. It is deterministic:
// every process computes the same answer from the same inputs.
func assign(n int, members []string, prev []string) []string {
	out := make([]string, n)
	m := len(members)
	if m == 0 {
		return out
	}
	base, extra := n/m, n%m
	index := make(map[string]int, m)
	for i, id := range members {
		index[id] = i
	}
	held := make([]int, m)
	for p := 0; p < n; p++ {
		if i, ok := index[prev[p]]; ok {
			held[i]++
		}
	}
	// Members already holding the most get the extra slots, to move less.
	order := make([]int, m)
	for i := range order {
		order[i] = i
	}
	sort.SliceStable(order, func(a, b int) bool { return held[order[a]] > held[order[b]] })
	quota := make([]int, m)
	for rank, i := range order {
		quota[i] = base
		if rank < extra {
			quota[i]++
		}
	}
	count := make([]int, m)
	var free []int
	for p := 0; p < n; p++ {
		if i, ok := index[prev[p]]; ok && count[i] < quota[i] {
			out[p] = prev[p]
			count[i]++
			continue
		}
		free = append(free, p)
	}
	for i := 0; i < m && len(free) > 0; i++ {
		for count[i] < quota[i] && len(free) > 0 {
			out[free[0]] = members[i]
			free = free[1:]
			count[i]++
		}
	}
	return out
}

// nowMillis is the default clock; tests replace Store.now.
func nowMillis() int64 { return time.Now().UnixMilli() }
