package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"sort"
	"unsafe"

	"github.com/LuxDevHQ/batchloom/core/internal/store"
)

// Consumer-group exports (D9). Offsets cross the boundary as [[partition, offset], ...]
// lists, which msgpack keeps simple on both sides.

type groupRequest struct {
	Group     string    `msgpack:"group"`
	Topic     string    `msgpack:"topic"`
	Member    string    `msgpack:"member"`
	SessionMs int64     `msgpack:"session_ms"`
	Release   bool      `msgpack:"release"`
	Force     bool      `msgpack:"force"`
	Offsets   [][]int64 `msgpack:"offsets"`
}

func offsetPairs(m map[int]int64) [][]int64 {
	out := make([][]int64, 0, len(m))
	for p, o := range m {
		out = append(out, []int64{int64(p), o})
	}
	sort.Slice(out, func(i, j int) bool { return out[i][0] < out[j][0] })
	return out
}

func offsetMap(pairs [][]int64) (map[int]int64, error) {
	out := make(map[int]int64, len(pairs))
	for _, p := range pairs {
		if len(p) != 2 {
			return nil, &store.Error{Kind: store.KindInvalidArgument, Msg: "offsets must be [partition, offset] pairs"}
		}
		out[int(p[0])] = p[1]
	}
	return out, nil
}

func statusResponse(st store.GroupStatus) map[string]any {
	return map[string]any{
		"member":     st.Member,
		"alive":      st.Alive,
		"generation": st.Generation,
		"owned":      st.Owned,
		"assigned":   st.Assigned,
		"committed":  offsetPairs(st.Committed),
	}
}

func groupCall(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t,
	fn func(s *store.Store, req groupRequest) (any, error)) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, raw []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		var req groupRequest
		if err := decode(raw, &req); err != nil {
			return nil, 0, err
		}
		resp, err := fn(s, req)
		return resp, 0, err
	})
}

// GroupJoin adds a new member to a group. Request {group, topic, session_ms}.
//
//export GroupJoin
func GroupJoin(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return groupCall(h, in, inLen, out, outLen, func(s *store.Store, req groupRequest) (any, error) {
		st, err := s.GroupJoin(req.Group, req.Topic, req.SessionMs)
		if err != nil {
			return nil, err
		}
		return statusResponse(st), nil
	})
}

// GroupSync heartbeats and returns the member's status. Request {group, topic, member, release}.
//
//export GroupSync
func GroupSync(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return groupCall(h, in, inLen, out, outLen, func(s *store.Store, req groupRequest) (any, error) {
		st, err := s.GroupSync(req.Group, req.Topic, req.Member, req.Release)
		if err != nil {
			return nil, err
		}
		return statusResponse(st), nil
	})
}

// GroupCommit stores next offsets. Request {group, topic, member, offsets}.
//
//export GroupCommit
func GroupCommit(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return groupCall(h, in, inLen, out, outLen, func(s *store.Store, req groupRequest) (any, error) {
		offs, err := offsetMap(req.Offsets)
		if err != nil {
			return nil, err
		}
		return nil, s.GroupCommit(req.Group, req.Topic, req.Member, offs)
	})
}

// GroupLeave removes a member. Request {group, topic, member}.
//
//export GroupLeave
func GroupLeave(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return groupCall(h, in, inLen, out, outLen, func(s *store.Store, req groupRequest) (any, error) {
		return nil, s.GroupLeave(req.Group, req.Topic, req.Member)
	})
}

// GroupSetOffsets overwrites committed offsets. Request {group, topic, offsets, force}.
//
//export GroupSetOffsets
func GroupSetOffsets(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return groupCall(h, in, inLen, out, outLen, func(s *store.Store, req groupRequest) (any, error) {
		offs, err := offsetMap(req.Offsets)
		if err != nil {
			return nil, err
		}
		return nil, s.GroupSetOffsets(req.Group, req.Topic, offs, req.Force)
	})
}

// GroupDescribe returns a group's members and offsets. Request {group, topic}.
//
//export GroupDescribe
func GroupDescribe(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return groupCall(h, in, inLen, out, outLen, func(s *store.Store, req groupRequest) (any, error) {
		d, err := s.GroupDescribe(req.Group, req.Topic)
		if err != nil {
			return nil, err
		}
		members := make([]map[string]any, len(d.Members))
		for i, m := range d.Members {
			members[i] = map[string]any{
				"id": m.ID, "joined_ms": m.JoinedMs, "heartbeat_ms": m.HeartbeatMs,
				"session_ms": m.SessionMs, "owned": m.Owned, "assigned": m.Assigned,
			}
		}
		return map[string]any{
			"group": d.Group, "topic": d.Topic, "generation": d.Generation, "created_ms": d.CreatedMs,
			"members": members, "committed": offsetPairs(d.Committed),
		}, nil
	})
}

// GroupList names all groups as [[group, topic], ...].
//
//export GroupList
func GroupList(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, _ []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		refs, err := s.GroupList()
		if err != nil {
			return nil, 0, err
		}
		pairs := make([][]string, len(refs))
		for i, r := range refs {
			pairs[i] = []string{r.Group, r.Topic}
		}
		return pairs, 0, nil
	})
}
