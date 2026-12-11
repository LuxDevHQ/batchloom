package main

/*
#include <stdlib.h>
#include <string.h>
*/
import "C"

import (
	"errors"
	"fmt"
	"runtime/debug"
	"sync"
	"unsafe"

	"github.com/LuxDevHQ/tidestream/core/internal/store"
	"github.com/vmihailenco/msgpack/v5"
)

// Every store export has the same C signature:
//
//	long long Fn(long long handle, void* in, size_t in_len, void** out, size_t* out_len)
//
// "in" is a msgpack request, copied before use. On success the return value is >= 0
// and *out (if not NULL) is a malloc'd msgpack response the caller frees with
// FreeBuffer. On failure the return value is negative; pass it to LastError.

var (
	handlesMu  sync.Mutex
	handles    = map[int64]*store.Store{}
	nextHandle int64
)

func getStore(h int64) (*store.Store, error) {
	handlesMu.Lock()
	defer handlesMu.Unlock()
	s, ok := handles[h]
	if !ok {
		return nil, &store.Error{Kind: store.KindStoreClosed, Msg: fmt.Sprintf("no open store with handle %d", h)}
	}
	return s, nil
}

type handlerFunc func(h int64, req []byte) (resp any, rc int64, err error)

// call runs fn with panic protection and the boundary rules above.
func call(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t, fn handlerFunc) (rc C.longlong) {
	if out != nil {
		*out = nil
	}
	if outLen != nil {
		*outLen = 0
	}
	defer func() {
		if r := recover(); r != nil {
			rc = C.longlong(fail(fmt.Errorf("Internal: panic in core: %v\n%s", r, debug.Stack())))
		}
	}()
	var req []byte
	if in != nil && inLen > 0 {
		req = C.GoBytes(in, C.int(inLen))
	}
	resp, code, err := fn(int64(h), req)
	if err != nil {
		return C.longlong(fail(err))
	}
	if resp != nil && out != nil && outLen != nil {
		data, err := msgpack.Marshal(resp)
		if err != nil {
			return C.longlong(fail(err))
		}
		buf := C.malloc(C.size_t(len(data)))
		if buf == nil {
			return C.longlong(fail(errors.New("out of memory")))
		}
		C.memcpy(buf, unsafe.Pointer(&data[0]), C.size_t(len(data)))
		*out = buf
		*outLen = C.size_t(len(data))
	}
	return C.longlong(code)
}

func decode(req []byte, v any) error {
	if err := msgpack.Unmarshal(req, v); err != nil {
		return &store.Error{Kind: store.KindInvalidArgument, Msg: "malformed request: " + err.Error()}
	}
	return nil
}

// ---- store lifecycle --------------------------------------------------------

type openRequest struct {
	Path       string `msgpack:"path"`
	Durability string `msgpack:"durability"`
}

// StoreOpen opens (or creates) a store. Returns a positive handle.
//
//export StoreOpen
func StoreOpen(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(_ int64, raw []byte) (any, int64, error) {
		var req openRequest
		if err := decode(raw, &req); err != nil {
			return nil, 0, err
		}
		var opts store.Options
		switch req.Durability {
		case "", "batch":
			opts.Durability = store.DurabilityBatch
		case "os":
			opts.Durability = store.DurabilityOS
		default:
			return nil, 0, &store.Error{Kind: store.KindInvalidArgument,
				Msg: fmt.Sprintf("durability must be \"batch\" or \"os\", got %q", req.Durability)}
		}
		s, err := store.Open(req.Path, opts)
		if err != nil {
			return nil, 0, err
		}
		handlesMu.Lock()
		nextHandle++
		id := nextHandle
		handles[id] = s
		handlesMu.Unlock()
		return map[string]any{"path": s.Dir()}, id, nil
	})
}

// StoreClose closes a store and invalidates its handle. Closing twice is an error
// of kind StoreClosed.
//
//export StoreClose
func StoreClose(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, _ []byte) (any, int64, error) {
		handlesMu.Lock()
		s, ok := handles[h]
		delete(handles, h)
		handlesMu.Unlock()
		if !ok {
			return nil, 0, &store.Error{Kind: store.KindStoreClosed, Msg: fmt.Sprintf("no open store with handle %d", h)}
		}
		return nil, 0, s.Close()
	})
}

// StoreMaintain applies retention now. Returns the number of segments removed.
//
//export StoreMaintain
func StoreMaintain(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, _ []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		n, err := s.EnforceRetention()
		return nil, int64(n), err
	})
}

// ---- topics -----------------------------------------------------------------

type topicCreateRequest struct {
	store.TopicConfig `msgpack:",inline"`
	IfNotExists       bool `msgpack:"if_not_exists"`
}

func topicInfo(s *store.Store, name string) (map[string]any, error) {
	t, err := s.Topic(name)
	if err != nil {
		return nil, err
	}
	offs, err := s.Offsets(name)
	if err != nil {
		return nil, err
	}
	ranges := make([][2]int64, len(offs))
	for i, o := range offs {
		ranges[i] = [2]int64{o.Start, o.End}
	}
	return map[string]any{
		"name":       t.Config.Name,
		"partitions": t.Config.Partitions,
		"created_at": t.CreatedAt,
		"config":     t.Config,
		"offsets":    ranges,
	}, nil
}

// TopicCreate creates a topic (or, with if_not_exists, returns the existing one).
// Returns 1 if the topic was created, 0 if it already existed. Response: topic info.
//
//export TopicCreate
func TopicCreate(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, raw []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		var req topicCreateRequest
		if err := decode(raw, &req); err != nil {
			return nil, 0, err
		}
		_, created, err := s.CreateTopic(req.TopicConfig, req.IfNotExists)
		if err != nil {
			return nil, 0, err
		}
		info, err := topicInfo(s, req.Name)
		rc := int64(0)
		if created {
			rc = 1
		}
		return info, rc, err
	})
}

type nameRequest struct {
	Name string `msgpack:"name"`
}

// TopicInfo returns a topic's config and per-partition [start, end) offsets.
//
//export TopicInfo
func TopicInfo(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, raw []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		var req nameRequest
		if err := decode(raw, &req); err != nil {
			return nil, 0, err
		}
		info, err := topicInfo(s, req.Name)
		return info, 0, err
	})
}

// TopicList returns the topic names in order.
//
//export TopicList
func TopicList(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, _ []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		names, err := s.TopicNames()
		return names, 0, err
	})
}

// ---- log --------------------------------------------------------------------

// wireRecord is one record on the wire: [partition, timestamp_ms, attributes, key|nil, headers, value].
type wireRecord struct {
	_msgpack   struct{} `msgpack:",as_array"` //nolint:unused
	Partition  int
	Timestamp  int64
	Attributes uint8
	Key        []byte
	Headers    []byte
	Value      []byte
}

type appendRequest struct {
	Topic   string       `msgpack:"topic"`
	Records []wireRecord `msgpack:"records"`
}

// LogAppend appends a batch. Response: [[partition, offset, timestamp_ms], ...] in
// request order. Returns the number of records written.
//
//export LogAppend
func LogAppend(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, raw []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		var req appendRequest
		if err := decode(raw, &req); err != nil {
			return nil, 0, err
		}
		recs := make([]store.AppendRecord, len(req.Records))
		for i, w := range req.Records {
			recs[i] = store.AppendRecord{Partition: w.Partition, Record: store.Record{
				Timestamp: w.Timestamp, Attributes: w.Attributes,
				Key: w.Key, HasKey: w.Key != nil, Headers: w.Headers, Value: w.Value,
			}}
		}
		done, err := s.Append(req.Topic, recs)
		if err != nil {
			return nil, 0, err
		}
		resp := make([][3]int64, len(done))
		for i, a := range done {
			resp[i] = [3]int64{int64(a.Partition), a.Offset, a.Timestamp}
		}
		return resp, int64(len(done)), nil
	})
}

type pollRequest struct {
	Topic      string `msgpack:"topic"`
	Partition  int    `msgpack:"partition"`
	Offset     int64  `msgpack:"offset"`
	MaxRecords int    `msgpack:"max_records"`
	MaxBytes   int64  `msgpack:"max_bytes"`
}

// LogPoll reads from one partition. Response:
// {"start": int, "end": int, "records": [[offset, timestamp_ms, attributes, key|nil, headers, value], ...]}.
// Returns the number of records.
//
//export LogPoll
func LogPoll(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, raw []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		var req pollRequest
		if err := decode(raw, &req); err != nil {
			return nil, 0, err
		}
		if req.MaxRecords <= 0 {
			req.MaxRecords = 500
		}
		if req.MaxBytes <= 0 {
			req.MaxBytes = 8 << 20
		}
		res, err := s.Poll(req.Topic, req.Partition, req.Offset, req.MaxRecords, req.MaxBytes)
		if err != nil {
			return nil, 0, err
		}
		recs := make([][]any, len(res.Records))
		for i, r := range res.Records {
			var key any // nil unless the record has a key (an empty key stays b"")
			if r.HasKey {
				key = r.Key
				if r.Key == nil {
					key = []byte{}
				}
			}
			recs[i] = []any{r.Offset, r.Timestamp, r.Attributes, key, r.Headers, r.Value}
		}
		return map[string]any{"start": res.Start, "end": res.End, "records": recs}, int64(len(recs)), nil
	})
}
