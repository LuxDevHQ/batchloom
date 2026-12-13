package main

/*
#include <stdlib.h>
*/
import "C"

import (
	"unsafe"

	"github.com/LuxDevHQ/batchloom/core/internal/store"
)

// Scheduler exports (D10). Requests and responses are msgpack maps whose keys are the
// struct tags of the store types.

func storeCall[Req any](h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t,
	fn func(s *store.Store, req Req) (any, error)) C.longlong {
	return call(h, in, inLen, out, outLen, func(h int64, raw []byte) (any, int64, error) {
		s, err := getStore(h)
		if err != nil {
			return nil, 0, err
		}
		var req Req
		if len(raw) > 0 {
			if err := decode(raw, &req); err != nil {
				return nil, 0, err
			}
		}
		resp, err := fn(s, req)
		return resp, 0, err
	})
}

type registerRequest struct {
	Pipelines []store.PipelineDef `msgpack:"pipelines"`
}

// SchedulerRegister stores pipeline definitions. Request {pipelines: [...]}.
//
//export SchedulerRegister
func SchedulerRegister(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, req registerRequest) (any, error) {
		return nil, s.RegisterPipelines(req.Pipelines)
	})
}

// SchedulerTick creates due runs, renews and expires leases, and claims task runs.
//
//export SchedulerTick
func SchedulerTick(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, req store.TickRequest) (any, error) {
		return s.Tick(req)
	})
}

// TaskDone records the outcome of one attempt. Response {accepted}.
//
//export TaskDone
func TaskDone(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, req store.TaskDoneRequest) (any, error) {
		ok, err := s.TaskDone(req)
		return map[string]any{"accepted": ok}, err
	})
}

type triggerRequest struct {
	Pipeline  string `msgpack:"pipeline"`
	Kind      string `msgpack:"kind"`
	LogicalMs int64  `msgpack:"logical_ms"`
	Params    []byte `msgpack:"params"`
	Dedupe    string `msgpack:"dedupe"`
}

// RunTrigger starts a run now. Response {id, created}.
//
//export RunTrigger
func RunTrigger(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, req triggerRequest) (any, error) {
		id, created, err := s.TriggerRun(req.Pipeline, req.Kind, req.LogicalMs, req.Params, req.Dedupe)
		return map[string]any{"id": id, "created": created}, err
	})
}

// RunsList returns runs, newest first. Request is a RunFilter.
//
//export RunsList
func RunsList(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, req store.RunFilter) (any, error) {
		return s.ListRuns(req)
	})
}

type resultRequest struct {
	RunID int64  `msgpack:"run_id"`
	Node  string `msgpack:"node"`
}

// RunResult returns a finished task's stored result {serializer, data}.
//
//export RunResult
func RunResult(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, req resultRequest) (any, error) {
		return s.TaskResult(req.RunID, req.Node)
	})
}

// PipelineList returns the registered pipelines.
//
//export PipelineList
func PipelineList(h C.longlong, in unsafe.Pointer, inLen C.size_t, out *unsafe.Pointer, outLen *C.size_t) C.longlong {
	return storeCall(h, in, inLen, out, outLen, func(s *store.Store, _ struct{}) (any, error) {
		return s.ListPipelines()
	})
}
