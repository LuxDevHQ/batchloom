package main

import (
	"testing"

	"github.com/vmihailenco/msgpack/v5"
)

// The Python side sends maps for requests and arrays for records; these tests pin
// the wire format, in particular that "no key" (nil) and "empty key" (b"") differ.
func TestAppendRequestDecoding(t *testing.T) {
	raw, err := msgpack.Marshal(map[string]any{
		"topic": "t",
		"records": []any{
			[]any{-1, int64(0), uint8(1), nil, []byte{}, []byte("v1")},
			[]any{2, int64(99), uint8(0), []byte{}, nil, []byte("v2")},
			[]any{0, int64(5), uint8(2), []byte("k"), []byte{0x80}, []byte{}},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var req appendRequest
	if err := decode(raw, &req); err != nil {
		t.Fatal(err)
	}
	r := req.Records
	if len(r) != 3 || req.Topic != "t" {
		t.Fatalf("decoded %+v", req)
	}
	if r[0].Key != nil || r[0].Partition != -1 || r[0].Attributes != 1 || string(r[0].Value) != "v1" {
		t.Fatalf("record 0: %+v", r[0])
	}
	if r[1].Key == nil || len(r[1].Key) != 0 || r[1].Timestamp != 99 {
		t.Fatalf("record 1 (empty key must be non-nil): %+v", r[1])
	}
	if string(r[2].Key) != "k" || len(r[2].Headers) != 1 {
		t.Fatalf("record 2: %+v", r[2])
	}
}

func TestTopicCreateRequestInline(t *testing.T) {
	raw, _ := msgpack.Marshal(map[string]any{"name": "orders", "partitions": 3, "retention_ms": -1, "if_not_exists": true})
	var req topicCreateRequest
	if err := decode(raw, &req); err != nil {
		t.Fatal(err)
	}
	if req.Name != "orders" || req.Partitions != 3 || req.RetentionMs != -1 || !req.IfNotExists {
		t.Fatalf("decoded %+v", req)
	}
}

func TestMalformedRequestIsInvalidArgument(t *testing.T) {
	var req appendRequest
	err := decode([]byte{0xc1}, &req)
	if err == nil || err.Error()[:len("InvalidArgument")] != "InvalidArgument" {
		t.Fatalf("got %v", err)
	}
}
