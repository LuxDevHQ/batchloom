package store

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// On-disk record layout, format v1 (DECISIONS.md D6). All integers are little-endian.
//
//	u32  length        bytes that follow this field (crc .. end of payload)
//	u32  crc           CRC32C (Castagnoli) of every byte after this field
//	u64  offset
//	i64  timestamp     milliseconds since the Unix epoch
//	u8   attributes    see Attr* constants
//	i32  key length    -1 means "no key"
//	     key
//	u32  headers length
//	     headers       opaque bytes (the Python side stores a msgpack map)
//	u32  value length
//	     value         opaque bytes
const (
	lengthFieldSize = 4
	crcFieldSize    = 4
	// fixed bytes after the length field, excluding key, headers and value contents
	fixedBodySize = crcFieldSize + 8 + 8 + 1 + 4 + 4 + 4
	// RecordOverhead is the size of a record with empty key, headers and value.
	RecordOverhead = lengthFieldSize + fixedBodySize
	// MaxRecordSize caps a single record (64 MiB) so a corrupt length field can
	// never make recovery allocate an absurd buffer.
	MaxRecordSize = 64 << 20
)

// Attribute bits. The core does not interpret them; the Python side uses them to
// remember how a value and key were encoded.
const (
	AttrValueMsgpack = 1 << 0 // value was serialized with msgpack
	AttrKeyText      = 1 << 1 // key was a str (UTF-8)
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// Record is one message in a partition log.
type Record struct {
	Offset     int64
	Timestamp  int64 // ms since epoch
	Attributes uint8
	Key        []byte // nil means no key
	HasKey     bool
	Headers    []byte
	Value      []byte
}

func (r *Record) encodedSize() int {
	return RecordOverhead + len(r.Key) + len(r.Headers) + len(r.Value)
}

// appendEncoded appends the on-disk form of r to dst.
func appendEncoded(dst []byte, r *Record) []byte {
	size := r.encodedSize()
	start := len(dst)
	dst = append(dst, make([]byte, size)...)
	b := dst[start:]
	le := binary.LittleEndian
	le.PutUint32(b[0:], uint32(size-lengthFieldSize))
	p := 8 // after length and crc
	le.PutUint64(b[p:], uint64(r.Offset))
	p += 8
	le.PutUint64(b[p:], uint64(r.Timestamp))
	p += 8
	b[p] = r.Attributes
	p++
	if r.HasKey {
		le.PutUint32(b[p:], uint32(len(r.Key)))
	} else {
		le.PutUint32(b[p:], 0xFFFFFFFF) // -1
	}
	p += 4
	p += copy(b[p:], r.Key)
	le.PutUint32(b[p:], uint32(len(r.Headers)))
	p += 4
	p += copy(b[p:], r.Headers)
	le.PutUint32(b[p:], uint32(len(r.Value)))
	p += 4
	copy(b[p:], r.Value)
	le.PutUint32(b[4:], crc32.Checksum(b[8:], castagnoli))
	return dst
}

var errCorrupt = errors.New("corrupt record")

// decodeBody parses the bytes after the length field (crc .. end). It verifies the
// CRC and every inner length. The returned slices alias body.
func decodeBody(body []byte) (Record, error) {
	var r Record
	if len(body) < fixedBodySize {
		return r, errCorrupt
	}
	le := binary.LittleEndian
	if le.Uint32(body[0:]) != crc32.Checksum(body[4:], castagnoli) {
		return r, errCorrupt
	}
	p := 4
	r.Offset = int64(le.Uint64(body[p:]))
	p += 8
	r.Timestamp = int64(le.Uint64(body[p:]))
	p += 8
	r.Attributes = body[p]
	p++
	keyLen := int32(le.Uint32(body[p:]))
	p += 4
	if keyLen >= 0 {
		if int(keyLen) > len(body)-p {
			return r, errCorrupt
		}
		r.HasKey = true
		r.Key = body[p : p+int(keyLen)]
		p += int(keyLen)
	} else if keyLen != -1 {
		return r, errCorrupt
	}
	if len(body)-p < 4 {
		return r, errCorrupt
	}
	hl := int(le.Uint32(body[p:]))
	p += 4
	if hl > len(body)-p {
		return r, errCorrupt
	}
	r.Headers = body[p : p+hl]
	p += hl
	if len(body)-p < 4 {
		return r, errCorrupt
	}
	vl := int(le.Uint32(body[p:]))
	p += 4
	if vl != len(body)-p {
		return r, errCorrupt
	}
	r.Value = body[p:]
	return r, nil
}
