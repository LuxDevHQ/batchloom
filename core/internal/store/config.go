package store

import (
	"regexp"
	"time"
)

// TopicConfig is the per-topic configuration stored in meta.db.
// Zero values mean "use the default"; -1 means "unlimited" for the retention fields.
type TopicConfig struct {
	Name               string `json:"name" msgpack:"name"`
	Partitions         int    `json:"partitions" msgpack:"partitions"`
	SegmentBytes       int64  `json:"segment_bytes" msgpack:"segment_bytes"`
	SegmentMs          int64  `json:"segment_ms" msgpack:"segment_ms"`
	RetentionMs        int64  `json:"retention_ms" msgpack:"retention_ms"`
	RetentionBytes     int64  `json:"retention_bytes" msgpack:"retention_bytes"`
	IndexIntervalBytes int64  `json:"index_interval_bytes" msgpack:"index_interval_bytes"`
}

const (
	DefaultPartitions         = 1
	DefaultSegmentBytes       = 64 << 20
	DefaultSegmentMs          = int64(7 * 24 * time.Hour / time.Millisecond)
	DefaultRetentionMs        = int64(7 * 24 * time.Hour / time.Millisecond)
	DefaultRetentionBytes     = -1
	DefaultIndexIntervalBytes = 4096

	MaxPartitions = 1024
	// MinSegmentBytes keeps tests able to force rolls while preventing a file per record.
	MinSegmentBytes = 1024
	// MaxSegmentBytes keeps file positions within the index's 32-bit field.
	MaxSegmentBytes = 1 << 31
)

var topicNameRe = regexp.MustCompile(`^[A-Za-z0-9._-]{1,200}$`)

// withDefaults fills zero fields and validates the result.
func (c TopicConfig) withDefaults() (TopicConfig, error) {
	if !topicNameRe.MatchString(c.Name) || c.Name == "." || c.Name == ".." {
		return c, newErr(KindInvalidArgument,
			"invalid topic name %q: use 1-200 characters from A-Z a-z 0-9 . _ -", c.Name)
	}
	if c.Partitions == 0 {
		c.Partitions = DefaultPartitions
	}
	if c.Partitions < 1 || c.Partitions > MaxPartitions {
		return c, newErr(KindInvalidArgument, "partitions must be between 1 and %d, got %d", MaxPartitions, c.Partitions)
	}
	if c.SegmentBytes == 0 {
		c.SegmentBytes = DefaultSegmentBytes
	}
	if c.SegmentBytes < MinSegmentBytes || c.SegmentBytes > MaxSegmentBytes {
		return c, newErr(KindInvalidArgument, "segment_bytes must be between %d and %d, got %d",
			MinSegmentBytes, int64(MaxSegmentBytes), c.SegmentBytes)
	}
	if c.SegmentMs == 0 {
		c.SegmentMs = DefaultSegmentMs
	}
	if c.RetentionMs == 0 {
		c.RetentionMs = DefaultRetentionMs
	}
	if c.RetentionBytes == 0 {
		c.RetentionBytes = DefaultRetentionBytes
	}
	if c.IndexIntervalBytes == 0 {
		c.IndexIntervalBytes = DefaultIndexIntervalBytes
	}
	for name, v := range map[string]int64{
		"segment_ms": c.SegmentMs, "retention_ms": c.RetentionMs,
		"retention_bytes": c.RetentionBytes, "index_interval_bytes": c.IndexIntervalBytes,
	} {
		if v < -1 || (v == -1 && (name == "index_interval_bytes")) {
			return c, newErr(KindInvalidArgument, "%s must be positive or -1 (unlimited), got %d", name, v)
		}
	}
	return c, nil
}
