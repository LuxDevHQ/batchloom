package store

import (
	"testing"
	"time"
)

func mustSchedule(t *testing.T, spec string, loc *time.Location) Schedule {
	t.Helper()
	s, err := ParseSchedule(spec, loc)
	if err != nil {
		t.Fatalf("ParseSchedule(%q): %v", spec, err)
	}
	return s
}

func TestCronNext(t *testing.T) {
	utc := time.UTC
	base := time.Date(2026, 12, 13, 10, 17, 30, 0, utc) // a Sunday
	cases := []struct{ spec, want string }{
		{"* * * * *", "2026-12-13T10:18:00Z"},
		{"0 * * * *", "2026-12-13T11:00:00Z"},
		{"@hourly", "2026-12-13T11:00:00Z"},
		{"*/15 * * * *", "2026-12-13T10:30:00Z"},
		{"5/20 * * * *", "2026-12-13T10:25:00Z"},
		{"0 9-17/4 * * *", "2026-12-13T13:00:00Z"},
		{"30 2 * * *", "2026-12-14T02:30:00Z"},
		{"@daily", "2026-12-14T00:00:00Z"},
		{"0 0 * * mon", "2026-12-14T00:00:00Z"},
		{"0 0 * * 7", "2026-12-20T00:00:00Z"}, // 7 = Sunday
		{"0 0 * * SUN", "2026-12-20T00:00:00Z"},
		{"@weekly", "2026-12-20T00:00:00Z"},
		{"0 0 1 * *", "2027-01-01T00:00:00Z"},
		{"@monthly", "2027-01-01T00:00:00Z"},
		{"@yearly", "2027-01-01T00:00:00Z"},
		{"0 12 1 jun *", "2027-06-01T12:00:00Z"},
		{"0 0 29 2 *", "2028-02-29T00:00:00Z"},
		{"0 0 13 * fri", "2026-12-18T00:00:00Z"}, // dom OR dow: Friday 18th comes first
		{"1,2,3 0 * * *", "2026-12-14T00:01:00Z"},
		{"@every 15m", "2026-12-13T10:30:00Z"},
		{"@every 1h", "2026-12-13T11:00:00Z"},
	}
	for _, c := range cases {
		got := mustSchedule(t, c.spec, utc).Next(base).UTC().Format(time.RFC3339)
		if got != c.want {
			t.Errorf("%q: next after %s = %s, want %s", c.spec, base.Format(time.RFC3339), got, c.want)
		}
	}
	if got := mustSchedule(t, "0 0 31 2 *", utc).Next(base); !got.IsZero() {
		t.Errorf("Feb 31 should never run, got %v", got)
	}
}

func TestCronTimezoneAndDST(t *testing.T) {
	nairobi, _ := time.LoadLocation("Africa/Nairobi")
	s := mustSchedule(t, "0 9 * * *", nairobi)
	got := s.Next(time.Date(2026, 12, 13, 7, 0, 0, 0, time.UTC)) // 10:00 Nairobi
	if want := time.Date(2026, 12, 14, 6, 0, 0, 0, time.UTC); !got.Equal(want) {
		t.Fatalf("Nairobi 09:00 = %v, want %v", got.UTC(), want)
	}
	ny, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	// 2026-03-08: 02:00-03:00 does not exist in New York; a 02:30 job skips that day.
	s = mustSchedule(t, "30 2 * * *", ny)
	got = s.Next(time.Date(2026, 3, 7, 12, 0, 0, 0, ny))
	if got.Day() != 9 || got.Hour() != 2 || got.Minute() != 30 {
		t.Fatalf("spring forward: %v", got)
	}
	// 2026-11-01: 01:00-02:00 happens twice; a 01:30 job runs once.
	s = mustSchedule(t, "30 1 * * *", ny)
	first := s.Next(time.Date(2026, 11, 1, 0, 0, 0, 0, ny))
	second := s.Next(first)
	if first.Day() != 1 || second.Day() != 2 {
		t.Fatalf("fall back: %v then %v", first, second)
	}
}

func TestCronRejectsBadSpecs(t *testing.T) {
	for _, spec := range []string{
		"", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *", "* * 0 * *", "* * * 13 *",
		"* * * * 8", "*/0 * * * *", "5-1 * * * *", "a * * * *", ",1 * * * *", "@every 10ms", "@every soon",
		"@sometimes",
	} {
		if _, err := ParseSchedule(spec, time.UTC); KindOf(err) != KindInvalidArgument {
			t.Errorf("%q: got %v, want InvalidArgument", spec, err)
		}
	}
}
