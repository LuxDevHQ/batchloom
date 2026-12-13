package store

import (
	"fmt"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata" // timezone data for platforms without a zoneinfo database (Windows)
)

// Schedule computes the next time a pipeline is due.
type Schedule interface {
	// Next returns the first due time strictly after t.
	Next(t time.Time) time.Time
}

// ParseSchedule parses a schedule:
//
//   - five cron fields "minute hour day-of-month month day-of-week", each a "*", a
//     number, a range "a-b", a step "*/n" or "a-b/n", or a comma list of those;
//     months and weekdays also accept names (jan-dec, sun-sat), and 7 is Sunday;
//   - an alias: @yearly (@annually), @monthly, @weekly, @daily (@midnight), @hourly;
//   - "@every <duration>", for example "@every 90s" or "@every 15m", aligned to the
//     Unix epoch, so every process computes the same slots.
//
// Like Vixie cron, when both day-of-month and day-of-week are restricted, a day
// matches if either does. Cron times are wall-clock times in loc: a time skipped by
// a daylight-saving change does not run, and a repeated hour runs once.
func ParseSchedule(spec string, loc *time.Location) (Schedule, error) {
	spec = strings.TrimSpace(spec)
	if rest, ok := strings.CutPrefix(spec, "@every "); ok {
		d, err := time.ParseDuration(strings.TrimSpace(rest))
		if err != nil || d < time.Second {
			return nil, newErr(KindInvalidArgument, "schedule %q: @every needs a duration of at least 1s", spec)
		}
		return every{d}, nil
	}
	switch spec {
	case "@yearly", "@annually":
		spec = "0 0 1 1 *"
	case "@monthly":
		spec = "0 0 1 * *"
	case "@weekly":
		spec = "0 0 * * 0"
	case "@daily", "@midnight":
		spec = "0 0 * * *"
	case "@hourly":
		spec = "0 * * * *"
	}
	fields := strings.Fields(spec)
	if len(fields) != 5 {
		return nil, newErr(KindInvalidArgument,
			"schedule %q: want 5 fields (minute hour day-of-month month day-of-week) or an @alias", spec)
	}
	c := &cron{loc: loc}
	var err error
	specs := []struct {
		dst      *uint64
		min, max int
		names    []string
		what     string
	}{
		{&c.minute, 0, 59, nil, "minute"},
		{&c.hour, 0, 23, nil, "hour"},
		{&c.dom, 1, 31, nil, "day-of-month"},
		{&c.month, 1, 12, monthNames, "month"},
		{&c.dow, 0, 7, dayNames, "day-of-week"},
	}
	for i, f := range specs {
		if *f.dst, err = parseField(fields[i], f.min, f.max, f.names); err != nil {
			return nil, newErr(KindInvalidArgument, "schedule %q: %s field %q: %v", spec, f.what, fields[i], err)
		}
	}
	if c.dow&(1<<7) != 0 { // 7 is Sunday
		c.dow = (c.dow | 1) &^ (1 << 7)
	}
	c.domStar = fields[2] == "*" || strings.HasPrefix(fields[2], "*/")
	c.dowStar = fields[4] == "*" || strings.HasPrefix(fields[4], "*/")
	if c.domStar && fields[2] != "*" {
		c.domStar = false // "*/2" restricts the day
	}
	if c.dowStar && fields[4] != "*" {
		c.dowStar = false
	}
	return c, nil
}

var (
	monthNames = []string{"", "jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}
	dayNames   = []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}
)

func parseField(field string, min, max int, names []string) (uint64, error) {
	var bits uint64
	for _, part := range strings.Split(field, ",") {
		if part == "" {
			return 0, fmt.Errorf("empty list item")
		}
		rangePart, step := part, 1
		if r, s, ok := strings.Cut(part, "/"); ok {
			n, err := strconv.Atoi(s)
			if err != nil || n < 1 {
				return 0, fmt.Errorf("bad step %q", s)
			}
			rangePart, step = r, n
		}
		lo, hi := min, max
		switch {
		case rangePart == "*":
		case strings.Contains(rangePart, "-"):
			a, b, _ := strings.Cut(rangePart, "-")
			var err error
			if lo, err = parseValue(a, min, max, names); err != nil {
				return 0, err
			}
			if hi, err = parseValue(b, min, max, names); err != nil {
				return 0, err
			}
			if lo > hi {
				return 0, fmt.Errorf("range %q is backwards", rangePart)
			}
		default:
			v, err := parseValue(rangePart, min, max, names)
			if err != nil {
				return 0, err
			}
			lo, hi = v, v
			if step > 1 { // "5/10" means 5-max/10
				hi = max
			}
		}
		for v := lo; v <= hi; v += step {
			bits |= 1 << uint(v)
		}
	}
	return bits, nil
}

func parseValue(s string, min, max int, names []string) (int, error) {
	for i, n := range names {
		if n != "" && strings.EqualFold(s, n) {
			return i, nil
		}
	}
	v, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("%q is not a number", s)
	}
	if v < min || v > max {
		return 0, fmt.Errorf("%d is outside %d-%d", v, min, max)
	}
	return v, nil
}

type cron struct {
	minute, hour, dom, month, dow uint64
	domStar, dowStar              bool
	loc                           *time.Location
}

func (c *cron) dayMatches(t time.Time) bool {
	domOK := c.dom&(1<<uint(t.Day())) != 0
	dowOK := c.dow&(1<<uint(t.Weekday())) != 0
	switch {
	case c.domStar && c.dowStar:
		return true
	case c.domStar:
		return dowOK
	case c.dowStar:
		return domOK
	default:
		return domOK || dowOK
	}
}

func (c *cron) Next(after time.Time) time.Time {
	t := after.In(c.loc)
	// Start at the next whole minute of wall-clock time.
	t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute()+1, 0, 0, c.loc)
	limit := t.AddDate(8, 0, 0) // a schedule like "0 0 29 2 1" can be years apart
	for t.Before(limit) {
		var nt time.Time
		switch {
		case c.month&(1<<uint(t.Month())) == 0:
			nt = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, c.loc)
		case !c.dayMatches(t):
			nt = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, c.loc)
		case c.hour&(1<<uint(t.Hour())) == 0:
			nt = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, c.loc)
		case c.minute&(1<<uint(t.Minute())) == 0:
			nt = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute()+1, 0, 0, c.loc)
		default:
			if t.After(after) {
				return t
			}
			nt = time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute()+1, 0, 0, c.loc)
		}
		// A wall-clock time in a daylight-saving gap can normalize to an earlier
		// instant; always move forward, by one real minute if need be.
		if !nt.After(t) {
			nt = t.Add(time.Minute).Truncate(time.Minute)
		}
		t = nt
	}
	return time.Time{} // never (for example "0 0 31 2 *")
}

type every struct{ d time.Duration }

func (e every) Next(after time.Time) time.Time {
	n := after.UnixNano()/int64(e.d) + 1
	return time.Unix(0, n*int64(e.d)).In(after.Location())
}
