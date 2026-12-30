package storage

import (
	"fmt"
	"log"
	"math/bits"
	"strconv"
	"strings"
	"time"
)

// Six fields, including seconds. A set bit denotes an allowed civil value.
// Distinguish a wildcard from a full range for the two day fields.
type cronSchedule struct {
	location                                  *time.Location
	every                                     time.Duration
	second, minute, hour, day, month, weekday uint64
	eitherDay                                 bool
}

type cronField struct {
	name        string
	first, last int
	names       []string
}

var cronFields = [...]cronField{
	{"second", 0, 59, nil},
	{"minute", 0, 59, nil},
	{"hour", 0, 23, nil},
	{"day of month", 1, 31, nil},
	{"month", 1, 12, []string{"jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"}},
	{"day of week", 0, 6, []string{"sun", "mon", "tue", "wed", "thu", "fri", "sat"}},
}

func (f cronField) number(text string) int {
	for i, name := range f.names {
		if strings.EqualFold(name, text) {
			return f.first + i
		}
	}
	n, err := strconv.Atoi(text)
	if err != nil || n < f.first || n > f.last {
		return -1
	}
	return n
}

func (f cronField) parse(text string) (mask uint64, wild bool, err error) {
	for part := range strings.SplitSeq(text, ",") {
		span, stride, stepped := strings.Cut(part, "/")
		step := 1
		if stepped {
			n, err := strconv.Atoi(stride)
			if err != nil || n <= 0 {
				return 0, false, fmt.Errorf("invalid %s step %q", f.name, stride)
			}
			step = min(n, f.last+1)
		}
		lo, hi := f.first, f.last
		if span == "*" || span == "?" {
			wild = wild || step == 1
		} else {
			start, end, ranged := strings.Cut(span, "-")
			lo = f.number(start)
			if ranged {
				hi = f.number(end)
			} else if !stepped {
				hi = lo
			}
			if lo < 0 || hi < lo {
				return 0, false, fmt.Errorf("invalid %s %q", f.name, span)
			}
		}
		for n := lo; n <= hi; n += step {
			mask |= 1 << n
		}
	}
	return mask, wild, nil
}

func parseJobCronSchedule(job *CatalogJob) (cronSchedule, error) {
	spec, err := parseCron(strings.TrimSpace(job.CronExpr), job.Timezone)
	if err != nil {
		return cronSchedule{}, fmt.Errorf("invalid CRON expression %q: %w", job.CronExpr, err)
	}
	return spec, nil
}

func parseCron(expr, zone string) (cronSchedule, error) {
	var s cronSchedule
	explicit := strings.HasPrefix(expr, "TZ=") || strings.HasPrefix(expr, "CRON_TZ=")
	if explicit {
		prefix, rest, ok := strings.Cut(expr, " ")
		_, zone, _ = strings.Cut(prefix, "=")
		if !ok || zone == "" {
			return s, fmt.Errorf("expected timezone and schedule")
		}
		expr = strings.TrimSpace(rest)
	}
	loc, err := time.LoadLocation(zone)
	if err != nil {
		if explicit {
			return s, err
		}
		log.Printf("Invalid job timezone %q, using UTC", zone)
		loc = time.UTC
	}
	s.location = loc
	if delay, ok := strings.CutPrefix(expr, "@every "); ok {
		d, err := time.ParseDuration(delay)
		if err != nil {
			return s, err
		}
		s.every = max(time.Second, d.Truncate(time.Second))
		return s, nil
	}
	switch expr {
	case "@yearly", "@annually":
		expr = "0 0 0 1 1 *"
	case "@monthly":
		expr = "0 0 0 1 * *"
	case "@weekly":
		expr = "0 0 0 * * 0"
	case "@daily", "@midnight":
		expr = "0 0 0 * * *"
	case "@hourly":
		expr = "0 0 * * * *"
	}
	fields := strings.Fields(expr)
	if len(fields) != len(cronFields) {
		return s, fmt.Errorf("expected six fields including seconds, got %d", len(fields))
	}
	targets := [...]*uint64{&s.second, &s.minute, &s.hour, &s.day, &s.month, &s.weekday}
	var wildcard [6]bool
	for i, f := range cronFields {
		*targets[i], wildcard[i], err = f.parse(fields[i])
		if err != nil {
			return s, err
		}
	}
	s.eitherDay = !wildcard[3] && !wildcard[5]
	return s, nil
}

// Find the next matching wall time within a zone interval. At an offset
// change restart on the transition itself, so gaps and repeated hours are
// handled in chronological order, including non-hour DST changes.
func (s cronSchedule) Next(after time.Time) time.Time {
	if s.every > 0 {
		return after.Truncate(time.Second).Add(s.every)
	}
	loc := s.location
	if loc == time.Local {
		loc = after.Location()
	}
	t := after.Truncate(time.Second).Add(time.Second).In(loc)
	lastYear := t.Year() + 5
	for t.Year() <= lastYear {
		h, m, sec := t.Clock()
		day := s.day&(1<<t.Day()) != 0
		weekday := s.weekday&(1<<t.Weekday()) != 0
		matches := day && weekday || s.eitherDay && (day || weekday)
		var skip int
		switch {
		case s.month&(1<<t.Month()) == 0 || !matches:
			skip = 86400 - h*3600 - m*60 - sec
		case s.hour&(1<<h) == 0:
			skip = min(24-h, bits.TrailingZeros64(s.hour>>h))*3600 - m*60 - sec
		case s.minute&(1<<m) == 0:
			skip = min(60-m, bits.TrailingZeros64(s.minute>>m))*60 - sec
		case s.second&(1<<sec) == 0:
			skip = min(60-sec, bits.TrailingZeros64(s.second>>sec))
		default:
			return t.In(after.Location())
		}
		next := t.Add(time.Duration(skip) * time.Second)
		if _, end := t.ZoneBounds(); end.After(t) && end.Before(next) {
			next = end
		}
		t = next
	}
	return time.Time{}
}
