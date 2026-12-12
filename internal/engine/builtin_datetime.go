// Date and time functions, and the parsers behind them. Formats are accepted
// explicitly rather than guessed, so an unparseable value is an error instead of
// a silently wrong date.
package engine

import (
	"fmt"
	"math"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

type fixedDateTime struct {
	year                             uint16
	month, day, hour, minute, second uint8
	nanosecond                       uint32
}

func (d fixedDateTime) time() time.Time {
	return time.Date(int(d.year), time.Month(d.month), int(d.day), int(d.hour), int(d.minute), int(d.second), int(d.nanosecond), time.UTC)
}

func parseTimeFixedDigits(s string) (time.Time, bool) {
	return parseFixedTimestamp(s, nil)
}

func parseFixedDateTime(s string) (fixedDateTime, bool) {
	var fields fixedDateTime
	_, ok := parseFixedTimestamp(s, &fields)
	return fields, ok
}

// parseFixedTimestamp parses the fixed-width layouts "2006-01-02 15:04:05",
// "2006-01-02T15:04:05" and "2006-01-02", including fractional seconds
// and RFC3339 UTC timestamps, directly without going through
// time.Parse's layout interpreter. Timestamp columns in analytical/RAG
// queries (RECENCY_SCORE, RAG_HYBRID_SCORE, date functions) are parsed once
// per row, and time.Parse's generality made it a top-3 CPU cost in such
// scans; direct digit slicing is ~15x cheaper. Returns ok=false for
// anything that does not match exactly — including out-of-range components,
// which time.Date would silently normalize (e.g. month 13 → January) where
// time.Parse reports an error — so callers fall back to the general path
// and error behavior is unchanged. A caller that supplies fields receives
// the validated components directly, without constructing a time.Time.
func parseFixedTimestamp(s string, fields *fixedDateTime) (time.Time, bool) {
	// SQL timestamps may include a fractional second. Validate every digit,
	// truncating beyond nanoseconds just like time.Parse. Restrict the optional
	// Z suffix to RFC3339's T separator; SQL space-separated timestamps with Z
	// were not accepted by the fallback layouts.
	var nanos int
	if len(s) > 19 {
		end := len(s)
		// Numeric zones use time.Parse's optimized RFC3339 implementation.
		if end >= 25 && (s[end-6] == '+' || s[end-6] == '-') {
			return time.Time{}, false
		}
		if s[end-1] == 'Z' {
			if s[10] != 'T' {
				return time.Time{}, false
			}
			end--
		}
		if end > 19 {
			if (s[19] != '.' && s[19] != ',') || end == 20 {
				return time.Time{}, false
			}
			scale := 100000000
			for i := 20; i < end; i++ {
				digit := s[i] - '0'
				if digit > 9 {
					return time.Time{}, false
				}
				nanos += int(digit) * scale
				scale /= 10
			}
		}
		s = s[:19]
	}
	digit2 := func(i int) (int, bool) {
		c0, c1 := s[i]-'0', s[i+1]-'0'
		if c0 > 9 || c1 > 9 {
			return 0, false
		}
		return int(c0)*10 + int(c1), true
	}
	if len(s) != 10 && len(s) != 19 {
		return time.Time{}, false
	}
	if s[4] != '-' || s[7] != '-' {
		return time.Time{}, false
	}
	yHi, ok1 := digit2(0)
	yLo, ok2 := digit2(2)
	m, ok3 := digit2(5)
	d, ok4 := digit2(8)
	if !ok1 || !ok2 || !ok3 || !ok4 {
		return time.Time{}, false
	}
	y := yHi*100 + yLo
	var hh, mm, ss int
	if len(s) == 19 {
		if (s[10] != ' ' && s[10] != 'T') || s[13] != ':' || s[16] != ':' {
			return time.Time{}, false
		}
		var ok5, ok6, ok7 bool
		hh, ok5 = digit2(11)
		mm, ok6 = digit2(14)
		ss, ok7 = digit2(17)
		if !ok5 || !ok6 || !ok7 || hh > 23 || mm > 59 || ss > 59 {
			return time.Time{}, false
		}
	}
	if m < 1 || m > 12 || d < 1 || d > 31 {
		return time.Time{}, false
	}
	// Check month bounds before construction, avoiding a calendar conversion
	// back from time.Time merely to detect normalization of invalid dates.
	lastDay := 31
	switch m {
	case 2:
		lastDay = 28
		if gregorianLeap(y) {
			lastDay++
		}
	case 4, 6, 9, 11:
		lastDay = 30
	}
	if d > lastDay {
		return time.Time{}, false
	}
	if fields == nil {
		return time.Date(y, time.Month(m), d, hh, mm, ss, nanos, time.UTC), true
	}
	*fields = fixedDateTime{
		year: uint16(y), month: uint8(m), day: uint8(d),
		hour: uint8(hh), minute: uint8(mm), second: uint8(ss), nanosecond: uint32(nanos),
	}
	return time.Time{}, true
}

func parseTimeValue(val any) (time.Time, error) {
	if val == nil {
		return time.Time{}, fmt.Errorf("cannot parse nil as time")
	}

	switch v := val.(type) {
	case time.Time:
		return v, nil
	case string:
		if t, ok := parseTimeFixedDigits(v); ok {
			return t, nil
		}
		// Keep the length-specific acceptance rules below: for example, a
		// ten-character clock with a fraction was only tried as a date.
		switch len(v) {
		case 5, 8:
			if t, ok := parseClockFixedDigits(v); ok {
				return t, nil
			}
		case 16:
			if v[10] == ' ' {
				if date, ok := parseTimeFixedDigits(v[:10]); ok {
					if clock, ok := parseClockFixedDigits(v[11:]); ok {
						return date.Add(time.Duration(clock.Hour())*time.Hour + time.Duration(clock.Minute())*time.Minute), nil
					}
				}
			}
		case 10, 19:
		default:
			if t, ok := parseClockFixedDigits(v); ok {
				return t, nil
			}
		}
		// Select candidate formats by string length to avoid trying all formats on every call.
		var formats []string
		switch len(v) {
		case 5: // "15:04"
			formats = []string{"15:04"}
		case 8: // "15:04:05"
			formats = []string{"15:04:05"}
		case 10: // "2006-01-02"
			formats = []string{"2006-01-02"}
		case 16: // "2006-01-02 15:04"
			formats = []string{"2006-01-02 15:04"}
		case 19: // "2006-01-02 15:04:05" or "2006-01-02T15:04:05"
			formats = []string{"2006-01-02 15:04:05", "2006-01-02T15:04:05"}
		default: // RFC3339 with timezone and other variants
			formats = []string{time.RFC3339, "2006-01-02 15:04:05", "2006-01-02T15:04:05", "2006-01-02 15:04", "2006-01-02", "15:04:05", "15:04"}
		}

		for _, format := range formats {
			if t, err := time.Parse(format, v); err == nil {
				return t, nil
			}
		}
		return time.Time{}, fmt.Errorf("cannot parse '%s' as time", v)
	default:
		return time.Time{}, fmt.Errorf("cannot convert %T to time", val)
	}
}

// parseClockFixedDigits handles only fixed-width clock fields. Its caller
// decides which layouts are valid; the datetime family does not accept a bare
// clock. The fallback retains time.Parse's variable-width hour handling.
func parseClockFixedDigits(s string) (time.Time, bool) {
	if len(s) != 5 && len(s) < 8 {
		return time.Time{}, false
	}
	if s[2] != ':' {
		return time.Time{}, false
	}
	digit2 := func(i int) (int, bool) {
		a, b := s[i]-'0', s[i+1]-'0'
		return int(a)*10 + int(b), a <= 9 && b <= 9
	}
	hour, hourOK := digit2(0)
	minute, minuteOK := digit2(3)
	if !hourOK || !minuteOK || hour > 23 || minute > 59 {
		return time.Time{}, false
	}
	var second, nanos int
	if len(s) >= 8 {
		if s[5] != ':' {
			return time.Time{}, false
		}
		var secondOK bool
		second, secondOK = digit2(6)
		if !secondOK || second > 59 {
			return time.Time{}, false
		}
		if len(s) > 8 {
			if len(s) == 9 || s[8] != '.' && s[8] != ',' {
				return time.Time{}, false
			}
			scale := 100000000
			for i := 9; i < len(s); i++ {
				digit := s[i] - '0'
				if digit > 9 {
					return time.Time{}, false
				}
				nanos += int(digit) * scale
				scale /= 10
			}
		}
	}
	return time.Date(0, time.January, 1, hour, minute, second, nanos, time.UTC), true
}

// ───────────────── the SQLite date/time function family ──────────────────────
//
// DATE, TIME, DATETIME, JULIANDAY, UNIXEPOCH and STRFTIME all share one
// calling convention in SQLite: an optional time value (defaulting to 'now'),
// followed by any number of *modifiers* — '+1 day', 'start of month', 'utc',
// 'weekday 0' and so on. This engine implements the time value and none of the
// modifiers, and the three helpers below make that boundary explicit at every
// entry point instead of per function.
//
// Timezone note: SQLite's 'now' and its rendering are UTC unless the
// 'localtime' modifier is given. Here 'now' is the local wall clock, because
// every other clock in this engine already is — NOW(), GETDATE(),
// CURRENT_TIMESTAMP, CURRENT_DATE and TODAY use the statement clock and keep its
// location. Having datetime('now') disagree with CURRENT_TIMESTAMP inside the
// same query would be a worse surprise than disagreeing with sqlite3 on a
// machine that is not set to UTC, so the family follows the engine.

// rejectDateModifiers errors when a SQLite date/time function is handed
// modifier arguments beyond its time value.
//
// Erroring is the point. evalDate used to read args[0] and return, so
// date('2024-01-01', '+1 day') answered "2024-01-01": a plausible-looking
// wrong date, which is strictly worse than no answer, because nothing in the
// result hints that a day was meant to be added. The modifier language is not
// implemented here; DATE_ADD/DATE_SUB (which take an ISO 8601 duration or an
// interval/unit pair) are this engine's date arithmetic.
func rejectDateModifiers(fn string, args []Expr, accepted int) error {
	if len(args) <= accepted {
		return nil
	}
	return fmt.Errorf("%s: date/time modifiers are not supported (%d extra argument(s) given); "+
		"use DATE_ADD/DATE_SUB for date arithmetic", fn, len(args)-accepted)
}

// parseSQLiteTimeValue parses one time value of the SQLite date/time family:
// parseDateTime, plus SQLite's 'now' literal. 'now' is matched
// case-insensitively and after trimming, the way SQLite treats it, and only in
// this family — parseDateTime itself is shared with YEAR/MONTH/DATEDIFF/
// OVERLAPS and others where a bare 'now' string is far more likely to be
// malformed data than an intentional clock read.
func parseSQLiteTimeValue(env ExecEnv, val any) (time.Time, error) {
	if s, ok := val.(string); ok && strings.EqualFold(strings.TrimSpace(s), "now") {
		return envNow(env), nil
	}
	return parseDateTime(val)
}

// sqliteTimeArg resolves the time value at args[valueIdx] — or 'now' when the
// argument is absent — and rejects anything after it as an unsupported
// modifier. valueIdx is 0 for DATE/TIME/DATETIME/JULIANDAY/UNIXEPOCH and 1 for
// STRFTIME, whose first argument is the format string.
func sqliteTimeArg(env ExecEnv, fn string, args []Expr, valueIdx int, row Row) (time.Time, bool, error) {
	if err := rejectDateModifiers(fn, args, valueIdx+1); err != nil {
		return time.Time{}, false, err
	}
	if len(args) <= valueIdx {
		return envNow(env), false, nil
	}
	val, err := evalExpr(env, args[valueIdx], row)
	if err != nil {
		return time.Time{}, false, err
	}
	if val == nil {
		return time.Time{}, true, nil
	}
	t, err := parseSQLiteTimeValue(env, val)
	return t, false, err
}

func evalStrftime(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) < 1 {
		return nil, fmt.Errorf("STRFTIME expects at least 1 argument: (format[, datetime])")
	}
	if err := rejectDateModifiers("STRFTIME", args, 2); err != nil {
		return nil, err
	}
	formatVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if formatVal == nil {
		return nil, nil
	}
	format := valueText(formatVal)

	t, null, err := sqliteTimeArg(env, "STRFTIME", args, 1, row)
	if err != nil || null {
		return nil, err
	}
	formatted, ok := strftimeFormat(t, format)
	if !ok {
		return nil, nil
	}
	return formatted, nil
}

func evalDate(env ExecEnv, args []Expr, row Row) (any, error) {
	if err := rejectDateModifiers("DATE", args, 1); err != nil {
		return nil, err
	}
	if len(args) == 0 {
		return envNow(env).Format("2006-01-02"), nil
	}
	val, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	return dateTextValue(env, val)
}

func dateTextValue(env ExecEnv, val any) (any, error) {
	if val == nil {
		return nil, nil
	}
	var t time.Time
	var err error
	if text, ok := val.(string); ok {
		if _, valid := parseFixedDateTime(text); valid {
			if len(text) == 10 {
				return val, nil
			}
			if len(text) > 4096 {
				return strings.Clone(text[:10]), nil
			}
			return text[:10], nil
		}
		if strings.EqualFold(strings.TrimSpace(text), "now") {
			t = envNow(env)
		} else {
			t, err = parseDateTimeFallback(text)
		}
	} else {
		t, err = parseDateTime(val)
	}
	if err != nil {
		return nil, err
	}
	return t.Format("2006-01-02"), nil
}

func evalTime(env ExecEnv, args []Expr, row Row) (any, error) {
	t, null, err := sqliteTimeArg(env, "TIME", args, 0, row)
	if err != nil || null {
		return nil, err
	}
	return t.Format("15:04:05"), nil
}

// evalDatetime implements SQLite's datetime(): "YYYY-MM-DD HH:MM:SS" text, not
// a time.Time. The distinction matters — NOW() and DATE_ADD() in this engine
// return time.Time values, which render with Go's full nanosecond-and-zone
// form; a caller writing datetime(...) is asking for SQLite's fixed-width
// rendering and gets exactly that.
func evalDatetime(env ExecEnv, args []Expr, row Row) (any, error) {
	t, null, err := sqliteTimeArg(env, "DATETIME", args, 0, row)
	if err != nil || null {
		return nil, err
	}
	return t.Format("2006-01-02 15:04:05"), nil
}

// unixEpochJulianDay is the Julian Day Number of 1970-01-01T00:00:00Z. Julian
// days start at noon UT, hence the .5.
const unixEpochJulianDay = 2440587.5

// evalJulianday implements SQLite's julianday(): the number of days since noon
// UT on 24 November 4714 BC, as a float.
//
// Seconds and nanoseconds are scaled separately rather than going through
// UnixNano, which overflows int64 outside roughly 1678–2262 — a range
// julianday() itself has no trouble with, and quietly wrapping would turn a
// far-future date into a far-past one.
func evalJulianday(env ExecEnv, args []Expr, row Row) (any, error) {
	t, null, err := sqliteTimeArg(env, "JULIANDAY", args, 0, row)
	if err != nil || null {
		return nil, err
	}
	const secondsPerDay = 86400.0
	return float64(t.Unix())/secondsPerDay +
		float64(t.Nanosecond())/(secondsPerDay*1e9) + unixEpochJulianDay, nil
}

// evalUnixepoch implements SQLite's unixepoch(): whole seconds since the Unix
// epoch, as an integer. Returned as int64 so it lands in an INT column and
// compares as a number rather than as text.
func evalUnixepoch(env ExecEnv, args []Expr, row Row) (any, error) {
	t, null, err := sqliteTimeArg(env, "UNIXEPOCH", args, 0, row)
	if err != nil || null {
		return nil, err
	}
	return t.Unix(), nil
}

// Both evaluators share validation, NULL propagation and calendar extraction;
// raw calls can evaluate their operand without creating argument wrappers.
func evalDateComponent(name string, args []Expr, eval func(Expr) (any, error)) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("%s expects 1 argument", name)
	}
	value, err := eval(args[0])
	if err != nil || value == nil {
		return nil, err
	}
	part, err := dateComponentInt(name, value)
	if err != nil {
		return nil, err
	}
	return part, nil
}

func dateComponentInt(name string, value any) (int, error) {
	var date time.Time
	var err error
	if text, ok := value.(string); ok {
		if fields, valid := parseFixedDateTime(text); valid {
			switch name {
			case "YEAR":
				return int(fields.year), nil
			case "MONTH":
				return int(fields.month), nil
			case "DAY":
				return int(fields.day), nil
			case "HOUR":
				return int(fields.hour), nil
			case "MINUTE":
				return int(fields.minute), nil
			case "SECOND":
				return int(fields.second), nil
			case "QUARTER":
				return (int(fields.month)-1)/3 + 1, nil
			}
			date = fields.time()
		} else {
			date, err = parseDateTimeFallback(text)
		}
	} else {
		date, err = parseDateTime(value)
	}
	if err != nil {
		return 0, err
	}
	switch name {
	case "YEAR":
		return date.Year(), nil
	case "MONTH":
		return int(date.Month()), nil
	case "DAY":
		return date.Day(), nil
	case "HOUR":
		return date.Hour(), nil
	case "MINUTE":
		return date.Minute(), nil
	case "SECOND":
		return date.Second(), nil
	case "DAYOFWEEK":
		return int(date.Weekday()) + 1, nil
	case "ISODOW":
		return (int(date.Weekday())+6)%7 + 1, nil
	case "DAYOFYEAR":
		return date.YearDay(), nil
	case "WEEKOFYEAR":
		_, week := date.ISOWeek()
		return week, nil
	case "QUARTER":
		return (int(date.Month())-1)/3 + 1, nil
	}
	return 0, fmt.Errorf("unknown date component %q", name)
}

func evalYear(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("YEAR", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalMonth(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("MONTH", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalDay(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("DAY", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalHour(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("HOUR", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalMinute(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("MINUTE", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalSecond(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("SECOND", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

// parseDateTime tries to parse a value as a time.Time
// parseDateTimeFallbackFormats is a package-level var so parseDateTime's slow
// path doesn't allocate a fresh 6-element []string on every call it needs
// (previously every call, since the fast path below did not exist yet).
var parseDateTimeFallbackFormats = []string{
	time.RFC3339,
	"2006-01-02 15:04:05",
	"2006-01-02T15:04:05",
	"2006-01-02",
	"01/02/2006",
	"02-Jan-2006",
}

// parseDateTime backs YEAR/MONTH/DAY/HOUR/MINUTE/SECOND/DATEDIFF/OVERLAPS and
// (via parseSQLiteTimeValue) DATE/TIME/DATETIME/JULIANDAY/UNIXEPOCH/STRFTIME
// — one of the hottest per-row calls in the engine for any query touching a
// date column. It used to go straight to the six-layout time.Parse loop
// below on every call; parseTimeValue (used by DATEDIFF's own direct callers
// and documented there as "a top-3 CPU cost" before this fast path existed)
// already carries parseTimeFixedDigits for exactly this reason, so this is
// the same fast path applied here instead of only in that one sibling.
func parseDateTime(val any) (time.Time, error) {
	if val == nil {
		return time.Time{}, fmt.Errorf("cannot parse nil as datetime")
	}
	if t, ok := val.(time.Time); ok {
		return t, nil
	}
	str := valueText(val)
	if t, ok := parseTimeFixedDigits(str); ok {
		return t, nil
	}
	return parseDateTimeFallback(str)
}

// parseLegacyDate is separate from parseFixedDateTime because DATE can
// reuse the first ten bytes of a validated ISO timestamp verbatim.
func parseLegacyDate(s string) (time.Time, bool) {
	var month, day int
	var dayOK bool
	switch {
	case len(s) == 10 && s[2] == '/' && s[5] == '/':
		month, _ = calendarDigits(s[:2])
		day, dayOK = calendarDigits(s[3:5])
	case len(s) == 11 && s[2] == '-' && s[6] == '-':
		// Month abbreviations are three ASCII letters, case insensitive.
		const months = "janfebmaraprmayjunjulaugsepoctnovdec"
		name := [3]byte{s[3] | 0x20, s[4] | 0x20, s[5] | 0x20}
		pos := strings.Index(months, string(name[:]))
		if pos < 0 || pos%3 != 0 {
			return time.Time{}, false
		}
		month = pos/3 + 1
		day, dayOK = calendarDigits(s[:2])
	default:
		return time.Time{}, false
	}
	year, yearOK := calendarDigits(s[len(s)-4:])
	if !yearOK || month < 1 || month > 12 || !dayOK || day < 1 || day > calendarMonthDays(year, month, calendarGregorian) {
		return time.Time{}, false
	}
	return time.Date(year, time.Month(month), day, 0, 0, 0, 0, time.UTC), true
}

func parseDateTimeFallback(str string) (time.Time, error) {
	if t, ok := parseLegacyDate(str); ok {
		return t, nil
	}
	for _, f := range parseDateTimeFallbackFormats {
		if t, err := time.Parse(f, str); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse '%s' as datetime", str)
}

func evalDayOfWeek(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("DAYOFWEEK", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalDayOfYear(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("DAYOFYEAR", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalWeekOfYear(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("WEEKOFYEAR", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

func evalQuarter(env ExecEnv, args []Expr, row Row) (any, error) {
	return evalDateComponent("QUARTER", args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}

// applyDateUnitShift adds interval count of unit to t. Calendar units
// (YEAR/MONTH/WEEK/DAY) go through time.AddDate, which correctly accounts for
// variable month lengths and, because it operates on the local calendar date
// rather than a fixed span of nanoseconds, DST transitions ("add 1 day"
// across a spring-forward stays at the same wall-clock hour); clock units
// (HOUR/MINUTE/SECOND) go through time.Add, a fixed-duration shift instead.
// Keeping these two mechanisms separate — never adding "1 day" as
// 24*time.Hour — is what makes DATE_ADD/DATE_SUB correct across a DST
// boundary; the two both used to inline this same switch verbatim.
func applyDateUnitShift(t time.Time, interval float64, unit string) (time.Time, error) {
	if math.IsNaN(interval) || math.IsInf(interval, 0) {
		return t, fmt.Errorf("interval must be finite")
	}
	switch unit {
	case "YEAR", "YEARS":
		count, err := dateCalendarCount(interval)
		if err != nil {
			return t, err
		}
		return addDateChecked(t, count, 0, 0)
	case "MONTH", "MONTHS":
		count, err := dateCalendarCount(interval)
		if err != nil {
			return t, err
		}
		return addDateChecked(t, 0, count, 0)
	case "WEEK", "WEEKS":
		// Scale to days BEFORE truncating, not after: int(interval)*7 (the
		// previous version) truncated interval to a whole *week count*
		// first, so 1.9 WEEK became int(1.9)*7 = 7 days instead of the 13
		// days a caller who wrote 13.3 DAY (the same duration) would get --
		// up to nearly 7 days silently discarded, unlike every other unit
		// here, which only ever loses a fraction of one output unit.
		count, err := dateCalendarCount(interval * 7)
		if err != nil {
			return t, err
		}
		return addDateChecked(t, 0, 0, count)
	case "DAY", "DAYS":
		count, err := dateCalendarCount(interval)
		if err != nil {
			return t, err
		}
		return addDateChecked(t, 0, 0, count)
	case "HOUR", "HOURS":
		clock, err := dateClockDuration(interval, time.Hour)
		return t.Add(clock), err
	case "MINUTE", "MINUTES":
		clock, err := dateClockDuration(interval, time.Minute)
		return t.Add(clock), err
	case "SECOND", "SECONDS":
		clock, err := dateClockDuration(interval, time.Second)
		return t.Add(clock), err
	default:
		return t, fmt.Errorf("unknown unit '%s'", unit)
	}
}

func dateCalendarCount(interval float64) (int, error) {
	const limit = float64(1 << (strconv.IntSize - 1))
	count := math.Trunc(interval)
	if math.IsNaN(count) || count < -limit || count >= limit {
		return 0, fmt.Errorf("calendar interval out of range")
	}
	return int(count), nil
}

// Truncate in the input unit before scaling, as DATE_ADD/DATE_SUB already do.
// All clock-unit bounds fit exactly in float64, including on 32-bit targets.
func dateClockDuration(interval float64, unit time.Duration) (time.Duration, error) {
	count := math.Trunc(interval)
	if math.IsNaN(count) || count < float64(math.MinInt64/int64(unit)) || count > float64(math.MaxInt64/int64(unit)) {
		return 0, fmt.Errorf("clock interval out of range")
	}
	return time.Duration(count) * unit, nil
}

// isoDurationRE matches an ISO 8601 duration: an optional leading '-', then
// "P", an optional date part (years/months/weeks/days), and an optional
// "T"-prefixed time part (hours/minutes/seconds) -- e.g. "P1Y2M3D", "PT1H30M",
// "P1DT12H", "-P1D". All components are plain non-negative integers; ISO 8601
// permits a fractional value on the single lowest-order component present,
// but no caller of DATE_ADD/DATE_SUB/PARSE_DURATION has needed that yet and
// supporting it correctly (only the last component, and only when no
// lower-order one follows) is easy to get subtly wrong, so it is rejected
// with a clear parse error instead of silently truncated.
var isoDurationRE = regexp.MustCompile(
	`^(-)?P(?:(\d+)Y)?(?:(\d+)M)?(?:(\d+)W)?(?:(\d+)D)?(?:T(?:(\d+)H)?(?:(\d+)M)?(?:(\d+)S)?)?$`)

// isoDuration holds the parsed components of an ISO 8601 duration, split
// into calendar (years/months/weeks/days) and clock (hours/minutes/seconds)
// parts -- the same split applyDateUnitShift's per-unit callers already use,
// generalized so every component of one duration string applies through a
// single DST-safe shift instead of requiring one DATE_ADD call per unit.
// Loosely modeled on the idea github.com/senseyeio/duration's Duration type
// uses (parse once, shift via AddDate for the calendar part and Add for the
// clock part), not on its code.
type isoDuration struct {
	years, months, weeks, days int
	hours, minutes, seconds    int
}

// parseISO8601Duration parses s as an ISO 8601 duration. At least one
// component must be present: a bare "P" or "PT" -- syntactically matched by
// isoDurationRE, since every component group is individually optional -- is
// rejected as malformed rather than accepted as a zero-length duration,
// matching every reference implementation's treatment of it.
func parseISO8601Duration(s string) (isoDuration, error) {
	m := isoDurationRE.FindStringSubmatch(s)
	if m == nil {
		return isoDuration{}, fmt.Errorf("invalid ISO 8601 duration %q", s)
	}
	negative := m[1] == "-"
	present := false
	var fieldErr error
	field := func(g string) int {
		if g == "" {
			return 0
		}
		present = true
		// isoDurationRE's digit groups ((\d+)) have no length cap, so a
		// component with enough digits to exceed int's range is
		// syntactically valid input, and strconv.Atoi correctly reports
		// that as a range error rather than silently clamping. An earlier
		// version of this function discarded that error on the mistaken
		// assumption that a regex-captured digit run "cannot fail" to
		// parse -- it can, and doing so let a duration like
		// "P99999999999999999999Y" silently become years=math.MaxInt64,
		// which then overflowed time.Time.AddDate's internal arithmetic and
		// produced a date *before* the input instead of erroring.
		n, err := strconv.Atoi(g)
		if err != nil && fieldErr == nil {
			fieldErr = fmt.Errorf("component %q out of range", g)
		}
		return n
	}
	d := isoDuration{
		years:   field(m[2]),
		months:  field(m[3]),
		weeks:   field(m[4]),
		days:    field(m[5]),
		hours:   field(m[6]),
		minutes: field(m[7]),
		seconds: field(m[8]),
	}
	if fieldErr != nil {
		return isoDuration{}, fmt.Errorf("invalid ISO 8601 duration %q: %w", s, fieldErr)
	}
	if !present {
		return isoDuration{}, fmt.Errorf("invalid ISO 8601 duration %q: no components", s)
	}
	// A "T" designator with nothing after it (e.g. "P1DT") is malformed the
	// same way a bare "P"/"PT" is: isoDurationRE's H/M/S groups inside the T
	// clause are each individually optional, so the regex alone accepts "T"
	// followed by nothing. The match is the whole (anchored) string, so any
	// "T" in it is the designator -- there is no other place the grammar
	// permits a literal "T".
	if strings.Contains(s, "T") && m[6] == "" && m[7] == "" && m[8] == "" {
		return isoDuration{}, fmt.Errorf("invalid ISO 8601 duration %q: 'T' with no time components", s)
	}
	if negative {
		d.years, d.months, d.weeks, d.days = -d.years, -d.months, -d.weeks, -d.days
		d.hours, d.minutes, d.seconds = -d.hours, -d.minutes, -d.seconds
	}
	return d, nil
}

// shift applies d to t, negating every component first when negate is true
// (DATE_SUB's 2-argument form). The calendar components combine into one
// AddDate call and the clock components into one Add call, each applied
// exactly once, rather than one call per component.
func (d isoDuration) shift(t time.Time, negate bool) (time.Time, error) {
	sign := 1
	if negate {
		sign = -1
	}
	if d.weeks > math.MaxInt/7 || d.weeks < math.MinInt/7 {
		return t, fmt.Errorf("calendar interval out of range")
	}
	days := d.weeks * 7
	if d.days > 0 && days > math.MaxInt-d.days || d.days < 0 && days < math.MinInt-d.days {
		return t, fmt.Errorf("calendar interval out of range")
	}
	days += d.days
	if negate && (d.years == math.MinInt || d.months == math.MinInt || days == math.MinInt) {
		return t, fmt.Errorf("calendar interval out of range")
	}
	var clock time.Duration
	for _, part := range []struct {
		count int
		unit  time.Duration
	}{{d.hours, time.Hour}, {d.minutes, time.Minute}, {d.seconds, time.Second}} {
		if part.count == 0 {
			continue
		}
		span, err := dateClockDuration(float64(part.count), part.unit)
		if err != nil {
			return t, err
		}
		if span > 0 && clock > time.Duration(math.MaxInt64)-span || span < 0 && clock < time.Duration(math.MinInt64)-span {
			return t, fmt.Errorf("clock interval out of range")
		}
		clock += span
	}
	if negate && clock == time.Duration(math.MinInt64) {
		return t, fmt.Errorf("clock interval out of range")
	}
	var err error
	t, err = addDateChecked(t, sign*d.years, sign*d.months, sign*days)
	if err != nil {
		return t, err
	}
	return t.Add(time.Duration(sign) * clock), nil
}

// evalDateAdd implements two call forms:
//
//	DATE_ADD(date, interval, unit)     -- e.g. DATE_ADD(created_at, 1, 'DAY')
//	DATE_ADD(date, iso8601_duration)   -- e.g. DATE_ADD(created_at, 'P1Y2M10D')
//
// The 2-argument form applies every component of one ISO 8601 duration
// string in a single shift, instead of requiring one 3-argument call per
// unit.
func evalDateAdd(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 && len(args) != 3 {
		return nil, fmt.Errorf("DATE_ADD expects (date, interval, unit) or (date, iso8601_duration)")
	}
	dateVal, err := evalExpr(env, args[0], row)
	if err != nil || dateVal == nil {
		return nil, err
	}
	t, err := parseDateTime(dateVal)
	if err != nil {
		return nil, err
	}

	if len(args) == 2 {
		durVal, err := evalExpr(env, args[1], row)
		if err != nil || durVal == nil {
			return nil, err
		}
		durStr, ok := durVal.(string)
		if !ok {
			return nil, fmt.Errorf("DATE_ADD: 2-argument form expects an ISO 8601 duration string, got %T", durVal)
		}
		dur, err := parseISO8601Duration(durStr)
		if err != nil {
			return nil, fmt.Errorf("DATE_ADD: %w", err)
		}
		result, err := dur.shift(t, false)
		if err != nil {
			return nil, fmt.Errorf("DATE_ADD: %w", err)
		}
		return result, nil
	}

	intervalVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	unitVal, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, err
	}
	if intervalVal == nil || unitVal == nil {
		return nil, nil
	}
	interval, ok := numeric(intervalVal)
	if !ok {
		return nil, fmt.Errorf("DATE_ADD: interval must be numeric")
	}
	result, err := applyDateUnitShift(t, interval, strings.ToUpper(valueText(unitVal)))
	if err != nil {
		return nil, fmt.Errorf("DATE_ADD: %w", err)
	}
	return result, nil
}

// evalDateSub mirrors evalDateAdd's two call forms with the shift negated:
//
//	DATE_SUB(date, interval, unit)
//	DATE_SUB(date, iso8601_duration)
func evalDateSub(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 2 && len(args) != 3 {
		return nil, fmt.Errorf("DATE_SUB expects (date, interval, unit) or (date, iso8601_duration)")
	}
	dateVal, err := evalExpr(env, args[0], row)
	if err != nil || dateVal == nil {
		return nil, err
	}
	t, err := parseDateTime(dateVal)
	if err != nil {
		return nil, err
	}

	if len(args) == 2 {
		durVal, err := evalExpr(env, args[1], row)
		if err != nil || durVal == nil {
			return nil, err
		}
		durStr, ok := durVal.(string)
		if !ok {
			return nil, fmt.Errorf("DATE_SUB: 2-argument form expects an ISO 8601 duration string, got %T", durVal)
		}
		dur, err := parseISO8601Duration(durStr)
		if err != nil {
			return nil, fmt.Errorf("DATE_SUB: %w", err)
		}
		result, err := dur.shift(t, true)
		if err != nil {
			return nil, fmt.Errorf("DATE_SUB: %w", err)
		}
		return result, nil
	}

	intervalVal, err := evalExpr(env, args[1], row)
	if err != nil {
		return nil, err
	}
	unitVal, err := evalExpr(env, args[2], row)
	if err != nil {
		return nil, err
	}
	if intervalVal == nil || unitVal == nil {
		return nil, nil
	}
	interval, ok := numeric(intervalVal)
	if !ok {
		return nil, fmt.Errorf("DATE_SUB: interval must be numeric")
	}
	interval = -interval // Negate for subtraction
	result, err := applyDateUnitShift(t, interval, strings.ToUpper(valueText(unitVal)))
	if err != nil {
		return nil, fmt.Errorf("DATE_SUB: %w", err)
	}
	return result, nil
}

// evalOverlaps implements OVERLAPS(start1, end1, start2, end2): whether the
// half-open ranges [start1, end1) and [start2, end2) share any instant.
// Half-open is this engine's existing range convention (used, for instance,
// by the raw-fastpath BETWEEN/range predicates) and is also the SQL:2011
// OVERLAPS predicate's own default: two ranges that only touch at an
// endpoint -- one range's end equal to the other's start -- do not overlap.
// A NULL argument makes the result NULL rather than a comparison error,
// matching this engine's general NULL-propagation rule for scalar
// functions. There is no infix `(start1, end1) OVERLAPS (start2, end2)`
// syntax here -- that needs row-constructor grammar this parser does not
// have -- so this is exposed as a plain 4-argument function instead.
func evalOverlaps(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 4 {
		return nil, fmt.Errorf("OVERLAPS expects 4 arguments: (start1, end1, start2, end2)")
	}
	var times [4]time.Time
	for i, a := range args {
		v, err := evalExpr(env, a, row)
		if err != nil {
			return nil, err
		}
		if v == nil {
			return nil, nil
		}
		t, err := parseDateTime(v)
		if err != nil {
			return nil, fmt.Errorf("OVERLAPS argument %d: %w", i+1, err)
		}
		times[i] = t
	}
	start1, end1, start2, end2 := times[0], times[1], times[2], times[3]
	// A genuinely reversed range (end before start) is almost certainly a
	// caller mistake, so it errors instead of silently normalizing the pair
	// the way some engines do. A zero-width range (start == end) is a valid
	// "instant" -- it is handled explicitly below, not by this check.
	if end1.Before(start1) {
		return nil, fmt.Errorf("OVERLAPS: end1 is before start1")
	}
	if end2.Before(start2) {
		return nil, fmt.Errorf("OVERLAPS: end2 is before start2")
	}

	// A zero-width range needs its own containment check. The general test
	// below (start1 < end2 && start2 < end1) only correctly detects overlap
	// between two positive-width ranges; fed a degenerate one, it silently
	// degrades into "is this point strictly interior to the other range",
	// which disagrees with that range's own half-open convention at its
	// start boundary -- a point exactly at the other range's start IS
	// contained in [start,end), but the general test would say false there.
	// SQL:2011's own OVERLAPS predicate special-cases instants for exactly
	// this reason. Two instants are defined here as never overlapping, even
	// when equal: each represents the empty set [x,x), and the intersection
	// of two empty sets is empty regardless of where they sit.
	if start1.Equal(end1) && start2.Equal(end2) {
		return false, nil
	}
	if start1.Equal(end1) {
		return !start1.Before(start2) && start1.Before(end2), nil
	}
	if start2.Equal(end2) {
		return !start2.Before(start1) && start2.Before(end1), nil
	}
	return start1.Before(end2) && start2.Before(end1), nil
}

// evalRangeMerge implements RANGE_MERGE(ranges): given an array of [start,
// end] pairs, returns the minimal set of non-overlapping [start, end] pairs
// covering the same instants, sorted by start. Touching ranges (one range's
// end equal to the next range's start) merge into one, consistent with
// evalOverlaps' half-open convention -- [1,2) and [2,3) merge into [1,3),
// the same way two contiguous calendar days should coalesce into one
// two-day span rather than being reported as a "gap-free" pair of separate
// ranges.
//
// The merge itself is a sort-by-start-then-sweep, extending the last kept
// range's end whenever the next range starts at or before it -- the same
// algorithm shape github.com/senseyeio/spaniel uses for its Union operation
// (not its code, and without spaniel's per-span configurable open/closed
// boundary type, which this engine has no use for yet).
func evalRangeMerge(env ExecEnv, args []Expr, row Row) (any, error) {
	if len(args) != 1 {
		return nil, fmt.Errorf("RANGE_MERGE expects 1 argument: (ranges)")
	}
	arrVal, err := evalExpr(env, args[0], row)
	if err != nil {
		return nil, err
	}
	if arrVal == nil {
		return nil, nil
	}
	arr, ok := arrVal.([]any)
	if !ok {
		return nil, fmt.Errorf("RANGE_MERGE: argument must be an array of [start, end] pairs")
	}

	type timeRange struct{ start, end time.Time }
	ranges := make([]timeRange, 0, len(arr))
	for i, elem := range arr {
		pair, ok := elem.([]any)
		if !ok || len(pair) != 2 {
			return nil, fmt.Errorf("RANGE_MERGE: element %d is not a [start, end] pair", i)
		}
		start, err := parseDateTime(pair[0])
		if err != nil {
			return nil, fmt.Errorf("RANGE_MERGE: element %d start: %w", i, err)
		}
		end, err := parseDateTime(pair[1])
		if err != nil {
			return nil, fmt.Errorf("RANGE_MERGE: element %d end: %w", i, err)
		}
		if end.Before(start) {
			return nil, fmt.Errorf("RANGE_MERGE: element %d has end before start", i)
		}
		ranges = append(ranges, timeRange{start, end})
	}
	if len(ranges) == 0 {
		return []any{}, nil
	}

	// Plain sort.Slice, deliberately: RANGE_MERGE's input is one function
	// argument's worth of ranges (dozens at most in any realistic query, not
	// the thousands-of-rows scale the ORDER BY paths elsewhere in this engine
	// optimize for), where reflect.Swapper's overhead is not worth a concrete
	// sort.Interface type to avoid.
	sort.Slice(ranges, func(i, j int) bool { return ranges[i].start.Before(ranges[j].start) })

	merged := make([]timeRange, 0, len(ranges))
	merged = append(merged, ranges[0])
	for _, r := range ranges[1:] {
		last := &merged[len(merged)-1]
		if !r.start.After(last.end) {
			if r.end.After(last.end) {
				last.end = r.end
			}
			continue
		}
		merged = append(merged, r)
	}

	out := make([]any, len(merged))
	for i, r := range merged {
		out[i] = []any{r.start, r.end}
	}
	return out, nil
}

func evalISODow(env ExecEnv, ex *FuncCall, row Row) (any, error) {
	return evalDateComponent("ISODOW", ex.Args, func(arg Expr) (any, error) { return evalExpr(env, arg, row) })
}
