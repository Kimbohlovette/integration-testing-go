package cleanup

import (
	"fmt"
	"time"
	_ "time/tzdata" // so time zones work even where the OS has no tz database
)

// Clock is a time of day, like 02:00.
type Clock struct {
	Hour, Minute int
}

// ParseClock reads "HH:MM".
func ParseClock(s string) (Clock, error) {
	t, err := time.Parse("15:04", s)
	if err != nil {
		return Clock{}, fmt.Errorf("time of day %q: want HH:MM", s)
	}
	return Clock{Hour: t.Hour(), Minute: t.Minute()}, nil
}

// NextRun returns the first time after `after` when the clock in loc shows
// at. The shop runs the job at 02:00 in Africa/Douala, which is 01:00 UTC.
// Passing the wrong location moves the run by an hour or more.
func NextRun(after time.Time, at Clock, loc *time.Location) time.Time {
	local := after.In(loc)
	next := time.Date(local.Year(), local.Month(), local.Day(), at.Hour, at.Minute, 0, 0, loc)
	if !next.After(after) {
		next = time.Date(local.Year(), local.Month(), local.Day()+1, at.Hour, at.Minute, 0, 0, loc)
	}
	return next
}
