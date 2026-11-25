package neighbor

import "time"

type Clock interface {
	Now() time.Time
}

// Steady preserves monotonic elapsed time while supplying a process-independent
// calendar anchor for journals and a later process's age reconciliation.
type Steady struct {
	start time.Time
}

func NewClock() Steady {
	return Steady{start: time.Now()}
}

func (c Steady) Now() time.Time { return c.start.Add(time.Since(c.start)) }
