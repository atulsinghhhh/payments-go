// Package payment holds the pure domain rules (no I/O), so they are trivially testable.
package payment

type Status string

const (
	Created  Status = "CREATED"
	Pending  Status = "PENDING"
	Success  Status = "SUCCESS"
	Failed   Status = "FAILED"
	Refunded Status = "REFUNDED"
)

var allowed = map[Status][]Status{
	Created: {Pending},
	Pending: {Success, Failed},
	Success: {Refunded},
}

// CanTransition reports whether from -> to is a legal state change.
func CanTransition(from, to Status) bool {
	for _, s := range allowed[from] {
		if s == to {
			return true
		}
	}
	return false
}

func (s Status) Terminal() bool { return s == Success || s == Failed || s == Refunded }
