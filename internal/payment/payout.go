package payment

const (
	PayoutQueued     Status = "QUEUED"
	PayoutProcessing Status = "PROCESSING"
	PayoutSuccess    Status = "SUCCESS"
	PayoutFailed     Status = "FAILED"
)

var payoutAllowed = map[Status][]Status{
	PayoutQueued:     {PayoutProcessing},
	PayoutProcessing: {PayoutSuccess, PayoutFailed},
}

func CanPayoutTransition(from, to Status) bool {
	for _, s := range payoutAllowed[from] {
		if s == to {
			return true
		}
	}
	return false
}
