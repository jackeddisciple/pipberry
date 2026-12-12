package store

// Classify maps a received HTTP response to an outcome. A response that never
// arrived (timeout, reset, cancellation) is Ambiguous and is decided by the
// adapter before it gets here; status 0 also maps to Ambiguous.
func Classify(status int, code string) Outcome {
	if status >= 200 && status < 300 {
		return OK
	}
	if status < 200 {
		return Ambiguous
	}
	if status >= 400 && throttleCodes[code] {
		return Throttled
	}
	switch status {
	case 412:
		return PreconditionFailed
	case 409:
		return Conflict
	case 404:
		if code == "NoSuchBucket" {
			return Fatal
		}
		return NotFound
	case 429:
		return Throttled
	case 408:
		return Transient
	case 501:
		return Fatal
	case 400:
		if retryable400[code] {
			return Transient
		}
		return Fatal
	}
	if status >= 500 {
		return Transient
	}
	return Fatal
}

var throttleCodes = map[string]bool{
	"SlowDown":             true,
	"TooManyRequests":      true,
	"Throttling":           true,
	"ThrottlingException":  true,
	"RequestLimitExceeded": true,
}

// 400s that mean the bytes were damaged or slow in transit, not that the
// request is wrong. None of them apply the write, so retrying is safe.
var retryable400 = map[string]bool{
	"BadDigest":                   true,
	"XAmzContentChecksumMismatch": true,
	"XAmzContentSHA256Mismatch":   true,
	"RequestTimeout":              true,
	"IncompleteBody":              true,
}
