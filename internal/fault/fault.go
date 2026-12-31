// Package fault is an error with a stable code a program can act on and the
// exit status that goes with it.
package fault

import (
	"errors"
	"fmt"
)

// Codes. They are part of the command line's contract: never change one.
const (
	Usage           = "USAGE"
	ReadOnly        = "READ_ONLY"
	NotLinked       = "NOT_LINKED"
	Locked          = "STORE_LOCKED"
	NotFound        = "NOT_FOUND"
	Refused         = "REFUSED"
	RateLimited     = "RATE_LIMITED"
	Network         = "NETWORK"
	Timeout         = "TIMEOUT"
	OutcomeUnknown  = "OUTCOME_UNKNOWN"
	SessionRevoked  = "SESSION_REVOKED"
	DeviceLimit     = "DEVICE_LIMIT_REACHED"
	LinkExpired     = "LINK_EXPIRED"
	LinkRejected    = "LINK_REJECTED"
	RelinkRequested = "RELINK_REQUESTED"
	Internal        = "INTERNAL"
)

var exits = map[string]int{
	Usage: 2, ReadOnly: 3, NotLinked: 4, Locked: 5, NotFound: 6, Refused: 7,
	RateLimited: 10, Network: 11, Timeout: 12, OutcomeUnknown: 13,
	// A supervisor must not start sync again after this one.
	SessionRevoked: 40,
	DeviceLimit:    41, LinkExpired: 42, LinkRejected: 43, RelinkRequested: 44,
}

// Fault is an error with a code.
type Fault struct {
	Code string
	Msg  string
}

func (f *Fault) Error() string { return f.Msg }

// New makes a fault.
func New(code, format string, args ...any) *Fault {
	return &Fault{Code: code, Msg: fmt.Sprintf(format, args...)}
}

// Of finds the fault in an error; any other error is Internal.
func Of(err error) *Fault {
	var f *Fault
	if errors.As(err, &f) {
		if err.Error() != f.Msg {
			return &Fault{Code: f.Code, Msg: err.Error()}
		}
		return f
	}
	return &Fault{Code: Internal, Msg: err.Error()}
}

// Exit is the process's exit status for the fault.
func (f *Fault) Exit() int {
	if n, ok := exits[f.Code]; ok {
		return n
	}
	return 1
}

// Is says whether an error carries a code.
func Is(err error, code string) bool {
	var f *Fault
	return errors.As(err, &f) && f.Code == code
}
