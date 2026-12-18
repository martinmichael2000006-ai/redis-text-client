package redisclient

import (
	"errors"
	"fmt"
)

// Error kinds. Test for them with errors.Is.
var (
	ErrConnect        = errors.New("connect failed")
	ErrNotConnected   = errors.New("not connected")
	ErrTimeout        = errors.New("command timeout")
	ErrConnectionLost = errors.New("connection lost")
	ErrProtocol       = errors.New("protocol error")
	ErrUsage          = errors.New("usage error")
)

// Error is every failure the client reports: a kind plus a readable message.
type Error struct {
	Kind error
	Msg  string
	// Permanent marks failures that retrying cannot fix, such as a rejected
	// password. Automatic reconnect stops at once when it sees one.
	Permanent bool
}

func (e *Error) Error() string { return e.Msg }

// Unwrap lets errors.Is match the kind.
func (e *Error) Unwrap() error { return e.Kind }

func newError(kind error, format string, a ...any) *Error {
	return &Error{Kind: kind, Msg: fmt.Sprintf(format, a...)}
}
