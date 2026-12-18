// Package redisclient is a TCP client with connect/command timeouts, clean
// error reporting, pipelining and optional automatic reconnect.
package redisclient

import (
	"errors"
	"math/rand"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"redistextclient/resp"
)

// These switch the connection into a streaming mode that this
// request/response client does not implement.
var unsupported = map[string]bool{"SUBSCRIBE": true, "PSUBSCRIBE": true,
	"SSUBSCRIBE": true, "MONITOR": true, "SYNC": true, "PSYNC": true}

// Defaults for the reconnect policy.
const (
	DefaultRetryBase = 500 * time.Millisecond
	DefaultRetryMax  = 30 * time.Second
	DefaultJitter    = 0.2
	maxRetriesLimit  = 100
)

// Options configures a Client.
type Options struct {
	Host     string
	Port     int
	Timeout  time.Duration
	Username string
	Password string

	// MaxRetries is how many times the client tries to get its connection
	// back after it was lost (timeout, closed by the server, protocol error).
	// 0 turns automatic reconnect off. The wait before attempt n is
	// RetryBase * 2^(n-1), at most RetryMax, plus a random extra of up to
	// Jitter of that wait (exponential backoff with jitter).
	// Reconnect only restores the connection. It never re-sends a command.
	MaxRetries int
	// RetryBase is the wait before the first attempt (default 500 ms).
	RetryBase time.Duration
	// RetryMax caps the wait before one attempt, before jitter (default 30 s).
	RetryMax time.Duration
	// Jitter is the largest random extra, as a fraction of the wait
	// (default 0.2; a negative value switches jitter off; at most 1).
	Jitter float64
	// OnReconnect, if set, is told about each step of a reconnect. It is
	// called from a background goroutine, never while the client is locked.
	OnReconnect func(ReconnectEvent)
}

// Client is one connection, one command at a time (safe for goroutines).
//
// After a timeout, disconnect or protocol error the socket is closed: a late
// reply could otherwise be mistaken for the answer to the next command.
// Commands are never re-sent automatically, because repeating one such as
// INCR could apply it twice. With MaxRetries > 0 the client then opens a new
// connection in the background, but the failed command is still reported
// as failed and it is up to the caller whether to run it again.
type Client struct {
	opt    Options
	mu     sync.Mutex
	conn   net.Conn
	reader *resp.Reader
	rc     *reconnectState // non-nil while a reconnect is running
}

// New validates the options. It does not open the connection.
func New(opt Options) (*Client, error) {
	switch {
	case opt.Host == "":
		return nil, newError(ErrUsage, "host must not be empty")
	case opt.Port < 1 || opt.Port > 65535:
		return nil, newError(ErrUsage, "port must be between 1 and 65535")
	case opt.Timeout <= 0 || opt.Timeout > time.Hour:
		return nil, newError(ErrUsage, "timeout must be between 0 and 3600 seconds")
	case opt.Username != "" && opt.Password == "":
		return nil, newError(ErrUsage, "a user name needs a password")
	case opt.MaxRetries < 0 || opt.MaxRetries > maxRetriesLimit:
		return nil, newError(ErrUsage, "retries must be between 0 and %d", maxRetriesLimit)
	case opt.RetryBase < 0 || opt.RetryMax < 0:
		return nil, newError(ErrUsage, "retry delays must not be negative")
	case opt.Jitter > 1:
		return nil, newError(ErrUsage, "jitter must be at most 1 (100%%)")
	}
	if opt.RetryBase == 0 {
		opt.RetryBase = DefaultRetryBase
	}
	if opt.RetryMax == 0 {
		opt.RetryMax = max(DefaultRetryMax, opt.RetryBase)
	}
	if opt.RetryMax < opt.RetryBase {
		return nil, newError(ErrUsage, "the longest retry wait must not be shorter than the first")
	}
	switch {
	case opt.Jitter == 0:
		opt.Jitter = DefaultJitter
	case opt.Jitter < 0:
		opt.Jitter = 0
	}
	return &Client{opt: opt}, nil
}

// Address returns host:port.
func (c *Client) Address() string {
	return net.JoinHostPort(c.opt.Host, strconv.Itoa(c.opt.Port))
}

// Connected reports whether a connection is open.
func (c *Client) Connected() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.conn != nil
}

// Reconnecting reports whether automatic reconnect is running and, if so,
// which attempt it is on.
func (c *Client) Reconnecting() (attempt int, active bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.rc == nil {
		return 0, false
	}
	return c.rc.attempt, true
}

// Connect opens the connection and sends AUTH if a password is set. It also
// cancels a reconnect that is still running.
func (c *Client) Connect() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopReconnect()
	c.close()
	conn, reader, err := c.dial()
	if err != nil {
		return err
	}
	c.conn, c.reader = conn, reader
	return nil
}

// dial opens a new connection and authenticates. It does not touch the
// client's state, so the reconnect loop can call it without holding the lock.
func (c *Client) dial() (net.Conn, *resp.Reader, error) {
	conn, err := net.DialTimeout("tcp", c.Address(), c.opt.Timeout)
	if err != nil {
		if isTimeout(err) {
			return nil, nil, newError(ErrConnect, "connection to %s timed out", c.Address())
		}
		return nil, nil, newError(ErrConnect, "cannot connect to %s: %v", c.Address(), err)
	}
	reader := resp.NewReader(conn)
	if c.opt.Password == "" {
		return conn, reader, nil
	}
	// "AUTH password" for requirepass, "AUTH user password" for ACL users.
	auth := []string{"AUTH"}
	if c.opt.Username != "" {
		auth = append(auth, c.opt.Username)
	}
	auth = append(auth, c.opt.Password)
	var reply any
	err = conn.SetDeadline(time.Now().Add(c.opt.Timeout))
	if err == nil {
		_, err = conn.Write(resp.Encode(auth))
	}
	if err == nil {
		reply, err = reader.ReadReply()
	}
	if err == nil && reader.Pending() {
		err = resp.ProtocolError("server sent unexpected extra data")
	}
	if err != nil {
		conn.Close()
		return nil, nil, c.classify(err)
	}
	if se, bad := reply.(resp.ServerError); bad {
		conn.Close()
		e := newError(ErrConnect, "authentication failed: %s", se)
		e.Permanent = true
		return nil, nil, e
	}
	return conn, reader, nil
}

// Close closes the connection and stops any reconnect; it is safe to call
// more than once.
func (c *Client) Close() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.stopReconnect()
	c.close()
}

func (c *Client) close() {
	if c.conn != nil {
		c.conn.Close()
		c.conn, c.reader = nil, nil
	}
}

// notConnected builds the error for a command sent without a connection.
func (c *Client) notConnected() error {
	if c.rc != nil {
		return newError(ErrNotConnected, "not connected; reconnecting (attempt %d of %d)",
			c.rc.attempt, c.opt.MaxRetries)
	}
	return newError(ErrNotConnected, "not connected; connect first")
}

// Execute sends one command and returns its reply. Server errors are returned
// as resp.ServerError values; transport failures are returned as errors.
func (c *Client) Execute(args ...string) (any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.execute(args)
}

// ExecuteLine parses a typed line and executes it.
func (c *Client) ExecuteLine(line string) (any, error) {
	args, err := ParseLine(line)
	if err != nil {
		return nil, err
	}
	return c.Execute(args...)
}

func (c *Client) execute(args []string) (any, error) {
	if len(args) == 0 {
		return nil, newError(ErrUsage, "empty command")
	}
	name := strings.ToUpper(args[0])
	if unsupported[name] {
		return nil, newError(ErrUsage, "%s is not supported by this client", name)
	}
	if c.conn == nil {
		return nil, c.notConnected()
	}
	// One deadline covers sending and the whole reply, so a server that
	// trickles single bytes cannot extend the timeout forever.
	if err := c.conn.SetDeadline(time.Now().Add(c.opt.Timeout)); err != nil {
		return nil, c.fail(err)
	}
	if _, err := c.conn.Write(resp.Encode(args)); err != nil {
		return nil, c.fail(err)
	}
	reply, err := c.reader.ReadReply()
	if err == nil && c.reader.Pending() {
		err = resp.ProtocolError("server sent unexpected extra data")
	}
	if err != nil {
		return nil, c.fail(err)
	}
	if name == "QUIT" {
		c.close()
	}
	return reply, nil
}

// fail closes the now unusable stream, classifies the error and, if
// reconnect is enabled, starts getting the connection back.
func (c *Client) fail(err error) error {
	c.close()
	out := c.classify(err)
	c.startReconnect()
	return out
}

func (c *Client) classify(err error) *Error {
	var pe resp.ProtocolError
	switch {
	case isTimeout(err):
		return newError(ErrTimeout, "no reply within %g s; connection closed "+
			"(the server may still have executed the command)", c.opt.Timeout.Seconds())
	case errors.As(err, &pe):
		return newError(ErrProtocol, "%s", pe)
	}
	return newError(ErrConnectionLost, "server closed the connection: %v", err)
}

func isTimeout(err error) bool {
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// ---- automatic reconnect ----------------------------------------------

// ReconnectKind says which step of a reconnect an event describes.
type ReconnectKind int

const (
	// ReconnectWaiting: about to wait Delay before attempt Attempt.
	// Err is why the previous attempt failed (nil before the first).
	ReconnectWaiting ReconnectKind = iota
	// ReconnectDone: the connection is back after Attempt attempts.
	ReconnectDone
	// ReconnectGaveUp: stopped after Attempt attempts; Err is the last failure.
	ReconnectGaveUp
)

// ReconnectEvent is reported to Options.OnReconnect.
type ReconnectEvent struct {
	Kind    ReconnectKind
	Attempt int           // 1-based attempt number
	Max     int           // Options.MaxRetries
	Delay   time.Duration // ReconnectWaiting only
	Err     error
	Address string
}

// String is a one-line description for logs and screens.
func (e ReconnectEvent) String() string {
	why := ""
	if e.Err != nil {
		why = "attempt " + strconv.Itoa(e.Attempt-1) + " failed: " + e.Err.Error() + "; "
	}
	switch e.Kind {
	case ReconnectWaiting:
		if e.Attempt == 1 {
			return "connection lost; reconnecting in " + secs(e.Delay) +
				" (attempt 1 of " + strconv.Itoa(e.Max) + ")"
		}
		return why + "retrying in " + secs(e.Delay) + " (attempt " +
			strconv.Itoa(e.Attempt) + " of " + strconv.Itoa(e.Max) + ")"
	case ReconnectDone:
		return "reconnected to " + e.Address + " (attempt " + strconv.Itoa(e.Attempt) + ")"
	}
	last := ""
	if e.Err != nil {
		last = ": " + e.Err.Error()
	}
	return "gave up reconnecting after " + strconv.Itoa(e.Attempt) + " attempt(s)" + last
}

func secs(d time.Duration) string {
	return strconv.FormatFloat(d.Seconds(), 'f', 2, 64) + " s"
}

type reconnectState struct {
	stop    chan struct{}
	attempt int
}

// stopReconnect cancels a running reconnect. The caller holds c.mu.
func (c *Client) stopReconnect() {
	if c.rc != nil {
		close(c.rc.stop)
		c.rc = nil
	}
}

// startReconnect begins the background reconnect. The caller holds c.mu.
func (c *Client) startReconnect() {
	if c.opt.MaxRetries == 0 || c.rc != nil {
		return
	}
	c.rc = &reconnectState{stop: make(chan struct{})}
	go c.reconnect(c.rc)
}

// Backoff returns the wait before the given attempt (1, 2, 3, ...): base,
// 2*base, 4*base ... capped at limit, plus a random extra of up to jitter of
// that wait. random returns a number in [0,1).
func Backoff(attempt int, base, limit time.Duration, jitter float64, random func() float64) time.Duration {
	d := base
	for i := 1; i < attempt && d < limit; i++ {
		d *= 2
	}
	if d > limit {
		d = limit
	}
	return d + time.Duration(float64(d)*jitter*random())
}

func (c *Client) emit(ev ReconnectEvent) {
	ev.Max, ev.Address = c.opt.MaxRetries, c.Address()
	if c.opt.OnReconnect != nil {
		c.opt.OnReconnect(ev)
	}
}

// reconnect is the background loop. It only ever opens a connection (and
// sends AUTH); it has no access to the command that failed.
func (c *Client) reconnect(rc *reconnectState) {
	var lastErr error
	attempts := 0
	for attempt := 1; attempt <= c.opt.MaxRetries; attempt++ {
		delay := Backoff(attempt, c.opt.RetryBase, c.opt.RetryMax, c.opt.Jitter, rand.Float64)
		c.mu.Lock()
		rc.attempt = attempt
		c.mu.Unlock()
		select {
		case <-rc.stop: // cancelled before we even started waiting
			return
		default:
		}
		c.emit(ReconnectEvent{Kind: ReconnectWaiting, Attempt: attempt, Delay: delay, Err: lastErr})
		timer := time.NewTimer(delay)
		select {
		case <-timer.C:
		case <-rc.stop:
			timer.Stop()
			return
		}
		attempts = attempt
		conn, reader, err := c.dial()
		c.mu.Lock()
		if c.rc != rc { // cancelled by Connect or Close while dialling
			c.mu.Unlock()
			if conn != nil {
				conn.Close()
			}
			return
		}
		if err == nil {
			c.conn, c.reader, c.rc = conn, reader, nil
			c.mu.Unlock()
			c.emit(ReconnectEvent{Kind: ReconnectDone, Attempt: attempt})
			return
		}
		c.mu.Unlock()
		lastErr = err
		var ce *Error
		if errors.As(err, &ce) && ce.Permanent {
			break // for example a wrong password: more attempts cannot help
		}
	}
	c.mu.Lock()
	if c.rc != rc {
		c.mu.Unlock()
		return
	}
	c.rc = nil
	c.mu.Unlock()
	c.emit(ReconnectEvent{Kind: ReconnectGaveUp, Attempt: attempts, Err: lastErr})
}
