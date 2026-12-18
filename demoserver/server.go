// Package demoserver is a small in-memory Redis-like server used for demos and
// tests. It is a test fixture, not the project itself. DEBUG-SLEEP <seconds>
// delays a reply so that timeouts can be demonstrated.
package demoserver

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"redistextclient/resp"
)

// Server serves each connection in its own goroutine.
type Server struct {
	Password string
	Username string
	ln       net.Listener
	store    *store

	latency atomic.Int64 // simulated network delay, in nanoseconds

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	closed bool
}

// Start listens on addr and serves in the background.
func Start(addr, username, password string) (*Server, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	if username == "" {
		username = "default"
	}
	s := &Server{Password: password, Username: username, ln: ln, store: newStore(),
		conns: map[net.Conn]struct{}{}}
	go s.serve()
	return s, nil
}

// Port returns the port being listened on.
func (s *Server) Port() int { return s.ln.Addr().(*net.TCPAddr).Port }

// SetLatency simulates a network round trip: the server waits this long each
// time a request arrives on an idle connection. Commands that arrive together
// (a pipeline) share one delay, which is why pipelining helps on a real
// network. The default is no delay.
func (s *Server) SetLatency(d time.Duration) { s.latency.Store(int64(d)) }

// Close stops accepting connections and closes the open ones, like a server
// that went down.
func (s *Server) Close() error {
	err := s.ln.Close()
	s.mu.Lock()
	s.closed = true
	for conn := range s.conns {
		conn.Close()
	}
	s.mu.Unlock()
	return err
}

// track remembers a connection so Close can drop it; false means the server
// is already closed.
func (s *Server) track(conn net.Conn, add bool) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !add {
		delete(s.conns, conn)
		return true
	}
	if s.closed {
		return false
	}
	s.conns[conn] = struct{}{}
	return true
}

func (s *Server) serve() {
	for {
		conn, err := s.ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			return
		}
		if err != nil {
			time.Sleep(50 * time.Millisecond)
			continue
		}
		go s.handle(conn)
	}
}

func (s *Server) handle(conn net.Conn) {
	defer conn.Close()
	if !s.track(conn, true) {
		return
	}
	defer s.track(conn, false)
	reader := resp.NewReader(conn)
	authed := s.Password == ""
	for {
		freshRequest := !reader.Pending() // not part of a batch already received
		request, err := reader.ReadReply()
		if err != nil {
			var pe resp.ProtocolError
			if errors.As(err, &pe) {
				conn.Write(encode(resp.ServerError("ERR Protocol error: " + string(pe))))
			}
			return
		}
		if d := time.Duration(s.latency.Load()); freshRequest && d > 0 {
			time.Sleep(d)
		}
		args, ok := toStrings(request)
		if !ok {
			conn.Write(encode(resp.ServerError("ERR Protocol error: expected an array of bulk strings")))
			return
		}
		name := strings.ToUpper(args[0])
		var reply any
		switch {
		case name == "QUIT":
			conn.Write(encode("OK"))
			return
		case name == "AUTH":
			reply = s.auth(args[1:], &authed)
		case !authed:
			reply = resp.ServerError("NOAUTH Authentication required.")
		case name == "DEBUG-SLEEP":
			reply = sleep(args[1:])
		default:
			reply = s.store.run(name, args[1:])
		}
		if _, err := conn.Write(encode(reply)); err != nil {
			return
		}
	}
}

func (s *Server) auth(a []string, authed *bool) any {
	if s.Password == "" {
		return resp.ServerError("ERR AUTH <password> called without any password configured for the default user")
	}
	if len(a) < 1 || len(a) > 2 {
		return resp.ServerError("ERR wrong number of arguments for 'auth' command")
	}
	user := "default" // "AUTH pass" means the user "default".
	if len(a) == 2 {
		user = a[0]
	}
	*authed = user == s.Username && a[len(a)-1] == s.Password
	if *authed {
		return "OK"
	}
	return resp.ServerError("WRONGPASS invalid username-password pair or user is disabled.")
}

func sleep(a []string) any {
	if len(a) == 1 {
		if sec, err := strconv.ParseFloat(a[0], 64); err == nil && sec >= 0 {
			time.Sleep(time.Duration(min(sec, 30) * float64(time.Second)))
			return "OK"
		}
	}
	return resp.ServerError("ERR usage: DEBUG-SLEEP secs")
}

func toStrings(v any) ([]string, bool) {
	list, ok := v.([]any)
	if !ok || len(list) == 0 {
		return nil, false
	}
	out := make([]string, len(list))
	for i, item := range list {
		b, ok := item.([]byte)
		if !ok {
			return nil, false
		}
		out[i] = string(b)
	}
	return out, true
}

func encode(v any) []byte {
	switch x := v.(type) {
	case nil:
		return []byte("$-1\r\n")
	case resp.ServerError:
		clean := strings.NewReplacer("\r", " ", "\n", " ").Replace(string(x))
		return []byte("-" + clean + "\r\n")
	case string:
		return []byte("+" + x + "\r\n")
	case int64:
		return []byte(":" + strconv.FormatInt(x, 10) + "\r\n")
	case []byte:
		return []byte("$" + strconv.Itoa(len(x)) + "\r\n" + string(x) + "\r\n")
	case []any:
		out := []byte("*" + strconv.Itoa(len(x)) + "\r\n")
		for _, item := range x {
			out = append(out, encode(item)...)
		}
		return out
	}
	return []byte("-ERR internal error\r\n")
}
