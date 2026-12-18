package tests

import (
	"errors"
	"net"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"redistextclient/demoserver"
	"redistextclient/redisclient"
	"redistextclient/resp"
)

func TestBackoffDoublesAndCaps(t *testing.T) {
	none := func() float64 { return 0 }
	want := []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second,
		8 * time.Second, 8 * time.Second}
	for i, w := range want {
		if got := redisclient.Backoff(i+1, 500*time.Millisecond, 8*time.Second, 0.2, none); got != w {
			t.Errorf("attempt %d: %v, want %v", i+1, got, w)
		}
	}
	// Jitter only adds, and at most 20 %.
	if got := redisclient.Backoff(3, 500*time.Millisecond, time.Minute, 0.2, func() float64 { return 0.5 }); got != 2200*time.Millisecond {
		t.Errorf("jitter: %v", got)
	}
	for i := 0; i < 200; i++ {
		d := redisclient.Backoff(4, 500*time.Millisecond, time.Minute, 0.2, steppedRandom())
		if d < 4*time.Second || d >= 4800*time.Millisecond {
			t.Fatal(d)
		}
	}
	if redisclient.Backoff(1000, time.Second, time.Minute, 0.2, none) != time.Minute {
		t.Error("huge attempt numbers must not overflow")
	}
}

func steppedRandom() func() float64 {
	i := 0
	return func() float64 { i++; return float64(i%100) / 100 }
}

func TestReconnectOptionsValidation(t *testing.T) {
	ok := redisclient.Options{Host: "h", Port: 1, Timeout: time.Second}
	for _, change := range []func(*redisclient.Options){
		func(o *redisclient.Options) { o.MaxRetries = -1 },
		func(o *redisclient.Options) { o.MaxRetries = 1000 },
		func(o *redisclient.Options) { o.Jitter = 1.5 },
		func(o *redisclient.Options) { o.RetryBase = -time.Second },
		func(o *redisclient.Options) { o.RetryBase, o.RetryMax = time.Minute, time.Second },
	} {
		o := ok
		change(&o)
		if _, err := redisclient.New(o); !errors.Is(err, redisclient.ErrUsage) {
			t.Errorf("%+v: %v", o, err)
		}
	}
}

// events collects reconnect events from the background goroutine.
type events struct {
	mu   sync.Mutex
	list []redisclient.ReconnectEvent
}

func (e *events) add(ev redisclient.ReconnectEvent) {
	e.mu.Lock()
	e.list = append(e.list, ev)
	e.mu.Unlock()
}

func (e *events) kinds() []redisclient.ReconnectKind {
	e.mu.Lock()
	defer e.mu.Unlock()
	var out []redisclient.ReconnectKind
	for _, ev := range e.list {
		out = append(out, ev.Kind)
	}
	return out
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for i := 0; i < 400; i++ {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for", what)
}

func fast(port int, ev *events) redisclient.Options {
	return redisclient.Options{Port: port, Timeout: time.Second, MaxRetries: 6,
		RetryBase: 20 * time.Millisecond, RetryMax: 80 * time.Millisecond, OnReconnect: ev.add}
}

// The demo for the examiner: stop the server, start it again, the client comes back.
func TestReconnectAfterServerRestart(t *testing.T) {
	s, err := demoserver.Start("127.0.0.1:0", "", "")
	if err != nil {
		t.Fatal(err)
	}
	port := s.Port()
	var ev events
	c := connect(t, fast(port, &ev))
	expect(t, c, "PONG", "PING")

	s.Close() // the server goes down; the client does not notice until it is used
	if _, err := c.Execute("INCR", "n"); !errors.Is(err, redisclient.ErrConnectionLost) {
		t.Fatal("the failed command must be reported as failed:", err)
	}
	waitFor(t, "first attempt", func() bool { _, active := c.Reconnecting(); return active })
	if _, err := c.Execute("PING"); !errors.Is(err, redisclient.ErrNotConnected) || !strings.Contains(err.Error(), "reconnecting") {
		t.Error("while reconnecting:", err)
	}

	time.Sleep(150 * time.Millisecond) // a few failed attempts
	s2, err := demoserver.Start("127.0.0.1:"+strconv.Itoa(port), "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s2.Close() })
	waitFor(t, "reconnect", c.Connected)
	expect(t, c, "PONG", "PING")
	if _, active := c.Reconnecting(); active {
		t.Error("still reconnecting")
	}
	kinds := ev.kinds()
	if kinds[0] != redisclient.ReconnectWaiting || kinds[len(kinds)-1] != redisclient.ReconnectDone {
		t.Errorf("events: %v", kinds)
	}
	if len(kinds) < 3 {
		t.Errorf("expected at least one failed attempt first: %v", kinds)
	}
}

// scripted accepts connections one after another; connection i is handled by
// handlers[i], and any later ones by the last handler.
func scripted(t *testing.T, handlers ...func(net.Conn)) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		for i := 0; ; i++ {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			h := handlers[min(i, len(handlers)-1)]
			go func() { defer conn.Close(); h(conn) }()
		}
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

// Reconnect restores the connection only. The command that failed is never re-sent,
// so an INCR cannot be applied twice.
func TestReconnectNeverResendsTheFailedCommand(t *testing.T) {
	var mu sync.Mutex
	var received []string
	record := func(conn net.Conn, reply string, closeAfterFirst bool) {
		r := resp.NewReader(conn)
		for {
			req, err := r.ReadReply()
			if err != nil {
				return
			}
			name := string(req.([]any)[0].([]byte))
			mu.Lock()
			received = append(received, name)
			mu.Unlock()
			if closeAfterFirst {
				return // dies without answering
			}
			conn.Write([]byte(reply))
		}
	}
	port := scripted(t,
		func(conn net.Conn) { record(conn, "", true) },
		func(conn net.Conn) { record(conn, "+PONG\r\n", false) })
	var ev events
	c := connect(t, fast(port, &ev))

	if _, err := c.Execute("INCR", "counter"); !errors.Is(err, redisclient.ErrConnectionLost) {
		t.Fatal(err)
	}
	waitFor(t, "reconnect", c.Connected)
	time.Sleep(150 * time.Millisecond) // time in which a retry of INCR would show up
	mu.Lock()
	got := strings.Join(received, ",")
	mu.Unlock()
	if got != "INCR" {
		t.Fatalf("server received %q; INCR must have been sent exactly once", got)
	}
	expect(t, c, "PONG", "PING")
	mu.Lock()
	got = strings.Join(received, ",")
	mu.Unlock()
	if got != "INCR,PING" {
		t.Errorf("server received %q", got)
	}
}

func TestReconnectGivesUp(t *testing.T) {
	s, _ := demoserver.Start("127.0.0.1:0", "", "")
	var ev events
	o := fast(s.Port(), &ev)
	o.MaxRetries = 3
	c := connect(t, o)
	s.Close()
	c.Execute("PING")
	waitFor(t, "give up", func() bool {
		k := ev.kinds()
		return len(k) > 0 && k[len(k)-1] == redisclient.ReconnectGaveUp
	})
	if c.Connected() {
		t.Error("connected")
	}
	if _, active := c.Reconnecting(); active {
		t.Error("still reconnecting after giving up")
	}
	waits := 0
	for _, k := range ev.kinds() {
		if k == redisclient.ReconnectWaiting {
			waits++
		}
	}
	if waits != 3 {
		t.Errorf("%d attempts, want 3", waits)
	}
	if _, err := c.Execute("PING"); !errors.Is(err, redisclient.ErrNotConnected) || strings.Contains(err.Error(), "reconnecting") {
		t.Error(err)
	}
}

func TestReconnectIsOffByDefault(t *testing.T) {
	s, _ := demoserver.Start("127.0.0.1:0", "", "")
	c := connect(t, redisclient.Options{Port: s.Port()})
	s.Close()
	c.Execute("PING")
	time.Sleep(700 * time.Millisecond)
	if _, active := c.Reconnecting(); active || c.Connected() {
		t.Error("reconnect ran although MaxRetries is 0")
	}
}

func TestReconnectAfterTimeout(t *testing.T) {
	var ev events
	o := fast(server(t, "", ""), &ev)
	o.Timeout = 200 * time.Millisecond
	c := connect(t, o)
	if _, err := c.Execute("DEBUG-SLEEP", "0.6"); !errors.Is(err, redisclient.ErrTimeout) {
		t.Fatal(err)
	}
	waitFor(t, "reconnect", c.Connected)
	expect(t, c, "PONG", "PING")
}

func TestReconnectReAuthenticates(t *testing.T) {
	s, _ := demoserver.Start("127.0.0.1:0", "", "pw")
	var ev events
	o := fast(s.Port(), &ev)
	o.Password = "pw"
	c := connect(t, o)
	port := s.Port()
	s.Close()
	c.Execute("PING")
	s2, err := demoserver.Start("127.0.0.1:"+strconv.Itoa(port), "", "pw")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s2.Close() })
	waitFor(t, "reconnect", c.Connected)
	expect(t, c, "PONG", "PING") // would be NOAUTH if AUTH had not been repeated
}

func TestReconnectStopsOnRejectedPassword(t *testing.T) {
	port := scripted(t,
		func(conn net.Conn) { // accepts AUTH, then drops on the next command
			r := resp.NewReader(conn)
			r.ReadReply()
			conn.Write([]byte("+OK\r\n"))
			r.ReadReply()
		},
		func(conn net.Conn) {
			resp.NewReader(conn).ReadReply()
			conn.Write([]byte("-WRONGPASS invalid username-password pair\r\n"))
		})
	var ev events
	o := fast(port, &ev)
	o.Password = "pw"
	c := connect(t, o)
	c.Execute("GET", "k")
	waitFor(t, "give up", func() bool {
		k := ev.kinds()
		return len(k) > 0 && k[len(k)-1] == redisclient.ReconnectGaveUp
	})
	ev.mu.Lock()
	last := ev.list[len(ev.list)-1]
	ev.mu.Unlock()
	if last.Attempt != 1 || !strings.Contains(last.Err.Error(), "authentication failed") {
		t.Errorf("a rejected password must not be retried: %+v", last)
	}
}

func TestCloseAndConnectCancelReconnect(t *testing.T) {
	s, _ := demoserver.Start("127.0.0.1:0", "", "")
	var ev events
	o := fast(s.Port(), &ev)
	o.RetryBase, o.RetryMax = 300*time.Millisecond, 300*time.Millisecond
	c := connect(t, o)
	s.Close()
	c.Execute("PING")
	waitFor(t, "reconnect started", func() bool { return len(ev.kinds()) > 0 })
	c.Close()
	if _, active := c.Reconnecting(); active {
		t.Error("Close must stop the reconnect")
	}
	before := len(ev.kinds())
	time.Sleep(700 * time.Millisecond)
	if after := len(ev.kinds()); after != before {
		t.Errorf("events after Close: %d -> %d", before, after)
	}
}
