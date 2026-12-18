package tests

import (
	"errors"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"redistextclient/demoserver"
	"redistextclient/redisclient"
	"redistextclient/resp"
)

func server(t *testing.T, user, password string) int {
	t.Helper()
	s, err := demoserver.Start("127.0.0.1:0", user, password)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s.Port()
}

func newClient(t *testing.T, o redisclient.Options) (*redisclient.Client, error) {
	t.Helper()
	if o.Host == "" {
		o.Host = "127.0.0.1"
	}
	if o.Timeout == 0 {
		o.Timeout = 2 * time.Second
	}
	c, err := redisclient.New(o)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(c.Close)
	return c, c.Connect()
}

func connect(t *testing.T, o redisclient.Options) *redisclient.Client {
	t.Helper()
	c, err := newClient(t, o)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func expect(t *testing.T, c *redisclient.Client, want any, args ...string) {
	t.Helper()
	got, err := c.Execute(args...)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Errorf("%v: got %#v, %v; want %#v", args, got, err, want)
	}
}

func expectServerError(t *testing.T, c *redisclient.Client, args ...string) {
	t.Helper()
	got, err := c.Execute(args...)
	if _, ok := got.(resp.ServerError); !ok || err != nil {
		t.Errorf("%v: expected a server error, got %#v, %v", args, got, err)
	}
}

func TestCommands(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	expect(t, c, "PONG", "PING")
	expect(t, c, "OK", "SET", "name", "Ali Hassan")
	expect(t, c, []byte("Ali Hassan"), "GET", "name")
	expect(t, c, int64(1), "DEL", "name")
	expect(t, c, nil, "GET", "name")
	expect(t, c, int64(1), "INCR", "n")
	expect(t, c, int64(0), "DECR", "n")
	expect(t, c, int64(2), "RPUSH", "l", "a", "b")
	expect(t, c, []any{[]byte("a"), []byte("b")}, "LRANGE", "l", "0", "-1")
	expect(t, c, int64(2), "DBSIZE")
}

func TestExpiry(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	expect(t, c, "OK", "SET", "k", "v", "PX", "50")
	time.Sleep(120 * time.Millisecond)
	expect(t, c, nil, "GET", "k")
	expect(t, c, int64(-2), "TTL", "k")
}

func TestBinaryAndLargeValue(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	value := strings.Repeat("\x00\r\n\xff", 250_000)
	expect(t, c, "OK", "SET", "b", value)
	expect(t, c, []byte(value), "GET", "b")
}

func TestServerErrorsKeepConnection(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	expect(t, c, "OK", "SET", "s", "abc")
	expectServerError(t, c, "NOPE")
	expectServerError(t, c, "GET")
	expectServerError(t, c, "INCR", "s")
	if _, err := c.Execute("subscribe", "x"); !errors.Is(err, redisclient.ErrUsage) {
		t.Error("subscribe:", err)
	}
	if !c.Connected() {
		t.Error("connection was closed")
	}
}

func TestTimeoutThenReconnect(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", ""), Timeout: 200 * time.Millisecond})
	if _, err := c.Execute("DEBUG-SLEEP", "0.6"); !errors.Is(err, redisclient.ErrTimeout) {
		t.Fatal(err)
	}
	if _, err := c.Execute("PING"); !errors.Is(err, redisclient.ErrNotConnected) {
		t.Fatal(err)
	}
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	expect(t, c, "PONG", "PING")
}

func TestQuit(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	expect(t, c, "OK", "QUIT")
	if c.Connected() {
		t.Error("still connected")
	}
}

func TestConcurrentUse(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				if _, err := c.Execute("INCR", "x"); err != nil {
					t.Error(err)
				}
			}
		}()
	}
	wg.Wait()
	expect(t, c, []byte("200"), "GET", "x")
}

func TestPasswordAuth(t *testing.T) {
	port := server(t, "", "s3cret")
	expect(t, connect(t, redisclient.Options{Port: port, Password: "s3cret"}), "PONG", "PING")
	if _, err := newClient(t, redisclient.Options{Port: port, Password: "bad"}); !errors.Is(err, redisclient.ErrConnect) {
		t.Error(err)
	}
	expectServerError(t, connect(t, redisclient.Options{Port: port}), "PING")
}

func TestUserAuth(t *testing.T) {
	port := server(t, "alice", "s3cret")
	expect(t, connect(t, redisclient.Options{Port: port, Username: "alice", Password: "s3cret"}), "PONG", "PING")
	for _, o := range []redisclient.Options{
		{Port: port, Username: "bob", Password: "s3cret"},
		{Port: port, Username: "alice", Password: "bad"},
		{Port: port, Password: "s3cret"},
	} {
		if _, err := newClient(t, o); !errors.Is(err, redisclient.ErrConnect) {
			t.Error(o.Username, err)
		}
	}
}

func TestInvalidSettings(t *testing.T) {
	ok := redisclient.Options{Host: "h", Port: 1, Timeout: time.Second}
	for _, change := range []func(*redisclient.Options){
		func(o *redisclient.Options) { o.Host = "" },
		func(o *redisclient.Options) { o.Port = 0 },
		func(o *redisclient.Options) { o.Port = 70000 },
		func(o *redisclient.Options) { o.Timeout = 0 },
		func(o *redisclient.Options) { o.Username = "u" },
	} {
		o := ok
		change(&o)
		if _, err := redisclient.New(o); !errors.Is(err, redisclient.ErrUsage) {
			t.Errorf("%+v: %v", o, err)
		}
	}
}

func TestConnectFailures(t *testing.T) {
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	for _, o := range []redisclient.Options{{Port: port}, {Host: "no-such-host.invalid", Port: 6379}} {
		if _, err := newClient(t, o); !errors.Is(err, redisclient.ErrConnect) {
			t.Error(err)
		}
	}
}

// fake accepts one connection and lets behave misbehave.
func fake(t *testing.T, behave func(net.Conn)) int {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		conn.Read(make([]byte, 4096))
		behave(conn)
	}()
	return ln.Addr().(*net.TCPAddr).Port
}

func TestBrokenServers(t *testing.T) {
	cases := []struct {
		name   string
		behave func(net.Conn)
		want   error
	}{
		{"closes mid reply", func(c net.Conn) { c.Write([]byte("$10\r\nabc")) }, redisclient.ErrConnectionLost},
		{"garbage", func(c net.Conn) { c.Write([]byte("HTTP/1.1 200\r\n")) }, redisclient.ErrProtocol},
		{"slow trickle", func(c net.Conn) {
			c.Write([]byte("$100\r\n"))
			for i := 0; i < 40; i++ {
				time.Sleep(50 * time.Millisecond)
				c.Write([]byte("a"))
			}
		}, redisclient.ErrTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := connect(t, redisclient.Options{Port: fake(t, tc.behave), Timeout: 300 * time.Millisecond})
			started := time.Now()
			if _, err := c.Execute("GET", "k"); !errors.Is(err, tc.want) {
				t.Error(err)
			}
			if c.Connected() || time.Since(started) > 1500*time.Millisecond {
				t.Error("connection not closed in time")
			}
		})
	}
}
