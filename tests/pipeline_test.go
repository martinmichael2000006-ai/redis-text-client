package tests

import (
	"bufio"
	"errors"
	"net"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"redistextclient/demoserver"
	"redistextclient/redisclient"
	"redistextclient/resp"
)

func TestPipelineRepliesInOrder(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	replies, err := c.Pipeline([][]string{
		{"SET", "a", "1"}, {"INCR", "a"}, {"GET", "a"}, {"NOSUCH"}, {"GET", "missing"},
		{"RPUSH", "l", "x", "y"}, {"LRANGE", "l", "0", "-1"}, {"PING"},
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []any{"OK", int64(2), []byte("2"), nil, nil, int64(2), []any{[]byte("x"), []byte("y")}, "PONG"}
	if _, ok := replies[3].(resp.ServerError); !ok { // a server error is a reply, not a failure
		t.Errorf("reply 4: %#v", replies[3])
	}
	replies[3] = nil
	if !reflect.DeepEqual(replies, want) {
		t.Errorf("got %#v\nwant %#v", replies, want)
	}
	expect(t, c, "PONG", "PING") // the connection is still in sync afterwards
}

func TestPipelineLines(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	replies, err := c.PipelineLines([]string{`SET name "Ali Hassan"`, "", "  ", "GET name"})
	if err != nil || len(replies) != 2 || !reflect.DeepEqual(replies[1], []byte("Ali Hassan")) {
		t.Fatalf("%#v %v", replies, err)
	}
	if got := resp.FormatPipeline(replies); got != "1) OK\n2) \"Ali Hassan\"" {
		t.Errorf("FormatPipeline: %q", got)
	}
	if _, err := c.PipelineLines([]string{`GET "oops`}); !errors.Is(err, redisclient.ErrUsage) {
		t.Error(err)
	}
}

func TestPipelineRejectsBadInputBeforeSending(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	for name, cmds := range map[string][][]string{
		"empty pipeline": nil,
		"empty command":  {{"PING"}, {}},
		"unsupported":    {{"PING"}, {"SUBSCRIBE", "ch"}},
		"quit not last":  {{"QUIT"}, {"PING"}},
	} {
		if _, err := c.Pipeline(cmds); !errors.Is(err, redisclient.ErrUsage) {
			t.Errorf("%s: %v", name, err)
		}
	}
	expect(t, c, "PONG", "PING") // nothing was sent, so nothing is waiting to be read
}

func TestPipelineQuitLast(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", "")})
	replies, err := c.Pipeline([][]string{{"PING"}, {"QUIT"}})
	if err != nil || !reflect.DeepEqual(replies, []any{"PONG", "OK"}) || c.Connected() {
		t.Errorf("%#v %v connected=%v", replies, err, c.Connected())
	}
}

func TestPipelineNotConnected(t *testing.T) {
	c, _ := redisclient.New(redisclient.Options{Host: "127.0.0.1", Port: 1, Timeout: time.Second})
	if _, err := c.Pipeline([][]string{{"PING"}}); !errors.Is(err, redisclient.ErrNotConnected) {
		t.Error(err)
	}
}

// Both directions carry tens of megabytes. A client that wrote the whole batch
// before reading anything would deadlock here.
func TestPipelineLargeBatchDoesNotDeadlock(t *testing.T) {
	c := connect(t, redisclient.Options{Port: server(t, "", ""), Timeout: 10 * time.Second})
	payload := strings.Repeat("x", 16*1024)
	cmds := make([][]string, 2000)
	for i := range cmds {
		cmds[i] = []string{"ECHO", payload}
	}
	replies, err := c.Pipeline(cmds)
	if err != nil || len(replies) != len(cmds) {
		t.Fatalf("%d replies, %v", len(replies), err)
	}
	if string(replies[1999].([]byte)) != payload {
		t.Error("payload damaged")
	}
}

func TestPipelinePartialFailureKeepsReceivedReplies(t *testing.T) {
	port := fake(t, func(conn net.Conn) { conn.Write([]byte("+ONE\r\n:2\r\n")) }) // then closes
	c := connect(t, redisclient.Options{Port: port, Timeout: 500 * time.Millisecond})
	replies, err := c.Pipeline([][]string{{"A"}, {"B"}, {"C"}, {"D"}})
	if !errors.Is(err, redisclient.ErrConnectionLost) || !reflect.DeepEqual(replies, []any{"ONE", int64(2)}) {
		t.Errorf("%#v %v", replies, err)
	}
	if c.Connected() {
		t.Error("connection must be closed")
	}
}

func TestPipelineTimeout(t *testing.T) {
	port := fake(t, func(conn net.Conn) { conn.Write([]byte("+ONE\r\n")); time.Sleep(2 * time.Second) })
	c := connect(t, redisclient.Options{Port: port, Timeout: 300 * time.Millisecond})
	started := time.Now()
	replies, err := c.Pipeline([][]string{{"A"}, {"B"}})
	if !errors.Is(err, redisclient.ErrTimeout) || len(replies) != 1 || time.Since(started) > 1500*time.Millisecond {
		t.Errorf("%#v %v after %v", replies, err, time.Since(started))
	}
}

func TestPipelineExtraDataIsProtocolError(t *testing.T) {
	port := fake(t, func(conn net.Conn) { conn.Write([]byte("+ONE\r\n+TWO\r\n")) })
	c := connect(t, redisclient.Options{Port: port, Timeout: 500 * time.Millisecond})
	if _, err := c.Pipeline([][]string{{"A"}}); !errors.Is(err, redisclient.ErrProtocol) {
		t.Error(err)
	}
}

// A pipeline sends everything before the first reply arrives.
func TestPipelineSendsBeforeReplies(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	seen := make(chan int, 1)
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		br := bufio.NewReader(conn)
		r := resp.NewReader(br)
		n := 0
		for n < 5 { // read all five requests before answering any of them
			if _, err := r.ReadReply(); err != nil {
				return
			}
			n++
		}
		seen <- n
		for i := 0; i < 5; i++ {
			conn.Write([]byte(":" + strconv.Itoa(i) + "\r\n"))
		}
	}()
	c := connect(t, redisclient.Options{Port: ln.Addr().(*net.TCPAddr).Port})
	cmds := [][]string{{"INCR", "k"}, {"INCR", "k"}, {"INCR", "k"}, {"INCR", "k"}, {"INCR", "k"}}
	replies, err := c.Pipeline(cmds)
	if err != nil || len(replies) != 5 || replies[4] != int64(4) {
		t.Fatalf("%#v %v", replies, err)
	}
	select {
	case n := <-seen:
		if n != 5 {
			t.Error(n)
		}
	default:
		t.Error("server never saw all requests")
	}
}

func TestBenchmarkShowsRoundTripSavings(t *testing.T) {
	s, err := demoserver.Start("127.0.0.1:0", "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	s.SetLatency(2 * time.Millisecond) // pretend the server is across a network
	c := connect(t, redisclient.Options{Port: s.Port(), Timeout: 5 * time.Second})
	res, err := c.Benchmark(200)
	if err != nil {
		t.Fatal(err)
	}
	// 200 round trips of 2 ms vs. a handful.
	if res.Sequential < 300*time.Millisecond || res.Speedup() < 5 {
		t.Errorf("sequential %v pipelined %v (%.1fx)", res.Sequential, res.Pipelined, res.Speedup())
	}
	expect(t, c, int64(0), "EXISTS", redisclient.BenchKey) // cleaned up
	if !strings.Contains(res.String(), "faster") {
		t.Error(res.String())
	}
	if _, err := c.Benchmark(0); !errors.Is(err, redisclient.ErrUsage) {
		t.Error(err)
	}
}
