package tests

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"redistextclient/redisclient"
)

// realRedis uses REDIS_HOST/REDIS_PORT, or starts a private redis-server.
// It returns the options to reach it, or skips the test.
func realRedis(t *testing.T, extra ...string) redisclient.Options {
	t.Helper()
	if host := os.Getenv("REDIS_HOST"); host != "" && len(extra) == 0 {
		port, err := strconv.Atoi(os.Getenv("REDIS_PORT"))
		if err != nil {
			port = 6379
		}
		return redisclient.Options{Host: host, Port: port,
			Username: os.Getenv("REDIS_USERNAME"), Password: os.Getenv("REDIS_PASSWORD")}
	}
	path, err := exec.LookPath("redis-server")
	if err != nil {
		t.Skip("no real Redis available (set REDIS_HOST or install redis-server)")
	}
	ln, _ := net.Listen("tcp", "127.0.0.1:0")
	port := ln.Addr().(*net.TCPAddr).Port
	ln.Close()
	args := append([]string{"--port", strconv.Itoa(port), "--bind", "127.0.0.1",
		"--save", "", "--appendonly", "no", "--dir", t.TempDir()}, extra...)
	cmd := exec.Command(path, args...)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cmd.Process.Kill(); cmd.Wait() })
	for i := 0; i < 100; i++ {
		conn, err := net.Dial("tcp", "127.0.0.1:"+strconv.Itoa(port))
		if err == nil {
			conn.Close()
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
	return redisclient.Options{Host: "127.0.0.1", Port: port}
}

func TestRealRedisCommands(t *testing.T) {
	c := connect(t, realRedis(t))
	defer c.Execute("DEL", "rtc-test:s", "rtc-test:n", "rtc-test:l")
	c.Execute("DEL", "rtc-test:s", "rtc-test:n", "rtc-test:l")
	expect(t, c, "PONG", "PING")
	expect(t, c, "OK", "SET", "rtc-test:s", "a\x00\r\nb")
	expect(t, c, []byte("a\x00\r\nb"), "GET", "rtc-test:s")
	expect(t, c, int64(1), "INCR", "rtc-test:n")
	expect(t, c, int64(2), "RPUSH", "rtc-test:l", "a", "b")
	expect(t, c, []any{[]byte("a"), []byte("b")}, "LRANGE", "rtc-test:l", "0", "-1")
	expect(t, c, int64(1), "EXPIRE", "rtc-test:n", "100")
	expectServerError(t, c, "INCR", "rtc-test:s")
	expect(t, c, []any{}, "LRANGE", "rtc-test:none", "0", "-1")
	expect(t, c, "OK", "QUIT")
}

func TestRealRedisTimeout(t *testing.T) {
	o := realRedis(t)
	o.Timeout = 200 * time.Millisecond
	c := connect(t, o)
	// BLPOP on an empty key blocks on the server longer than the timeout.
	if _, err := c.Execute("BLPOP", "rtc-test:empty", "1"); !errors.Is(err, redisclient.ErrTimeout) {
		t.Fatal(err)
	}
	if err := c.Connect(); err != nil {
		t.Fatal(err)
	}
	expect(t, c, "PONG", "PING")
}

func TestRealRedisPasswordAndACL(t *testing.T) {
	o := realRedis(t, "--requirepass", "pw", "--user", "alice", "on", ">s3cret", "~*", "+@all")
	for _, good := range [][2]string{{"", "pw"}, {"alice", "s3cret"}} {
		o.Username, o.Password = good[0], good[1]
		expect(t, connect(t, o), "PONG", "PING")
	}
	o.Username, o.Password = "alice", "wrong"
	if _, err := newClient(t, o); !errors.Is(err, redisclient.ErrConnect) {
		t.Error(err)
	}
	o.Username, o.Password = "", ""
	expectServerError(t, connect(t, o), "PING")
}
