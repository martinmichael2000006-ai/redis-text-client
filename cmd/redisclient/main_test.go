package main

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"redistextclient/demoserver"
)

func TestOneShot(t *testing.T) {
	s, err := demoserver.Start("127.0.0.1:0", "alice", "pw")
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	var out, errOut bytes.Buffer
	args := []string{"-p", strconv.Itoa(s.Port()), "--user", "alice", "-a", "pw", "PING"}
	code := run(args, strings.NewReader(""), &out, &errOut)
	if code != 0 || out.String() != "PONG\n" {
		t.Fatalf("code %d, out %q, err %q", code, out.String(), errOut.String())
	}
}

func startServer(t *testing.T) string {
	t.Helper()
	s, err := demoserver.Start("127.0.0.1:0", "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return strconv.Itoa(s.Port())
}

func TestOneShotPipeline(t *testing.T) {
	port := startServer(t)
	var out, errOut bytes.Buffer
	args := []string{"-p", port, "-pipeline", "SET a 1", "INCR a", `GET a`}
	if code := run(args, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("code %d, err %q", code, errOut.String())
	}
	if !strings.HasPrefix(out.String(), "1) OK\n2) (integer) 2\n3) \"2\"\n(3 commands in one batch") {
		t.Errorf("out %q", out.String())
	}
}

func TestBenchFlag(t *testing.T) {
	port := startServer(t)
	var out, errOut bytes.Buffer
	if code := run([]string{"-p", port, "-bench", "300"}, strings.NewReader(""), &out, &errOut); code != 0 {
		t.Fatalf("code %d, err %q", code, errOut.String())
	}
	for _, want := range []string{"300 x INCR", "one by one", "300 round trips", "pipelined", "1 round trip"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
}

func TestReplPipelineMode(t *testing.T) {
	port := startServer(t)
	var out, errOut bytes.Buffer
	input := "SET x 5\n:pipeline\nINCR x\nINCR x\nGET x\n:send\nGET x\n:bench 50\n:quit\n"
	if code := run([]string{"-p", port, "-retries", "0"}, strings.NewReader(input), &out, &errOut); code != 0 {
		t.Fatalf("code %d, err %q", code, errOut.String())
	}
	for _, want := range []string{"1) (integer) 6\n2) (integer) 7\n3) \"7\"", "(3 commands in one batch", "50 x INCR"} {
		if !strings.Contains(out.String(), want) {
			t.Errorf("missing %q in %q", want, out.String())
		}
	}
}
