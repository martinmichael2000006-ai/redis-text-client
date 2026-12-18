// Command redisclient is the command-line front end.
//
//	go run ./cmd/redisclient [options] [command ...]
//	go run ./cmd/redisclient -pipeline "SET a 1" "INCR a" "GET a"
//	go run ./cmd/redisclient -bench 1000
package main

import (
	"bufio"
	"flag"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"redistextclient/redisclient"
	"redistextclient/resp"
)

const help = `Type a server command, e.g.  SET name "Ali Hassan"
Local commands:
  :pipeline        start a batch: type one command per line, then :send
  :send / :cancel  send the batch in one go / throw it away
  :bench [N]       compare N commands one by one and pipelined (default 1000)
  :reconnect       connect again by hand
  :help   :quit`

const defaultBench = 1000

func main() { os.Exit(run(os.Args[1:], os.Stdin, os.Stdout, os.Stderr)) }

// syncWriter lets the reconnect goroutine and the prompt share the output.
type syncWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (s *syncWriter) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.w.Write(p)
}

func run(argv []string, in io.Reader, rawOut, errOut io.Writer) int {
	out := &syncWriter{w: rawOut}
	fs := flag.NewFlagSet("redisclient", flag.ContinueOnError)
	fs.SetOutput(errOut)
	var opt redisclient.Options
	var seconds, retrySeconds float64
	var pipeline bool
	var bench int
	fs.StringVar(&opt.Host, "host", "127.0.0.1", "server host")
	fs.IntVar(&opt.Port, "port", 6379, "server port")
	fs.IntVar(&opt.Port, "p", 6379, "server port")
	fs.Float64Var(&seconds, "timeout", 5, "seconds to wait for connect/reply")
	fs.Float64Var(&seconds, "t", 5, "seconds to wait for connect/reply")
	fs.StringVar(&opt.Username, "user", "", "ACL user name (Redis 6+)")
	fs.StringVar(&opt.Password, "password", "", "send AUTH after connecting")
	fs.StringVar(&opt.Password, "a", "", "send AUTH after connecting")
	fs.IntVar(&opt.MaxRetries, "retries", 5, "interactive mode: reconnect attempts after the connection is lost (0 = off)")
	fs.Float64Var(&retrySeconds, "retry-base", 0.5, "seconds before the first reconnect attempt; doubles each time")
	fs.BoolVar(&pipeline, "pipeline", false, "send every argument as one command, all at once")
	fs.IntVar(&bench, "bench", 0, "compare N commands one by one and pipelined, then exit")
	if err := fs.Parse(argv); err != nil {
		return 2
	}
	opt.Timeout = time.Duration(seconds * float64(time.Second))
	opt.RetryBase = time.Duration(retrySeconds * float64(time.Second))
	command := fs.Args()
	interactive := len(command) == 0 && bench == 0
	if !interactive {
		opt.MaxRetries = 0 // a one-shot run has nothing to reconnect for
	}
	var client *redisclient.Client
	opt.OnReconnect = func(ev redisclient.ReconnectEvent) {
		fmt.Fprintf(out, "\n[reconnect] %s\n", ev)
		if ev.Kind != redisclient.ReconnectWaiting {
			fmt.Fprint(out, prompt(client))
		}
	}
	client, err := redisclient.New(opt)
	if err != nil {
		fmt.Fprintln(errOut, "error:", err)
		return 2
	}
	defer client.Close()
	if err := client.Connect(); err != nil {
		fmt.Fprintln(errOut, "error:", err)
		if !interactive {
			return 1
		}
	}
	switch {
	case interactive:
		return repl(client, in, out)
	case bench != 0:
		return runBench(client, bench, out, errOut)
	case pipeline:
		return runPipeline(client, command, out, errOut)
	}
	reply, err := client.Execute(command...)
	if err != nil {
		fmt.Fprintln(errOut, "error:", err)
		return 1
	}
	fmt.Fprintln(out, resp.Format(reply))
	if _, failed := reply.(resp.ServerError); failed {
		return 1
	}
	return 0
}

func runBench(client *redisclient.Client, n int, out io.Writer, errOut io.Writer) int {
	res, err := client.Benchmark(n)
	if err != nil {
		fmt.Fprintln(errOut, "error:", err)
		return 1
	}
	fmt.Fprintln(out, res)
	return 0
}

// runPipeline sends the lines as one batch and prints the numbered replies.
func runPipeline(client *redisclient.Client, lines []string, out, errOut io.Writer) int {
	started := time.Now()
	replies, err := client.PipelineLines(lines)
	elapsed := time.Since(started)
	if len(replies) > 0 {
		fmt.Fprintln(out, resp.FormatPipeline(replies))
	}
	if err != nil {
		fmt.Fprintf(errOut, "error: %v (%d of %d replies received)\n", err, len(replies), len(lines))
		return 1
	}
	fmt.Fprintf(out, "(%d commands in one batch, %.1f ms)\n", len(replies), float64(elapsed.Microseconds())/1000)
	for _, r := range replies {
		if _, failed := r.(resp.ServerError); failed {
			return 1
		}
	}
	return 0
}

func prompt(client *redisclient.Client) string {
	state := ""
	if client != nil && !client.Connected() {
		state = " (disconnected)"
		if _, active := client.Reconnecting(); active {
			state = " (reconnecting)"
		}
	}
	return client.Address() + state + "> "
}

func repl(client *redisclient.Client, in io.Reader, out io.Writer) int {
	fmt.Fprintln(out, help)
	scanner := bufio.NewScanner(in)
	scanner.Buffer(make([]byte, 4096), 1<<20)
	var batch []string
	collecting := false
	for {
		if collecting {
			fmt.Fprintf(out, "pipeline(%d)> ", len(batch))
		} else {
			fmt.Fprint(out, prompt(client))
		}
		if !scanner.Scan() {
			fmt.Fprintln(out)
			if err := scanner.Err(); err != nil {
				fmt.Fprintln(out, "error:", err)
				return 1
			}
			return 0
		}
		line := strings.TrimSpace(scanner.Text())
		fields := strings.Fields(line)
		switch {
		case line == "":
		case line == ":quit" || line == "exit":
			return 0
		case line == ":help":
			fmt.Fprintln(out, help)
		case line == ":reconnect":
			if err := client.Connect(); err != nil {
				fmt.Fprintln(out, "error:", err)
			} else {
				fmt.Fprintln(out, "connected")
			}
		case line == ":pipeline":
			collecting, batch = true, nil
			fmt.Fprintln(out, "type one command per line; :send to run them all at once, :cancel to drop them")
		case line == ":cancel":
			collecting, batch = false, nil
		case line == ":send":
			if !collecting {
				fmt.Fprintln(out, "no batch started; type :pipeline first")
				continue
			}
			collecting = false
			runPipeline(client, batch, out, out)
			batch = nil
		case fields[0] == ":bench":
			n := defaultBench
			if len(fields) > 1 {
				v, err := strconv.Atoi(fields[1])
				if err != nil {
					fmt.Fprintln(out, "error: :bench needs a number, e.g. :bench 1000")
					continue
				}
				n = v
			}
			runBench(client, n, out, out)
		case collecting:
			batch = append(batch, line)
		default:
			reply, err := client.ExecuteLine(line)
			if err != nil {
				fmt.Fprintln(out, "error:", err)
				continue
			}
			fmt.Fprintln(out, resp.Format(reply))
			if strings.EqualFold(fields[0], "QUIT") {
				return 0
			}
		}
	}
}
