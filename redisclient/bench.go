package redisclient

import (
	"fmt"
	"strconv"
	"time"

	"redistextclient/resp"
)

// BenchKey is the only key Benchmark touches. It is deleted afterwards.
const BenchKey = "rtc-bench:counter"

// BenchResult compares sending the same commands one by one with sending
// them as one pipeline.
type BenchResult struct {
	Commands   int
	Sequential time.Duration // one command, wait for the reply, repeat
	Pipelined  time.Duration // all commands at once, then all replies
}

// Speedup is how many times faster the pipeline was.
func (r BenchResult) Speedup() float64 {
	if r.Pipelined <= 0 {
		return 0
	}
	return float64(r.Sequential) / float64(r.Pipelined)
}

func ms(d time.Duration) string {
	return strconv.FormatFloat(float64(d.Microseconds())/1000, 'f', 1, 64) + " ms"
}

func (r BenchResult) String() string {
	return fmt.Sprintf("%d x INCR %s\n"+
		"  one by one : %10s   (%d round trips)\n"+
		"  pipelined  : %10s   (1 round trip)\n"+
		"  pipelining was %.1fx faster; the replies were checked and came back in order",
		r.Commands, BenchKey, ms(r.Sequential), r.Commands, ms(r.Pipelined), r.Speedup())
}

// Benchmark runs n INCR commands on BenchKey twice, first one by one and then
// as a pipeline, and checks that the replies are 1..n in order both times.
func (c *Client) Benchmark(n int) (BenchResult, error) {
	res := BenchResult{Commands: n}
	if n < 1 || n > MaxPipeline {
		return res, newError(ErrUsage, "benchmark size must be between 1 and %d", MaxPipeline)
	}
	check := func(i int, reply any) error {
		if v, ok := reply.(int64); !ok || v != int64(i+1) {
			return newError(ErrProtocol, "benchmark: INCR #%d got %s, expected %d",
				i+1, resp.Format(reply), i+1)
		}
		return nil
	}
	reset := func() error {
		_, err := c.Execute("DEL", BenchKey)
		return err
	}
	if err := reset(); err != nil {
		return res, err
	}
	defer reset()

	started := time.Now()
	for i := 0; i < n; i++ {
		reply, err := c.Execute("INCR", BenchKey)
		if err != nil {
			return res, err
		}
		if err := check(i, reply); err != nil {
			return res, err
		}
	}
	res.Sequential = time.Since(started)
	if err := reset(); err != nil {
		return res, err
	}

	cmds := make([][]string, n)
	for i := range cmds {
		cmds[i] = []string{"INCR", BenchKey}
	}
	started = time.Now()
	replies, err := c.Pipeline(cmds)
	res.Pipelined = time.Since(started)
	if err != nil {
		return res, err
	}
	for i, reply := range replies {
		if err := check(i, reply); err != nil {
			return res, err
		}
	}
	return res, nil
}
