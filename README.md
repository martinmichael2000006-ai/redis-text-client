# Redis-Style Text Client (Systems Programming, project #59)

A TCP client for Redis-like servers (RESP2), written in Go, with a CLI and a browser GUI.
It sends commands, shows replies, enforces timeouts and reports errors cleanly.

## Prerequisites
Go 1.21 or newer and a web browser. No third-party modules.

## Run
Run all commands from this folder.

| What | Command |
|---|---|
| GUI + demo server | `run_gui.bat` (Windows) or `./run_gui.sh` |
| Demo server only | `go run ./cmd/demoserver` |
| Interactive CLI | `go run ./cmd/redisclient` |
| One command | `go run ./cmd/redisclient GET name` |
| Pipelining, one batch | `go run ./cmd/redisclient -pipeline "SET a 1" "INCR a" "GET a"` |
| Pipelining benchmark | `go run ./cmd/redisclient -bench 1000` |
| Demo server with fake network delay | `go run ./cmd/demoserver -latency 2ms` |
| Tests | `go test -v ./...` |

The GUI is at http://127.0.0.1:8080/. The CLI needs a server, so start the demo server in another terminal first.

## Options
- CLI: `-host`, `-p`/`-port`, `-t`/`-timeout` (seconds), `-a`/`-password`, `-user`. Put options before the command.
- CLI reconnect: `-retries N` (default 5, 0 = off), `-retry-base SECONDS` (default 0.5). Interactive mode only.
- CLI batch: `-pipeline` (every argument is one command), `-bench N`.
- GUI: `-gui-port N`, `-no-demo-server`, `-no-browser`, `-latency 2ms` (delay of the built-in demo server).
- A password given with `-a` is visible in the process list and shell history.

## Usage example
    127.0.0.1:6379> SET name "Ali Hassan"
    OK
    127.0.0.1:6379> GET name
    "Ali Hassan"

## Pipelining
`Client.Pipeline(cmds)` writes all commands in one go and then reads the replies in the same
order, instead of waiting for each reply before sending the next command. What it reduces is the
number of **round trips**: N commands cost about one trip instead of N, so the gain grows with the
network delay. Replies are matched to commands by position (`replies[i]` answers `cmds[i]`);
a server error is just one of the replies and does not stop the batch.

- Interactive CLI: type `:pipeline`, then one command per line, then `:send`. `:bench 1000`
  runs 1000 `INCR`s one by one and then pipelined and prints both times.
- GUI: ready-made example batches (click one to send it), the "Pipelining" box (one command per line) and the benchmark button.
- To see the effect on loopback, start the server with `-latency 2ms`:
  1000 commands take about 2.4 s one by one and about 10 ms pipelined.
- The benchmark only touches the key `rtc-bench:counter` and deletes it afterwards.
- A large batch is written in the background while replies are read, so it cannot deadlock.
  If the connection breaks half way, the replies already received are returned together with the
  error, and the remaining commands are not re-sent.

## Reconnect with exponential backoff and jitter
If the connection is lost (server went down, timeout, malformed reply) and `MaxRetries > 0`,
the client opens a new connection in the background. The wait before attempt n is
`RetryBase * 2^(n-1)` (0.5 s, 1 s, 2 s, 4 s, 8 s ...), capped at `RetryMax` (30 s), plus a random
extra of up to 20 % (the jitter, so that many clients do not all retry at the same moment).
After `MaxRetries` failed attempts it gives up. It also gives up at once if the server rejects the
password, because retrying cannot help.

**Only the connection is restored, never the command.** The command that failed is reported as
failed and is not sent again, so an `INCR` cannot be applied twice. The caller decides whether to
run it again. AUTH is repeated on the new connection; other per-connection state is not restored.

Demo: start `go run ./cmd/demoserver`, start the CLI, type `SET k 1`, stop the server with Ctrl+C,
type any command (it fails and the client starts reconnecting), start the server again.
The CLI prints each attempt and then `reconnected`. In the GUI the status bar shows
"Reconnecting, attempt n of N" and the same messages appear in the log (the Retries field
controls it). Reconnect is off by default in the library; the CLI and GUI turn it on with 5 attempts.

## Demo server commands
PING, ECHO, SET (EX/PX), GET, DEL, EXISTS, INCR, DECR, EXPIRE, TTL, KEYS,
LPUSH, RPUSH, LRANGE, DBSIZE, FLUSHDB, AUTH, QUIT, DEBUG-SLEEP.
`-latency D` adds a simulated network delay per request (batches share one delay).

## Tests against a real Redis
`tests/real_redis_test.go` uses `REDIS_HOST` / `REDIS_PORT` (and optional
`REDIS_USERNAME` / `REDIS_PASSWORD`) if set, otherwise it starts a private
`redis-server` from PATH. Without either, the tests are skipped. The password/ACL
test always needs `redis-server` or is skipped when `REDIS_HOST` is not set.
Only keys starting with `rtc-test:` are touched.

## Layout
    resp/          protocol encoding, parsing, formatting
    redisclient/   TCP client (client.go: reconnect, pipeline.go, bench.go), errors, line parsing
    demoserver/    in-memory test server
    gui/           local HTTP bridge and index.html (embedded in the binary)
    cmd/           the three programs: redisclient, demoserver, gui
    tests/         protocol, client, pipeline, reconnect, failure, GUI and real-Redis tests

## Known limitations
- No SUBSCRIBE/MONITOR streaming, TLS or RESP3.
- Commands are never retried automatically: a retry could run a command twice. Reconnect only
  restores the connection, and a lost connection is noticed when the next command is sent.
- The GUI holds one connection shared by all open tabs.
- Tested on Linux and Windows; not yet tested on macOS.
- The demo server is for testing only: in memory, no persistence.
