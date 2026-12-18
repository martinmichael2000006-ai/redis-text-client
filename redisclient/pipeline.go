package redisclient

import (
	"errors"
	"net"
	"strings"
	"time"

	"redistextclient/resp"
)

// MaxPipeline is the most commands one pipeline may hold.
const MaxPipeline = 100000

// writeChunk is how much of a pipeline is written before the write deadline
// is renewed.
const writeChunk = 64 * 1024

// Pipeline sends all the commands at once, without waiting for any reply, and
// then reads the replies in the same order. It saves round trips: N commands
// cost about one network round trip instead of N.
//
// replies[i] answers cmds[i]. A server error is a resp.ServerError value in
// replies and does not stop the rest of the batch. If the connection fails,
// Pipeline returns the replies that did arrive plus the error; the commands
// after them may or may not have been executed, and they are not re-sent.
//
// Options.Timeout applies to each reply and to each 64 KiB written.
// QUIT is only allowed as the last command.
func (c *Client) Pipeline(cmds [][]string) ([]any, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.pipeline(cmds)
}

// PipelineLines parses one typed command per line (blank lines are skipped)
// and sends them as a pipeline.
func (c *Client) PipelineLines(lines []string) ([]any, error) {
	cmds := make([][]string, 0, len(lines))
	for i, line := range lines {
		if strings.TrimSpace(line) == "" {
			continue
		}
		args, err := ParseLine(line)
		if err != nil {
			return nil, newError(ErrUsage, "line %d: %v", i+1, err)
		}
		cmds = append(cmds, args)
	}
	return c.Pipeline(cmds)
}

func (c *Client) pipeline(cmds [][]string) ([]any, error) {
	switch {
	case len(cmds) == 0:
		return nil, newError(ErrUsage, "pipeline is empty")
	case len(cmds) > MaxPipeline:
		return nil, newError(ErrUsage, "a pipeline holds at most %d commands", MaxPipeline)
	}
	var wire []byte
	for i, args := range cmds {
		if len(args) == 0 {
			return nil, newError(ErrUsage, "command %d is empty", i+1)
		}
		name := strings.ToUpper(args[0])
		if unsupported[name] {
			return nil, newError(ErrUsage, "command %d: %s is not supported by this client", i+1, name)
		}
		if name == "QUIT" && i != len(cmds)-1 {
			return nil, newError(ErrUsage, "QUIT must be the last command of a pipeline")
		}
		wire = append(wire, resp.Encode(args)...)
	}
	if c.conn == nil {
		return nil, c.notConnected()
	}
	conn, reader := c.conn, c.reader

	// Write in the background while we read. If we wrote everything first,
	// a large batch could deadlock: the server stops reading while its
	// replies pile up unread, and then our write blocks too.
	timeout := c.opt.Timeout
	writeDone := make(chan error, 1)
	go func() {
		var err error
		for len(wire) > 0 && err == nil {
			n := min(len(wire), writeChunk)
			if err = conn.SetWriteDeadline(time.Now().Add(timeout)); err == nil {
				_, err = conn.Write(wire[:n])
			}
			wire = wire[n:]
		}
		if err != nil {
			conn.Close() // wakes the reader below
		}
		writeDone <- err
	}()

	replies := make([]any, 0, len(cmds))
	var err error
	for range cmds {
		if err = conn.SetReadDeadline(time.Now().Add(timeout)); err != nil {
			break
		}
		var reply any
		if reply, err = reader.ReadReply(); err != nil {
			break
		}
		replies = append(replies, reply)
	}
	if err == nil && reader.Pending() {
		err = resp.ProtocolError("server sent unexpected extra data")
	}
	if err != nil {
		conn.Close() // makes sure the writer stops
	}
	werr := <-writeDone
	if err != nil && werr != nil && errors.Is(err, net.ErrClosed) {
		err = werr // the real cause was the failed write
	}
	if err != nil {
		return replies, c.fail(err)
	}
	if last := cmds[len(cmds)-1]; strings.EqualFold(last[0], "QUIT") {
		c.close()
	}
	return replies, nil
}
