// Package resp implements RESP2 (REdis Serialization Protocol).
//
// Reply types and their Go form:
//
//	+OK        -> string
//	-ERR ...   -> ServerError (returned as a value, not as a Go error)
//	:12        -> int64
//	$5 hello   -> []byte  ($-1 -> nil)
//	*2 ...     -> []any   (*-1 -> nil)
package resp

import (
	"bufio"
	"fmt"
	"io"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf8"
)

// Limits that protect the client against broken or hostile servers.
const (
	MaxLine     = 64 * 1024
	MaxBulk     = 8 * 1024 * 1024
	MaxElements = 100_000
	MaxTotal    = 16 * 1024 * 1024
	MaxDepth    = 32
)

// ServerError is an error reply sent by the server; the connection stays usable.
type ServerError string

// ProtocolError means the peer sent bytes that are not valid RESP.
type ProtocolError string

func (e ProtocolError) Error() string { return string(e) }

func protoErr(format string, a ...any) error {
	return ProtocolError(fmt.Sprintf(format, a...))
}

// Encode turns a command into a RESP array of bulk strings (binary safe).
func Encode(args []string) []byte {
	out := []byte("*" + strconv.Itoa(len(args)) + "\r\n")
	for _, a := range args {
		out = append(out, "$"+strconv.Itoa(len(a))+"\r\n"...)
		out = append(out, a...)
		out = append(out, "\r\n"...)
	}
	return out
}

// Reader parses replies from a byte stream. TCP has no message boundaries,
// so bufio keeps reading until a complete item is available.
type Reader struct {
	br    *bufio.Reader
	total int
}

// NewReader wraps a stream such as a net.Conn.
func NewReader(r io.Reader) *Reader {
	return &Reader{br: bufio.NewReaderSize(r, MaxLine+2)}
}

// Pending reports whether unread bytes remain after a reply.
func (r *Reader) Pending() bool { return r.br.Buffered() > 0 }

// ReadReply reads exactly one complete reply.
func (r *Reader) ReadReply() (any, error) {
	r.total = 0
	return r.item(0)
}

func (r *Reader) count(n int) error {
	r.total += n
	if r.total > MaxTotal {
		return protoErr("reply is larger than the allowed limit")
	}
	return nil
}

func (r *Reader) line() (string, error) {
	b, err := r.br.ReadSlice('\n')
	if err == bufio.ErrBufferFull {
		return "", protoErr("reply line too long")
	}
	if err != nil {
		return "", err
	}
	if len(b) < 2 || b[len(b)-2] != '\r' {
		return "", protoErr("reply line is not terminated by CRLF")
	}
	if err := r.count(len(b)); err != nil {
		return "", err
	}
	return string(b[:len(b)-2]), nil
}

func parseInt(s string) (int64, error) {
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || strings.HasPrefix(s, "+") {
		return 0, protoErr("invalid integer in reply: %.40q", s)
	}
	return n, nil
}

func (r *Reader) item(depth int) (any, error) {
	line, err := r.line()
	if err != nil {
		return nil, err
	}
	if line == "" {
		return nil, protoErr("empty reply line")
	}
	kind, rest := line[0], line[1:]
	switch kind {
	case '+':
		return rest, nil
	case '-':
		return ServerError(rest), nil
	case ':':
		return parseInt(rest)
	case '$':
		n, err := parseInt(rest)
		if err != nil || n == -1 {
			return nil, err
		}
		if n < 0 || n > MaxBulk {
			return nil, protoErr("invalid bulk length: %d", n)
		}
		if err := r.count(int(n) + 2); err != nil {
			return nil, err
		}
		data := make([]byte, n+2)
		if _, err := io.ReadFull(r.br, data); err != nil {
			return nil, err
		}
		if string(data[n:]) != "\r\n" {
			return nil, protoErr("bulk string is not terminated by CRLF")
		}
		return data[:n], nil
	case '*':
		n, err := parseInt(rest)
		if err != nil || n == -1 {
			return nil, err
		}
		if n < 0 || n > MaxElements {
			return nil, protoErr("invalid array length: %d", n)
		}
		if depth >= MaxDepth {
			return nil, protoErr("reply is nested too deeply")
		}
		list := []any{}
		for i := int64(0); i < n; i++ {
			v, err := r.item(depth + 1)
			if err != nil {
				return nil, err
			}
			list = append(list, v)
		}
		return list, nil
	}
	return nil, protoErr("unknown reply type: %.40q", line)
}

// quote shows bytes as a quoted string with control characters escaped.
func quote(data []byte) string {
	var b strings.Builder
	b.WriteByte('"')
	for i := 0; i < len(data); {
		c, size := utf8.DecodeRune(data[i:])
		switch {
		case c == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x%02x`, data[i])
		case c == '"' || c == '\\':
			b.WriteByte('\\')
			b.WriteRune(c)
		case unicode.IsPrint(c):
			b.WriteRune(c)
		default:
			q := strconv.QuoteRune(c)
			b.WriteString(q[1 : len(q)-1])
		}
		i += size
	}
	b.WriteByte('"')
	return b.String()
}

// safe strips terminal control characters from server-supplied text.
func safe(s string) string {
	return strings.Map(func(c rune) rune {
		if unicode.IsPrint(c) {
			return c
		}
		return '?'
	}, s)
}

// Format renders a reply the way redis-cli does.
func Format(reply any) string { return format(reply, "") }

func format(reply any, indent string) string {
	switch v := reply.(type) {
	case nil:
		return "(nil)"
	case ServerError:
		return "(error) " + safe(string(v))
	case int64:
		return "(integer) " + strconv.FormatInt(v, 10)
	case []byte:
		return quote(v)
	case string:
		return safe(v)
	case []any:
		if len(v) == 0 {
			return "(empty array)"
		}
		lines := make([]string, len(v))
		for i, item := range v {
			prefix := strconv.Itoa(i+1) + ") "
			lines[i] = prefix + format(item, indent+strings.Repeat(" ", len(prefix)))
			if i > 0 {
				lines[i] = indent + lines[i]
			}
		}
		return strings.Join(lines, "\n")
	}
	return safe(fmt.Sprint(reply))
}

// FormatPipeline renders the replies of a pipeline as a numbered list, one
// entry per command, in the order the commands were sent.
func FormatPipeline(replies []any) string {
	lines := make([]string, len(replies))
	for i, r := range replies {
		text := strings.ReplaceAll(Format(r), "\n", "\n   ")
		lines[i] = strconv.Itoa(i+1) + ") " + text
	}
	return strings.Join(lines, "\n")
}
