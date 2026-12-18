package tests

import (
	"bytes"
	"reflect"
	"strings"
	"testing"
	"testing/iotest"

	"redistextclient/redisclient"
	"redistextclient/resp"
)

func parse(s string) (any, error) {
	return resp.NewReader(iotest.OneByteReader(strings.NewReader(s))).ReadReply()
}

func TestEncodeUsesByteLength(t *testing.T) {
	got := resp.Encode([]string{"SET", "k", "é"})
	want := "*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$2\r\né\r\n"
	if !bytes.Equal(got, []byte(want)) {
		t.Fatalf("got %q", got)
	}
}

func TestParseAllTypesOneByteAtATime(t *testing.T) {
	cases := map[string]any{
		"+OK\r\n":                  "OK",
		"-ERR x\r\n":               resp.ServerError("ERR x"),
		":-12\r\n":                 int64(-12),
		"$4\r\na\r\nb\r\n":         []byte("a\r\nb"),
		"$-1\r\n":                  nil,
		"*-1\r\n":                  nil,
		"*0\r\n":                   []any{},
		"*2\r\n:1\r\n*1\r\n+a\r\n": []any{int64(1), []any{"a"}},
	}
	for in, want := range cases {
		got, err := parse(in)
		if err != nil || !reflect.DeepEqual(got, want) {
			t.Errorf("%q: got %#v, %v", in, got, err)
		}
	}
}

func TestParseRejectsBadInput(t *testing.T) {
	for _, in := range []string{"", "?\r\n", ":abc\r\n", "$-2\r\n", "$3\r\nabcd\r\n",
		"*-5\r\n", "$10\r\nabc", "+OK\n", "$99999999\r\n",
		strings.Repeat("*1\r\n", resp.MaxDepth+2) + ":1\r\n",
		"+" + strings.Repeat("a", resp.MaxLine+10) + "\r\n"} {
		if _, err := parse(in); err == nil {
			t.Errorf("%.30q: expected an error", in)
		}
	}
}

func TestFormat(t *testing.T) {
	cases := []struct {
		in   any
		want string
	}{
		{nil, "(nil)"}, {int64(5), "(integer) 5"}, {[]any{}, "(empty array)"},
		{[]byte("a\"b\n\x1b"), `"a\"b\n\x1b"`},
		{resp.ServerError("ERR\x1b"), "(error) ERR?"},
		{[]any{[]byte("a"), []any{int64(1), int64(2)}},
			"1) \"a\"\n2) 1) (integer) 1\n   2) (integer) 2"},
	}
	for _, c := range cases {
		if got := resp.Format(c.in); got != c.want {
			t.Errorf("got %q want %q", got, c.want)
		}
	}
}

func TestParseLine(t *testing.T) {
	got, err := redisclient.ParseLine(`SET name "Ali Hassan" 'a b' "" x\ y`)
	want := []string{"SET", "name", "Ali Hassan", "a b", "", "x y"}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, %v", got, err)
	}
	for _, bad := range []string{"", "   ", `GET "x`, `GET x\`} {
		if _, err := redisclient.ParseLine(bad); err == nil {
			t.Errorf("%q: expected an error", bad)
		}
	}
}
