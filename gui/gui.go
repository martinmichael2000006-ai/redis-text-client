// Package gui is the browser GUI: a local web server that drives the real client.
//
//	Browser --HTTP/JSON--> this process --RESP over TCP--> Redis-like server
package gui

import (
	_ "embed"
	"encoding/json"
	"fmt"
	"math"
	"mime"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"redistextclient/redisclient"
	"redistextclient/resp"
)

//go:embed index.html
var page []byte

const (
	maxBody        = 64 * 1024
	defaultRetries = 5 // reconnect attempts when the "retries" field is empty
)

type result struct {
	OK        bool     `json:"ok"`
	Text      string   `json:"text"`
	Ms        *float64 `json:"ms,omitempty"`
	Connected bool     `json:"connected"`
	Target    string   `json:"target,omitempty"`
	// Filled by "status" only:
	Note   string   `json:"note,omitempty"`   // e.g. "Reconnecting, attempt 2 of 5"
	Events []string `json:"events,omitempty"` // new reconnect messages
	Next   int      `json:"next"`             // pass back as "since"
}

// session is the single client connection shown in the GUI.
type session struct {
	mu     sync.Mutex
	client *redisclient.Client
	feed   feed
}

// feed collects what the background reconnect reports, so the page can poll
// for it without waiting for a command to finish.
type feed struct {
	mu        sync.Mutex
	lines     []string
	connected bool
	target    string
	note      string
}

func (f *feed) reset() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lines, f.connected, f.target, f.note = nil, false, "", ""
}

func (f *feed) setConnected(ok bool, target string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.connected, f.target = ok, target
}

func (f *feed) event(ev redisclient.ReconnectEvent) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lines = append(f.lines, ev.String())
	switch ev.Kind {
	case redisclient.ReconnectWaiting:
		f.connected = false
		f.note = fmt.Sprintf("Reconnecting, attempt %d of %d", ev.Attempt, ev.Max)
	case redisclient.ReconnectDone:
		f.connected, f.target, f.note = true, ev.Address, ""
	default:
		f.connected, f.note = false, ""
	}
}

func (f *feed) status(since int) result {
	f.mu.Lock()
	defer f.mu.Unlock()
	r := result{OK: true, Connected: f.connected, Target: f.target, Note: f.note, Next: len(f.lines)}
	if since >= 0 && since < len(f.lines) {
		r.Events = append([]string(nil), f.lines[since:]...)
	}
	return r
}

func field(data map[string]any, key string) string {
	if v, ok := data[key]; ok && v != nil {
		return fmt.Sprint(v)
	}
	return ""
}

func (s *session) connect(data map[string]any) result {
	port, err1 := strconv.Atoi(strings.TrimSpace(field(data, "port")))
	sec, err2 := strconv.ParseFloat(strings.TrimSpace(field(data, "timeout")), 64)
	if err1 != nil || err2 != nil || math.IsNaN(sec) {
		return result{Text: "port and timeout must be numbers"}
	}
	retries := defaultRetries
	if text := strings.TrimSpace(field(data, "retries")); text != "" {
		if retries, err1 = strconv.Atoi(text); err1 != nil {
			return result{Text: "retries must be a whole number"}
		}
	}
	s.close()
	s.feed.reset()
	client, err := redisclient.New(redisclient.Options{
		Host:        strings.TrimSpace(field(data, "host")),
		Port:        port,
		Timeout:     time.Duration(sec * float64(time.Second)),
		Username:    strings.TrimSpace(field(data, "username")),
		Password:    field(data, "password"),
		MaxRetries:  retries,
		OnReconnect: s.feed.event,
	})
	if err == nil {
		err = client.Connect()
	}
	if err != nil {
		return result{Text: err.Error()}
	}
	s.client = client
	return result{OK: true, Text: "connected to " + client.Address()}
}

func (s *session) close() {
	if s.client != nil {
		s.client.Close()
	}
}

func (s *session) command(data map[string]any) result {
	if s.client == nil {
		return result{Text: "not connected; connect first"}
	}
	started := time.Now()
	reply, err := s.client.ExecuteLine(field(data, "line"))
	if err != nil {
		return result{Text: err.Error()}
	}
	ms := math.Round(float64(time.Since(started).Microseconds())/100) / 10
	_, failed := reply.(resp.ServerError)
	return result{OK: !failed, Text: resp.Format(reply), Ms: &ms}
}

func (s *session) pipeline(data map[string]any) result {
	if s.client == nil {
		return result{Text: "not connected; connect first"}
	}
	started := time.Now()
	replies, err := s.client.PipelineLines(strings.Split(field(data, "lines"), "\n"))
	ms := math.Round(float64(time.Since(started).Microseconds())/100) / 10
	text := resp.FormatPipeline(replies)
	if err != nil {
		if text != "" {
			text += "\n"
		}
		return result{Text: fmt.Sprintf("%serror: %v (%d replies received)", text, err, len(replies)), Ms: &ms}
	}
	ok := true
	for _, r := range replies {
		if _, failed := r.(resp.ServerError); failed {
			ok = false
		}
	}
	return result{OK: ok, Text: text, Ms: &ms}
}

func (s *session) bench(data map[string]any) result {
	if s.client == nil {
		return result{Text: "not connected; connect first"}
	}
	n, err := strconv.Atoi(strings.TrimSpace(field(data, "count")))
	if err != nil {
		return result{Text: "count must be a whole number"}
	}
	res, err := s.client.Benchmark(n)
	if err != nil {
		return result{Text: err.Error()}
	}
	return result{OK: true, Text: res.String()}
}

func (s *session) handle(action string, data map[string]any) result {
	s.mu.Lock()
	defer s.mu.Unlock()
	var r result
	switch action {
	case "connect":
		r = s.connect(data)
	case "command":
		r = s.command(data)
	case "pipeline":
		r = s.pipeline(data)
	case "bench":
		r = s.bench(data)
	default:
		s.close()
		r = result{OK: true, Text: "disconnected"}
	}
	if s.client != nil && s.client.Connected() {
		r.Connected, r.Target = true, s.client.Address()
	}
	if action != "connect" || r.OK {
		s.feed.setConnected(r.Connected, r.Target)
	}
	return r
}

func reply(w http.ResponseWriter, code int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(body)
}

var validAction = map[string]bool{"connect": true, "command": true, "disconnect": true,
	"pipeline": true, "bench": true, "status": true}

// Handler serves the page and the JSON API. port is the port it listens on.
func Handler(port int) http.Handler {
	s := &session{}
	allowed := map[string]bool{
		"127.0.0.1:" + strconv.Itoa(port): true,
		"localhost:" + strconv.Itoa(port): true,
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Reject other host names (DNS rebinding protection).
		if !allowed[r.Host] {
			reply(w, http.StatusForbidden, struct{}{})
			return
		}
		if r.Method == http.MethodGet && r.URL.Path == "/" {
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			w.Write(page)
			return
		}
		action, found := strings.CutPrefix(r.URL.Path, "/api/")
		if r.Method != http.MethodPost || !found ||
			!validAction[action] {
			reply(w, http.StatusNotFound, struct{}{})
			return
		}
		// Requiring JSON blocks cross-site form posts to this local server.
		if kind, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); kind != "application/json" {
			reply(w, http.StatusForbidden, struct{}{})
			return
		}
		var data map[string]any
		dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
		dec.UseNumber()
		if err := dec.Decode(&data); err != nil {
			reply(w, http.StatusBadRequest, result{Text: "bad request"})
			return
		}
		if action == "status" {
			// Does not wait for a running command, so reconnect progress
			// shows up while the connection is down.
			since, _ := strconv.Atoi(field(data, "since"))
			reply(w, http.StatusOK, s.feed.status(since))
			return
		}
		reply(w, http.StatusOK, s.handle(action, data))
	})
}

// Listen opens the GUI port on the loopback interface only.
func Listen(port int) (net.Listener, *http.Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(port))
	if err != nil {
		return nil, nil, err
	}
	actual := ln.Addr().(*net.TCPAddr).Port
	return ln, &http.Server{Handler: Handler(actual), ReadHeaderTimeout: 5 * time.Second}, nil
}
