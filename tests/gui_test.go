package tests

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"redistextclient/demoserver"
	"redistextclient/gui"
)

func startGUI(t *testing.T) string {
	t.Helper()
	ln, srv, err := gui.Listen(0)
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(ln)
	t.Cleanup(func() { srv.Close() })
	return "http://" + ln.Addr().String()
}

func post(t *testing.T, url, kind, body string) (int, map[string]any) {
	t.Helper()
	res, err := http.Post(url, kind, strings.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	out := map[string]any{}
	json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out
}

func TestGUI(t *testing.T) {
	base := startGUI(t)
	port := server(t, "alice", "pw")
	api := func(action string, data map[string]any) map[string]any {
		b, _ := json.Marshal(data)
		_, out := post(t, base+"/api/"+action, "application/json", string(b))
		return out
	}
	login := map[string]any{"host": "127.0.0.1", "port": port, "timeout": 2,
		"username": "alice", "password": "pw"}

	res, err := http.Get(base + "/")
	if err != nil {
		t.Fatal(err)
	}
	page, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if !strings.Contains(string(page), "Redis-Style Text Client") {
		t.Error("page did not load")
	}
	if api("command", map[string]any{"line": "PING"})["ok"] != false {
		t.Error("command before connect must fail")
	}
	if api("connect", map[string]any{"host": "127.0.0.1", "port": "abc", "timeout": 2})["ok"] != false {
		t.Error("bad port must fail")
	}
	if api("connect", login)["connected"] != true {
		t.Fatal("connect failed")
	}
	api("command", map[string]any{"line": "SET a 1"})
	if got := api("command", map[string]any{"line": "GET a"})["text"]; got != `"1"` {
		t.Error("GET:", got)
	}
	if api("command", map[string]any{"line": ""})["ok"] != false {
		t.Error("empty command must fail")
	}
	if api("disconnect", nil)["connected"] == true {
		t.Error("still connected")
	}
	if code, _ := post(t, base+"/api/command", "text/plain", `{"line":"FLUSHDB"}`); code != http.StatusForbidden {
		t.Error("cross-site form accepted:", code)
	}
}

func TestGUIPipelineBenchAndReconnectStatus(t *testing.T) {
	base := startGUI(t)
	s, err := demoserver.Start("127.0.0.1:0", "", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	api := func(action string, data map[string]any) map[string]any {
		b, _ := json.Marshal(data)
		_, out := post(t, base+"/api/"+action, "application/json", string(b))
		return out
	}
	if api("pipeline", map[string]any{"lines": "PING"})["ok"] != false {
		t.Error("pipeline before connect must fail")
	}
	if api("connect", map[string]any{"host": "127.0.0.1", "port": s.Port(), "timeout": 2, "retries": "x"})["ok"] != false {
		t.Error("bad retries must fail")
	}
	login := map[string]any{"host": "127.0.0.1", "port": s.Port(), "timeout": 2, "retries": 3}
	if api("connect", login)["connected"] != true {
		t.Fatal("connect failed")
	}
	out := api("pipeline", map[string]any{"lines": "SET a 1\nINCR a\n\nGET a"})
	if out["ok"] != true || out["text"] != "1) OK\n2) (integer) 2\n3) \"2\"" {
		t.Errorf("pipeline: %v", out)
	}
	if out := api("bench", map[string]any{"count": 100}); out["ok"] != true || !strings.Contains(out["text"].(string), "faster") {
		t.Errorf("bench: %v", out)
	}
	if api("bench", map[string]any{"count": "many"})["ok"] != false {
		t.Error("bad count must fail")
	}

	// The server goes away: the next command fails, and the status call reports the reconnect.
	s.Close()
	if api("command", map[string]any{"line": "PING"})["ok"] != false {
		t.Error("command must fail")
	}
	var status map[string]any
	for i := 0; i < 50; i++ {
		status = api("status", map[string]any{"since": 0})
		if status["note"] != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if status["connected"] != false || !strings.Contains(status["note"].(string), "Reconnecting") ||
		!strings.Contains(status["events"].([]any)[0].(string), "connection lost") {
		t.Errorf("status: %v", status)
	}
	api("disconnect", nil)
}
