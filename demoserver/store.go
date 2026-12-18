package demoserver

import (
	"math"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"redistextclient/resp"
)

const (
	wrongType = resp.ServerError("WRONGTYPE Operation against a key holding the wrong kind of value")
	notInt    = resp.ServerError("ERR value is not an integer or out of range")
)

// store is a map with per-key expiry, guarded by a mutex.
type store struct {
	mu      sync.Mutex
	data    map[string]any // string or []string
	expires map[string]time.Time
}

func newStore() *store {
	return &store{data: map[string]any{}, expires: map[string]time.Time{}}
}

// arity holds the minimum and maximum argument count (-1 = no maximum).
var arity = map[string][2]int{
	"PING": {0, 1}, "ECHO": {1, 1}, "SET": {2, -1}, "GET": {1, 1},
	"DEL": {1, -1}, "EXISTS": {1, -1}, "INCR": {1, 1}, "DECR": {1, 1},
	"EXPIRE": {2, 2}, "TTL": {1, 1}, "KEYS": {1, 1}, "LPUSH": {2, -1},
	"RPUSH": {2, -1}, "LRANGE": {3, 3}, "DBSIZE": {0, 0}, "FLUSHDB": {0, 0},
}

func (s *store) run(name string, a []string) any {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	for k, t := range s.expires {
		if !now.Before(t) {
			delete(s.data, k)
			delete(s.expires, k)
		}
	}
	n, known := arity[name]
	if !known {
		return resp.ServerError("ERR unknown command '" + name + "'")
	}
	if len(a) < n[0] || (n[1] >= 0 && len(a) > n[1]) {
		return resp.ServerError("ERR wrong number of arguments for '" + strings.ToLower(name) + "'")
	}
	switch name {
	case "PING":
		if len(a) == 0 {
			return "PONG"
		}
		return []byte(a[0])
	case "ECHO":
		return []byte(a[0])
	case "SET":
		return s.set(a)
	case "GET":
		switch v := s.data[a[0]].(type) {
		case string:
			return []byte(v)
		case []string:
			return wrongType
		}
		return nil
	case "DEL", "EXISTS":
		var count int64
		for _, k := range a {
			if _, ok := s.data[k]; ok {
				count++
				if name == "DEL" {
					delete(s.data, k)
					delete(s.expires, k)
				}
			}
		}
		return count
	case "INCR":
		return s.add(a[0], 1)
	case "DECR":
		return s.add(a[0], -1)
	case "EXPIRE":
		sec, err := strconv.ParseInt(a[1], 10, 64)
		if err != nil || sec > math.MaxInt32 || sec < math.MinInt32 {
			return notInt
		}
		if _, ok := s.data[a[0]]; !ok {
			return int64(0)
		}
		s.expires[a[0]] = now.Add(time.Duration(sec) * time.Second)
		return int64(1)
	case "TTL":
		if _, ok := s.data[a[0]]; !ok {
			return int64(-2)
		}
		t, ok := s.expires[a[0]]
		if !ok {
			return int64(-1)
		}
		return int64(math.Round(t.Sub(now).Seconds()))
	case "KEYS":
		keys := []any{}
		for k := range s.data {
			if ok, _ := path.Match(a[0], k); ok || a[0] == "*" {
				keys = append(keys, []byte(k))
			}
		}
		return keys
	case "LPUSH", "RPUSH":
		list, ok := s.list(a[0])
		if !ok {
			return wrongType
		}
		for _, v := range a[1:] {
			if name == "LPUSH" {
				list = append([]string{v}, list...)
			} else {
				list = append(list, v)
			}
		}
		s.data[a[0]] = list
		return int64(len(list))
	case "LRANGE":
		return s.lrange(a)
	case "DBSIZE":
		return int64(len(s.data))
	default: // FLUSHDB
		s.data, s.expires = map[string]any{}, map[string]time.Time{}
		return "OK"
	}
}

func (s *store) set(a []string) any {
	var ttl time.Duration
	if len(a) > 2 {
		opt := ""
		if len(a) == 4 {
			opt = strings.ToUpper(a[2])
		}
		if opt != "EX" && opt != "PX" {
			return resp.ServerError("ERR syntax error")
		}
		n, err := strconv.ParseInt(a[3], 10, 64)
		if err != nil {
			return notInt
		}
		if n <= 0 || n > math.MaxInt32 {
			return resp.ServerError("ERR invalid expire time")
		}
		unit := time.Second
		if opt == "PX" {
			unit = time.Millisecond
		}
		ttl = time.Duration(n) * unit
	}
	s.data[a[0]] = a[1]
	delete(s.expires, a[0])
	if ttl > 0 {
		s.expires[a[0]] = time.Now().Add(ttl)
	}
	return "OK"
}

func (s *store) add(key string, delta int64) any {
	var n int64
	switch v := s.data[key].(type) {
	case []string:
		return wrongType
	case string:
		var err error
		if n, err = strconv.ParseInt(v, 10, 64); err != nil {
			return notInt
		}
	}
	if (delta > 0 && n == math.MaxInt64) || (delta < 0 && n == math.MinInt64) {
		return notInt
	}
	n += delta
	s.data[key] = strconv.FormatInt(n, 10)
	return n
}

func (s *store) list(key string) ([]string, bool) {
	switch v := s.data[key].(type) {
	case nil:
		return nil, true
	case []string:
		return v, true
	}
	return nil, false
}

func (s *store) lrange(a []string) any {
	list, ok := s.list(a[0])
	if !ok {
		return wrongType
	}
	start, err1 := strconv.Atoi(a[1])
	stop, err2 := strconv.Atoi(a[2])
	if err1 != nil || err2 != nil {
		return notInt
	}
	size := len(list)
	if start < 0 {
		start = max(start+size, 0)
	}
	if stop < 0 {
		stop += size
	}
	out := []any{}
	for i := start; i <= stop && i < size; i++ {
		out = append(out, []byte(list[i]))
	}
	return out
}
