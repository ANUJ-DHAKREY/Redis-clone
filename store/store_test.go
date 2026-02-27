package store

import (
	"testing"
	"time"
)

func TestSetAndGet(t *testing.T) {
	s := New()
	defer s.Close()
	s.Set("key1", "value1", 0)
	val, ok := s.Get("key1")
	if !ok || val != "value1" {
		t.Errorf("expected value1, got %q (ok=%v)", val, ok)
	}
}

func TestGetMissing(t *testing.T) {
	s := New()
	defer s.Close()
	_, ok := s.Get("nokey")
	if ok {
		t.Error("expected false for missing key")
	}
}

func TestSetWithTTL(t *testing.T) {
	s := New()
	defer s.Close()
	s.Set("key1", "value1", 50*time.Millisecond)
	val, ok := s.Get("key1")
	if !ok || val != "value1" {
		t.Errorf("expected value1 before expiry")
	}
	time.Sleep(100 * time.Millisecond)
	_, ok = s.Get("key1")
	if ok {
		t.Error("expected key to be expired")
	}
}

func TestSetNX(t *testing.T) {
	s := New()
	defer s.Close()
	ok := s.SetNX("key1", "val1", 0)
	if !ok {
		t.Error("SetNX should succeed on new key")
	}
	ok = s.SetNX("key1", "val2", 0)
	if ok {
		t.Error("SetNX should fail on existing key")
	}
}

func TestDel(t *testing.T) {
	s := New()
	defer s.Close()
	s.Set("a", "1", 0)
	s.Set("b", "2", 0)
	count := s.Del("a", "b", "c")
	if count != 2 {
		t.Errorf("expected 2, got %d", count)
	}
}

func TestIncrBy(t *testing.T) {
	s := New()
	defer s.Close()
	val, err := s.IncrBy("counter", 1)
	if err != nil || val != 1 {
		t.Errorf("expected 1, got %d (err=%v)", val, err)
	}
	val, err = s.IncrBy("counter", 10)
	if err != nil || val != 11 {
		t.Errorf("expected 11, got %d", val)
	}
}

func TestLPushRPushLRange(t *testing.T) {
	s := New()
	defer s.Close()
	s.RPush("list", "a", "b")
	s.LPush("list", "c")
	items, _ := s.LRange("list", 0, -1)
	if len(items) != 3 || items[0] != "c" || items[1] != "a" || items[2] != "b" {
		t.Errorf("unexpected: %v", items)
	}
}

func TestSAddSMembers(t *testing.T) {
	s := New()
	defer s.Close()
	added, _ := s.SAdd("set", "a", "b", "c", "a")
	if added != 3 {
		t.Errorf("expected 3, got %d", added)
	}
	members, _ := s.SMembers("set")
	if len(members) != 3 {
		t.Errorf("expected 3 members, got %d", len(members))
	}
}

func TestHSetHGet(t *testing.T) {
	s := New()
	defer s.Close()
	added, _ := s.HSet("hash", map[string]string{"f1": "v1", "f2": "v2"})
	if added != 2 {
		t.Errorf("expected 2, got %d", added)
	}
	val, ok, _ := s.HGet("hash", "f1")
	if !ok || val != "v1" {
		t.Errorf("expected v1, got %s", val)
	}
}

func TestDBSizeFlush(t *testing.T) {
	s := New()
	defer s.Close()
	s.Set("a", "1", 0)
	s.Set("b", "2", 0)
	if s.DBSize() != 2 {
		t.Errorf("expected 2, got %d", s.DBSize())
	}
	s.FlushDB()
	if s.DBSize() != 0 {
		t.Errorf("expected 0, got %d", s.DBSize())
	}
}

func TestType(t *testing.T) {
	s := New()
	defer s.Close()
	s.Set("str", "val", 0)
	s.RPush("list", "a")
	s.SAdd("set", "a")
	s.HSet("hash", map[string]string{"f": "v"})
	cases := map[string]string{
		"str": "string", "list": "list", "set": "set", "hash": "hash", "missing": "none",
	}
	for key, want := range cases {
		got := s.Type(key)
		if got != want {
			t.Errorf("Type(%s): got %s, want %s", key, got, want)
		}
	}
}

func TestGlobMatch(t *testing.T) {
	cases := []struct {
		pattern, s string
		want       bool
	}{
		{"*", "anything", true},
		{"h?llo", "hello", true},
		{"h*llo", "heeeello", true},
		{"user:*", "user:123", true},
		{"user:*", "post:123", false},
	}
	for _, tc := range cases {
		got := matchGlob(tc.pattern, tc.s)
		if got != tc.want {
			t.Errorf("matchGlob(%q, %q): got %v, want %v", tc.pattern, tc.s, got, tc.want)
		}
	}
}
