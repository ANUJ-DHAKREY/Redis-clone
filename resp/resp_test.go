package resp

import (
	"bytes"
	"testing"
)

func TestMarshalSimpleString(t *testing.T) {
	v := SimpleStringVal("OK")
	got := string(v.Marshal())
	want := "+OK\r\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestMarshalError(t *testing.T) {
	v := ErrorVal("ERR unknown command")
	got := string(v.Marshal())
	want := "-ERR unknown command\r\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestMarshalInteger(t *testing.T) {
	v := IntegerVal(42)
	got := string(v.Marshal())
	want := ":42\r\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestMarshalBulkString(t *testing.T) {
	v := BulkStringVal("hello")
	got := string(v.Marshal())
	want := "$5\r\nhello\r\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestMarshalNullBulkString(t *testing.T) {
	v := NullBulkString()
	got := string(v.Marshal())
	want := "$-1\r\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestMarshalArray(t *testing.T) {
	v := ArrayVal([]Value{
		BulkStringVal("SET"),
		BulkStringVal("key"),
		BulkStringVal("value"),
	})
	got := string(v.Marshal())
	want := "*3\r\n$3\r\nSET\r\n$3\r\nkey\r\n$5\r\nvalue\r\n"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestReaderBulkString(t *testing.T) {
	input := "$6\r\nfoobar\r\n"
	r := NewReader(bytes.NewBufferString(input))
	v, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	if v.Type != BulkString || v.Str != "foobar" {
		t.Errorf("unexpected: %v", v)
	}
}

func TestReaderNullBulkString(t *testing.T) {
	input := "$-1\r\n"
	r := NewReader(bytes.NewBufferString(input))
	v, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	if v.Type != BulkString || !v.Null {
		t.Errorf("expected null bulk string, got: %v", v)
	}
}

func TestReaderArray(t *testing.T) {
	input := "*2\r\n$3\r\nfoo\r\n$3\r\nbar\r\n"
	r := NewReader(bytes.NewBufferString(input))
	v, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	if v.Type != Array || len(v.Array) != 2 {
		t.Fatalf("expected array of 2, got: %v", v)
	}
	if v.Array[0].Str != "foo" || v.Array[1].Str != "bar" {
		t.Errorf("unexpected elements: %v", v)
	}
}

func TestReaderInlineCommand(t *testing.T) {
	input := "PING\r\n"
	r := NewReader(bytes.NewBufferString(input))
	v, err := r.Read()
	if err != nil {
		t.Fatal(err)
	}
	if v.Type != Array || len(v.Array) != 1 || v.Array[0].Str != "PING" {
		t.Errorf("unexpected: %v", v)
	}
}

func TestRoundTrip(t *testing.T) {
	cases := []Value{
		SimpleStringVal("OK"),
		ErrorVal("ERR bad"),
		IntegerVal(-42),
		BulkStringVal("hello world"),
		NullBulkString(),
		ArrayVal([]Value{BulkStringVal("a"), IntegerVal(1)}),
	}
	for _, c := range cases {
		data := c.Marshal()
		r := NewReader(bytes.NewBuffer(data))
		got, err := r.Read()
		if err != nil {
			t.Errorf("roundtrip failed for %v: %v", c, err)
			continue
		}
		if !bytes.Equal(data, got.Marshal()) {
			t.Errorf("roundtrip mismatch for %v", c)
		}
	}
}

func TestToCommandArgs(t *testing.T) {
	v := ArrayVal([]Value{
		BulkStringVal("set"),
		BulkStringVal("mykey"),
		BulkStringVal("myval"),
	})
	cmd, args := v.ToCommandArgs()
	if cmd != "SET" {
		t.Errorf("expected SET, got %s", cmd)
	}
	if len(args) != 2 {
		t.Errorf("expected 2 args, got %d", len(args))
	}
}
