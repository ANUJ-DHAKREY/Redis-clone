package server

import (
	"bufio"
	"fmt"
	"net"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/anuj-dhakrey/redis-clone/resp"
)

func testServer(t *testing.T) (*Server, string) {
	t.Helper()
	cfg := Config{
		Port:       0,
		AOFEnabled: false,
	}
	srv, err := New(cfg)
	if err != nil {
		t.Fatalf("create server: %v", err)
	}
	l, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	srv.listener = l
	addr := l.Addr().String()
	go func() {
		for {
			conn, err := l.Accept()
			if err != nil {
				return
			}
			srv.wg.Add(1)
			srv.connectedCount.Add(1)
			go srv.handleConnection(conn)
		}
	}()
	return srv, addr
}

type testClient struct {
	conn   net.Conn
	reader *resp.Reader
	t      *testing.T
}

func newTestClient(t *testing.T, addr string) *testClient {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	return &testClient{conn: conn, reader: resp.NewReader(conn), t: t}
}

func (tc *testClient) close() { tc.conn.Close() }

func (tc *testClient) send(args ...string) {
	tc.t.Helper()
	elems := make([]resp.Value, len(args))
	for i, a := range args {
		elems[i] = resp.BulkStringVal(a)
	}
	tc.conn.Write(resp.ArrayVal(elems).Marshal())
}

func (tc *testClient) read() resp.Value {
	tc.t.Helper()
	tc.conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	v, err := tc.reader.Read()
	if err != nil {
		tc.t.Fatalf("read: %v", err)
	}
	return v
}

func (tc *testClient) expectSimple(want string) {
	tc.t.Helper()
	v := tc.read()
	if v.Type != resp.SimpleString || v.Str != want {
		tc.t.Errorf("expected +%s, got %v", want, v)
	}
}

func (tc *testClient) expectBulk(want string) {
	tc.t.Helper()
	v := tc.read()
	if v.Type != resp.BulkString || v.Str != want {
		tc.t.Errorf("expected $%s, got %v", want, v)
	}
}

func (tc *testClient) expectNull() {
	tc.t.Helper()
	v := tc.read()
	if !v.Null {
		tc.t.Errorf("expected null, got %v", v)
	}
}

func (tc *testClient) expectInt(want int64) {
	tc.t.Helper()
	v := tc.read()
	if v.Type != resp.Integer || v.Num != want {
		tc.t.Errorf("expected :%d, got %v", want, v)
	}
}

func (tc *testClient) expectError(substr string) {
	tc.t.Helper()
	v := tc.read()
	if v.Type != resp.Error {
		tc.t.Errorf("expected error, got %v", v)
		return
	}
	if !strings.Contains(v.Str, substr) {
		tc.t.Errorf("expected error containing %q, got %q", substr, v.Str)
	}
}

func TestPingPong(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("PING")
	c.expectSimple("PONG")
	c.send("PING", "hello")
	c.expectBulk("hello")
}

func TestSetGet(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "foo", "bar")
	c.expectSimple("OK")
	c.send("GET", "foo")
	c.expectBulk("bar")
	c.send("GET", "missing")
	c.expectNull()
}

func TestSetWithExpiry(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "ttlkey", "val", "PX", "100")
	c.expectSimple("OK")
	c.send("GET", "ttlkey")
	c.expectBulk("val")
	time.Sleep(200 * time.Millisecond)
	c.send("GET", "ttlkey")
	c.expectNull()
}

func TestSetNXXX(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "nx", "first", "NX")
	c.expectSimple("OK")
	c.send("SET", "nx", "second", "NX")
	c.expectNull()
	c.send("SET", "xxmissing", "val", "XX")
	c.expectNull()
	c.send("SET", "nx", "updated", "XX")
	c.expectSimple("OK")
	c.send("GET", "nx")
	c.expectBulk("updated")
}

func TestDelExists(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "a", "1")
	c.expectSimple("OK")
	c.send("SET", "b", "2")
	c.expectSimple("OK")
	c.send("EXISTS", "a", "b", "c")
	c.expectInt(2)
	c.send("DEL", "a", "b", "c")
	c.expectInt(2)
	c.send("EXISTS", "a")
	c.expectInt(0)
}

func TestIncrDecr(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("INCR", "counter")
	c.expectInt(1)
	c.send("INCRBY", "counter", "10")
	c.expectInt(11)
	c.send("DECR", "counter")
	c.expectInt(10)
	c.send("DECRBY", "counter", "5")
	c.expectInt(5)
}

func TestMSetMGet(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("MSET", "k1", "v1", "k2", "v2")
	c.expectSimple("OK")
	c.send("MGET", "k1", "k2", "k3")
	v := c.read()
	if v.Type != resp.Array || len(v.Array) != 3 {
		t.Fatalf("expected array of 3, got %v", v)
	}
	if v.Array[0].Str != "v1" || v.Array[1].Str != "v2" || !v.Array[2].Null {
		t.Errorf("unexpected: %v", v)
	}
}

func TestListOperations(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("RPUSH", "mylist", "a", "b", "c")
	c.expectInt(3)
	c.send("LPUSH", "mylist", "z")
	c.expectInt(4)
	c.send("LLEN", "mylist")
	c.expectInt(4)
	c.send("LRANGE", "mylist", "0", "-1")
	v := c.read()
	if len(v.Array) != 4 || v.Array[0].Str != "z" || v.Array[3].Str != "c" {
		t.Errorf("unexpected: %v", v)
	}
	c.send("LPOP", "mylist")
	c.expectBulk("z")
	c.send("RPOP", "mylist")
	c.expectBulk("c")
}

func TestSetOperations(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SADD", "myset", "a", "b", "c", "a")
	c.expectInt(3)
	c.send("SCARD", "myset")
	c.expectInt(3)
	c.send("SISMEMBER", "myset", "a")
	c.expectInt(1)
	c.send("SISMEMBER", "myset", "z")
	c.expectInt(0)
	c.send("SREM", "myset", "a")
	c.expectInt(1)
	c.send("SCARD", "myset")
	c.expectInt(2)
}

func TestHashOperations(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("HSET", "myhash", "f1", "v1", "f2", "v2")
	c.expectInt(2)
	c.send("HGET", "myhash", "f1")
	c.expectBulk("v1")
	c.send("HGET", "myhash", "missing")
	c.expectNull()
	c.send("HEXISTS", "myhash", "f1")
	c.expectInt(1)
	c.send("HLEN", "myhash")
	c.expectInt(2)
	c.send("HDEL", "myhash", "f1")
	c.expectInt(1)
	c.send("HLEN", "myhash")
	c.expectInt(1)
}

func TestTTLExpirePersist(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "k", "v")
	c.expectSimple("OK")
	c.send("TTL", "k")
	c.expectInt(-1)
	c.send("EXPIRE", "k", "10")
	c.expectInt(1)
	c.send("TTL", "k")
	v := c.read()
	if v.Num < 1 || v.Num > 10 {
		t.Errorf("unexpected TTL: %d", v.Num)
	}
	c.send("PERSIST", "k")
	c.expectInt(1)
	c.send("TTL", "k")
	c.expectInt(-1)
	c.send("TTL", "nonexistent")
	c.expectInt(-2)
}

func TestMultiExec(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("MULTI")
	c.expectSimple("OK")
	c.send("SET", "txkey", "txval")
	c.expectSimple("QUEUED")
	c.send("GET", "txkey")
	c.expectSimple("QUEUED")
	c.send("INCR", "txcounter")
	c.expectSimple("QUEUED")
	c.send("EXEC")
	v := c.read()
	if v.Type != resp.Array || len(v.Array) != 3 {
		t.Fatalf("expected array of 3, got %v", v)
	}
}

func TestDiscard(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("MULTI")
	c.expectSimple("OK")
	c.send("SET", "discarded", "val")
	c.expectSimple("QUEUED")
	c.send("DISCARD")
	c.expectSimple("OK")
	c.send("GET", "discarded")
	c.expectNull()
}

func TestConcurrentClients(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()

	done := make(chan bool, 10)
	for i := 0; i < 10; i++ {
		go func(id int) {
			c := newTestClient(t, addr)
			defer c.close()
			key := fmt.Sprintf("key:%d", id)
			val := fmt.Sprintf("val:%d", id)
			c.send("SET", key, val)
			c.expectSimple("OK")
			c.send("GET", key)
			c.expectBulk(val)
			done <- true
		}(i)
	}
	for i := 0; i < 10; i++ {
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("timeout")
		}
	}
}

func TestPubSub(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()

	sub := newTestClient(t, addr)
	defer sub.close()
	pub := newTestClient(t, addr)
	defer pub.close()

	sub.send("SUBSCRIBE", "news")
	v := sub.read()
	if v.Type != resp.Array || v.Array[0].Str != "subscribe" {
		t.Fatalf("expected subscribe confirm, got %v", v)
	}

	time.Sleep(50 * time.Millisecond)
	pub.send("PUBLISH", "news", "hello world")
	pub.expectInt(1)

	msg := sub.read()
	if msg.Type != resp.Array || len(msg.Array) < 3 {
		t.Fatalf("expected message, got %v", msg)
	}
	if msg.Array[0].Str != "message" || msg.Array[2].Str != "hello world" {
		t.Errorf("unexpected: %v", msg)
	}
}

func TestUnknownCommand(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("FAKECMD", "arg")
	c.expectError("unknown command")
}

func TestWrongTypeError(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "str", "val")
	c.expectSimple("OK")
	c.send("LPUSH", "str", "item")
	c.expectError("WRONGTYPE")
}

func TestDBSizeFlushDB(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()
	c := newTestClient(t, addr)
	defer c.close()

	c.send("SET", "a", "1")
	c.expectSimple("OK")
	c.send("SET", "b", "2")
	c.expectSimple("OK")
	c.send("DBSIZE")
	c.expectInt(2)
	c.send("FLUSHDB")
	c.expectSimple("OK")
	c.send("DBSIZE")
	c.expectInt(0)
}

func TestInlineCommand(t *testing.T) {
	srv, addr := testServer(t)
	defer srv.Shutdown()

	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	fmt.Fprintf(conn, "PING\r\n")
	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	scanner := bufio.NewScanner(conn)
	if scanner.Scan() {
		line := scanner.Text()
		if line != "+PONG" {
			t.Errorf("expected +PONG, got %q", line)
		}
	} else {
		t.Fatal("no response")
	}
}

func TestAOFPersistence(t *testing.T) {
	tmpFile := fmt.Sprintf("test_aof_%d.aof", time.Now().UnixNano())
	defer os.Remove(tmpFile)

	cfg := Config{
		Port:       0,
		AOFEnabled: true,
		AOFPath:    tmpFile,
		AOFSync:    0,
	}
	srv1, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	l1, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	srv1.listener = l1
	addr1 := l1.Addr().String()
	go func() {
		for {
			conn, err := l1.Accept()
			if err != nil {
				return
			}
			srv1.wg.Add(1)
			srv1.connectedCount.Add(1)
			go srv1.handleConnection(conn)
		}
	}()

	c1 := newTestClient(t, addr1)
	c1.send("SET", "persist_key", "persist_val")
	c1.expectSimple("OK")
	c1.send("RPUSH", "persist_list", "a", "b", "c")
	c1.expectInt(3)
	c1.close()
	srv1.Shutdown()

	srv2, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	l2, err := net.Listen("tcp", ":0")
	if err != nil {
		t.Fatal(err)
	}
	srv2.listener = l2
	addr2 := l2.Addr().String()
	go func() {
		for {
			conn, err := l2.Accept()
			if err != nil {
				return
			}
			srv2.wg.Add(1)
			srv2.connectedCount.Add(1)
			go srv2.handleConnection(conn)
		}
	}()

	c2 := newTestClient(t, addr2)
	c2.send("GET", "persist_key")
	c2.expectBulk("persist_val")
	c2.send("LRANGE", "persist_list", "0", "-1")
	v := c2.read()
	if len(v.Array) != 3 || v.Array[0].Str != "a" {
		t.Errorf("AOF replay failed: %v", v)
	}
	c2.close()
	srv2.Shutdown()
}
