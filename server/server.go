package server

import (
	"fmt"
	"log"
	"net"
	"os"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/anuj-dhakrey/redis-clone/aof"
	"github.com/anuj-dhakrey/redis-clone/pubsub"
	"github.com/anuj-dhakrey/redis-clone/resp"
	"github.com/anuj-dhakrey/redis-clone/store"
)

type Config struct {
	Port       int
	AOFPath    string
	AOFEnabled bool
	AOFSync    aof.SyncPolicy
}

func DefaultConfig() Config {
	return Config{
		Port:       6380,
		AOFPath:    "appendonly.aof",
		AOFEnabled: true,
		AOFSync:    aof.SyncEverySec,
	}
}

type Client struct {
	conn   net.Conn
	writer *resp.Writer
	mu     sync.Mutex

	// Transaction state (MULTI/EXEC)
	inMulti    bool
	multiQueue []resp.Value

	// Pub/Sub state
	subscriber   *pubsub.Subscriber
	subMode      bool
	subForwarder chan struct{} // closed to stop the forwarding goroutine
}

type Server struct {
	config   Config
	store    *store.Store
	aof      *aof.AOF
	ps       *pubsub.PubSub
	listener net.Listener
	quit     chan struct{}
	wg       sync.WaitGroup
	handlers map[string]CommandHandler
	startAt  time.Time

	totalConns     atomic.Int64
	totalCmds      atomic.Int64
	connectedCount atomic.Int64
	replaying      bool
}

type CommandHandler func(s *Server, c *Client, args []resp.Value) resp.Value

func New(cfg Config) (*Server, error) {
	s := &Server{
		config:   cfg,
		store:    store.New(),
		ps:       pubsub.New(),
		quit:     make(chan struct{}),
		handlers: make(map[string]CommandHandler),
		startAt:  time.Now(),
	}
	s.registerCommands()

	if cfg.AOFEnabled {
		a, err := aof.Open(cfg.AOFPath, cfg.AOFSync)
		if err != nil {
			return nil, fmt.Errorf("failed to open AOF: %w", err)
		}
		s.aof = a
		s.replaying = true
		err = a.Replay(func(v resp.Value) {
			cmd, args := v.ToCommandArgs()
			if handler, ok := s.handlers[cmd]; ok {
				handler(s, nil, args)
			}
		})
		s.replaying = false
		if err != nil {
			return nil, fmt.Errorf("failed to replay AOF: %w", err)
		}
		log.Println("AOF replay complete, state restored")
	}

	return s, nil
}

func (s *Server) ListenAndServe() error {
	addr := fmt.Sprintf(":%d", s.config.Port)
	l, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	s.listener = l
	log.Printf("Redis-clone server started on %s (PID: %d)", addr, os.Getpid())

	for {
		conn, err := l.Accept()
		if err != nil {
			select {
			case <-s.quit:
				return nil
			default:
				log.Printf("accept error: %v", err)
				continue
			}
		}
		s.wg.Add(1)
		s.totalConns.Add(1)
		s.connectedCount.Add(1)
		go s.handleConnection(conn)
	}
}

func (s *Server) Shutdown() {
	close(s.quit)
	if s.listener != nil {
		s.listener.Close()
	}
	s.wg.Wait()
	s.store.Close()
	if s.aof != nil {
		s.aof.Close()
	}
	log.Println("Server shut down")
}

func (s *Server) handleConnection(conn net.Conn) {
	defer func() {
		conn.Close()
		s.connectedCount.Add(-1)
		s.wg.Done()
	}()

	client := &Client{
		conn:   conn,
		writer: resp.NewWriter(conn),
	}
	reader := resp.NewReader(conn)

	for {
		val, err := reader.Read()
		if err != nil {
			if client.subForwarder != nil {
				close(client.subForwarder)
			}
			if client.subscriber != nil {
				s.ps.RemoveSubscriber(client.subscriber)
			}
			return
		}

		cmd, args := val.ToCommandArgs()
		if cmd == "" {
			continue
		}

		s.totalCmds.Add(1)

		if client.subMode {
			switch cmd {
			case "SUBSCRIBE", "UNSUBSCRIBE", "PING", "QUIT":
			default:
				s.respond(client, resp.ErrorVal(
					"ERR Can't execute '"+strings.ToLower(cmd)+"': only (P)SUBSCRIBE / (P)UNSUBSCRIBE / PING / QUIT are allowed in this context"))
				continue
			}
		}

		if client.inMulti && cmd != "EXEC" && cmd != "DISCARD" && cmd != "MULTI" {
			client.multiQueue = append(client.multiQueue, val)
			s.respond(client, resp.SimpleStringVal("QUEUED"))
			continue
		}

		handler, ok := s.handlers[cmd]
		if !ok {
			s.respond(client, resp.ErrorVal(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(cmd))))
			continue
		}

		result := handler(s, client, args)
		s.respond(client, result)

		if cmd == "QUIT" {
			return
		}
	}
}

func (s *Server) respond(c *Client, v resp.Value) {
	if c == nil || v.Type == 0 {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.writer.Write(v)
}

func (s *Server) appendAOF(cmd string, args []resp.Value) {
	if s.aof == nil || s.replaying {
		return
	}
	s.aof.Write(resp.ArgsToArray(cmd, args))
}

func (s *Server) drainPubSubMessages(c *Client) {
	if c.subscriber == nil {
		return
	}
	for {
		select {
		case msg, ok := <-c.subscriber.Chan():
			if !ok {
				return
			}
			s.respond(c, msg)
		default:
			return
		}
	}
}

// startSubForwarder starts a goroutine that forwards messages from the
// subscriber channel to the client's TCP connection. This is needed because
// the main read loop blocks on reader.Read(), so pub/sub messages would
// never be delivered without a separate goroutine.
func (s *Server) startSubForwarder(c *Client) {
	if c.subForwarder != nil {
		return // already running
	}
	c.subForwarder = make(chan struct{})
	go func() {
		for {
			select {
			case <-c.subForwarder:
				return
			case msg, ok := <-c.subscriber.Chan():
				if !ok {
					return
				}
				s.respond(c, msg)
			}
		}
	}()
}

func (s *Server) registerCommands() {
	// Connection
	s.handlers["PING"] = cmdPing
	s.handlers["ECHO"] = cmdEcho
	s.handlers["QUIT"] = cmdQuit
	s.handlers["COMMAND"] = cmdCommand

	// String
	s.handlers["SET"] = cmdSet
	s.handlers["GET"] = cmdGet
	s.handlers["MSET"] = cmdMSet
	s.handlers["MGET"] = cmdMGet
	s.handlers["INCR"] = cmdIncr
	s.handlers["DECR"] = cmdDecr
	s.handlers["INCRBY"] = cmdIncrBy
	s.handlers["DECRBY"] = cmdDecrBy
	s.handlers["APPEND"] = cmdAppend

	// Key
	s.handlers["DEL"] = cmdDel
	s.handlers["EXISTS"] = cmdExists
	s.handlers["TYPE"] = cmdType
	s.handlers["KEYS"] = cmdKeys
	s.handlers["RENAME"] = cmdRename
	s.handlers["EXPIRE"] = cmdExpire
	s.handlers["PEXPIRE"] = cmdPExpire
	s.handlers["TTL"] = cmdTTL
	s.handlers["PTTL"] = cmdPTTL
	s.handlers["PERSIST"] = cmdPersist

	// List
	s.handlers["LPUSH"] = cmdLPush
	s.handlers["RPUSH"] = cmdRPush
	s.handlers["LPOP"] = cmdLPop
	s.handlers["RPOP"] = cmdRPop
	s.handlers["LRANGE"] = cmdLRange
	s.handlers["LLEN"] = cmdLLen

	// Set
	s.handlers["SADD"] = cmdSAdd
	s.handlers["SREM"] = cmdSRem
	s.handlers["SMEMBERS"] = cmdSMembers
	s.handlers["SISMEMBER"] = cmdSIsMember
	s.handlers["SCARD"] = cmdSCard

	// Hash
	s.handlers["HSET"] = cmdHSet
	s.handlers["HGET"] = cmdHGet
	s.handlers["HDEL"] = cmdHDel
	s.handlers["HGETALL"] = cmdHGetAll
	s.handlers["HEXISTS"] = cmdHExists
	s.handlers["HLEN"] = cmdHLen

	// Pub/Sub
	s.handlers["SUBSCRIBE"] = cmdSubscribe
	s.handlers["UNSUBSCRIBE"] = cmdUnsubscribe
	s.handlers["PUBLISH"] = cmdPublish

	// Transaction
	s.handlers["MULTI"] = cmdMulti
	s.handlers["EXEC"] = cmdExec
	s.handlers["DISCARD"] = cmdDiscard

	// Server
	s.handlers["DBSIZE"] = cmdDBSize
	s.handlers["FLUSHDB"] = cmdFlushDB
	s.handlers["INFO"] = cmdInfo
	s.handlers["CONFIG"] = cmdConfig
}

// --- Connection ---

func cmdPing(_ *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) > 0 {
		return resp.BulkStringVal(args[0].Str)
	}
	return resp.SimpleStringVal("PONG")
}

func cmdEcho(_ *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'echo' command")
	}
	return resp.BulkStringVal(args[0].Str)
}

func cmdQuit(_ *Server, _ *Client, _ []resp.Value) resp.Value {
	return resp.SimpleStringVal("OK")
}

func cmdCommand(_ *Server, _ *Client, _ []resp.Value) resp.Value {
	return resp.SimpleStringVal("OK")
}

// --- String ---

func cmdSet(s *Server, c *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'set' command")
	}
	key := args[0].Str
	value := args[1].Str
	var ttl time.Duration
	nx := false
	xx := false

	i := 2
	for i < len(args) {
		opt := strings.ToUpper(args[i].Str)
		switch opt {
		case "EX":
			if i+1 >= len(args) {
				return resp.ErrorVal("ERR syntax error")
			}
			secs, err := resp.ParseInt(args[i+1])
			if err != nil || secs <= 0 {
				return resp.ErrorVal("ERR invalid expire time in 'set' command")
			}
			ttl = time.Duration(secs) * time.Second
			i += 2
		case "PX":
			if i+1 >= len(args) {
				return resp.ErrorVal("ERR syntax error")
			}
			ms, err := resp.ParseInt(args[i+1])
			if err != nil || ms <= 0 {
				return resp.ErrorVal("ERR invalid expire time in 'set' command")
			}
			ttl = time.Duration(ms) * time.Millisecond
			i += 2
		case "NX":
			nx = true
			i++
		case "XX":
			xx = true
			i++
		default:
			return resp.ErrorVal("ERR syntax error")
		}
	}

	if nx && xx {
		return resp.ErrorVal("ERR XX and NX options at the same time are not compatible")
	}

	if nx {
		if !s.store.SetNX(key, value, ttl) {
			return resp.NullBulkString()
		}
	} else if xx {
		if !s.store.SetXX(key, value, ttl) {
			return resp.NullBulkString()
		}
	} else {
		s.store.Set(key, value, ttl)
	}

	s.appendAOF("SET", args)
	return resp.SimpleStringVal("OK")
}

func cmdGet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'get' command")
	}
	val, ok := s.store.Get(args[0].Str)
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkStringVal(val)
}

func cmdMSet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 || len(args)%2 != 0 {
		return resp.ErrorVal("ERR wrong number of arguments for 'mset' command")
	}
	for i := 0; i < len(args); i += 2 {
		s.store.Set(args[i].Str, args[i+1].Str, 0)
	}
	s.appendAOF("MSET", args)
	return resp.SimpleStringVal("OK")
}

func cmdMGet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'mget' command")
	}
	results := make([]resp.Value, len(args))
	for i, arg := range args {
		val, ok := s.store.Get(arg.Str)
		if !ok {
			results[i] = resp.NullBulkString()
		} else {
			results[i] = resp.BulkStringVal(val)
		}
	}
	return resp.ArrayVal(results)
}

func cmdIncr(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'incr' command")
	}
	val, err := s.store.IncrBy(args[0].Str, 1)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("INCR", args)
	return resp.IntegerVal(val)
}

func cmdDecr(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'decr' command")
	}
	val, err := s.store.IncrBy(args[0].Str, -1)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("DECR", args)
	return resp.IntegerVal(val)
}

func cmdIncrBy(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'incrby' command")
	}
	delta, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	val, err := s.store.IncrBy(args[0].Str, delta)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("INCRBY", args)
	return resp.IntegerVal(val)
}

func cmdDecrBy(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'decrby' command")
	}
	delta, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	val, err := s.store.IncrBy(args[0].Str, -delta)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("DECRBY", args)
	return resp.IntegerVal(val)
}

func cmdAppend(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'append' command")
	}
	key := args[0].Str
	val, ok := s.store.Get(key)
	if !ok {
		val = ""
	}
	val += args[1].Str
	s.store.Set(key, val, 0)
	s.appendAOF("SET", []resp.Value{args[0], resp.BulkStringVal(val)})
	return resp.IntegerVal(int64(len(val)))
}

// --- Key ---

func cmdDel(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'del' command")
	}
	keys := make([]string, len(args))
	for i, a := range args {
		keys[i] = a.Str
	}
	count := s.store.Del(keys...)
	s.appendAOF("DEL", args)
	return resp.IntegerVal(int64(count))
}

func cmdExists(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'exists' command")
	}
	keys := make([]string, len(args))
	for i, a := range args {
		keys[i] = a.Str
	}
	count := s.store.Exists(keys...)
	return resp.IntegerVal(int64(count))
}

func cmdType(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'type' command")
	}
	return resp.SimpleStringVal(s.store.Type(args[0].Str))
}

func cmdKeys(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'keys' command")
	}
	keys := s.store.Keys(args[0].Str)
	vals := make([]resp.Value, len(keys))
	for i, k := range keys {
		vals[i] = resp.BulkStringVal(k)
	}
	return resp.ArrayVal(vals)
}

func cmdRename(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'rename' command")
	}
	err := s.store.Rename(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("RENAME", args)
	return resp.SimpleStringVal("OK")
}

func cmdExpire(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'expire' command")
	}
	secs, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	ok := s.store.Expire(args[0].Str, time.Duration(secs)*time.Second)
	s.appendAOF("EXPIRE", args)
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdPExpire(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'pexpire' command")
	}
	ms, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	ok := s.store.Expire(args[0].Str, time.Duration(ms)*time.Millisecond)
	s.appendAOF("PEXPIRE", args)
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdTTL(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'ttl' command")
	}
	ttl := s.store.GetTTL(args[0].Str)
	if ttl == -2 {
		return resp.IntegerVal(-2)
	}
	if ttl == -1 {
		return resp.IntegerVal(-1)
	}
	return resp.IntegerVal(int64(ttl.Seconds()))
}

func cmdPTTL(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'pttl' command")
	}
	ttl := s.store.GetTTL(args[0].Str)
	if ttl == -2 {
		return resp.IntegerVal(-2)
	}
	if ttl == -1 {
		return resp.IntegerVal(-1)
	}
	return resp.IntegerVal(ttl.Milliseconds())
}

func cmdPersist(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'persist' command")
	}
	ok := s.store.Persist(args[0].Str)
	s.appendAOF("PERSIST", args)
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

// --- List ---

func cmdLPush(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'lpush' command")
	}
	vals := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		vals[i-1] = args[i].Str
	}
	n, err := s.store.LPush(args[0].Str, vals...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("LPUSH", args)
	return resp.IntegerVal(int64(n))
}

func cmdRPush(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'rpush' command")
	}
	vals := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		vals[i-1] = args[i].Str
	}
	n, err := s.store.RPush(args[0].Str, vals...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("RPUSH", args)
	return resp.IntegerVal(int64(n))
}

func cmdLPop(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'lpop' command")
	}
	val, ok, err := s.store.LPop(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if !ok {
		return resp.NullBulkString()
	}
	s.appendAOF("LPOP", args)
	return resp.BulkStringVal(val)
}

func cmdRPop(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'rpop' command")
	}
	val, ok, err := s.store.RPop(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if !ok {
		return resp.NullBulkString()
	}
	s.appendAOF("RPOP", args)
	return resp.BulkStringVal(val)
}

func cmdLRange(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 3 {
		return resp.ErrorVal("ERR wrong number of arguments for 'lrange' command")
	}
	start, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	stop, err := resp.ParseInt(args[2])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	items, err := s.store.LRange(args[0].Str, int(start), int(stop))
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	vals := make([]resp.Value, len(items))
	for i, item := range items {
		vals[i] = resp.BulkStringVal(item)
	}
	return resp.ArrayVal(vals)
}

func cmdLLen(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'llen' command")
	}
	n, err := s.store.LLen(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	return resp.IntegerVal(int64(n))
}

// --- Set ---

func cmdSAdd(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'sadd' command")
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = args[i].Str
	}
	n, err := s.store.SAdd(args[0].Str, members...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("SADD", args)
	return resp.IntegerVal(int64(n))
}

func cmdSRem(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'srem' command")
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = args[i].Str
	}
	n, err := s.store.SRem(args[0].Str, members...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("SREM", args)
	return resp.IntegerVal(int64(n))
}

func cmdSMembers(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'smembers' command")
	}
	members, err := s.store.SMembers(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	vals := make([]resp.Value, len(members))
	for i, m := range members {
		vals[i] = resp.BulkStringVal(m)
	}
	return resp.ArrayVal(vals)
}

func cmdSIsMember(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'sismember' command")
	}
	ok, err := s.store.SIsMember(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdSCard(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'scard' command")
	}
	n, err := s.store.SCard(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	return resp.IntegerVal(int64(n))
}

// --- Hash ---

func cmdHSet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 3 || len(args)%2 == 0 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hset' command")
	}
	fields := make(map[string]string)
	for i := 1; i < len(args); i += 2 {
		fields[args[i].Str] = args[i+1].Str
	}
	n, err := s.store.HSet(args[0].Str, fields)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("HSET", args)
	return resp.IntegerVal(int64(n))
}

func cmdHGet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hget' command")
	}
	val, ok, err := s.store.HGet(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkStringVal(val)
}

func cmdHDel(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hdel' command")
	}
	fields := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		fields[i-1] = args[i].Str
	}
	n, err := s.store.HDel(args[0].Str, fields...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("HDEL", args)
	return resp.IntegerVal(int64(n))
}

func cmdHGetAll(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hgetall' command")
	}
	all, err := s.store.HGetAll(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if all == nil {
		return resp.ArrayVal(nil)
	}
	vals := make([]resp.Value, 0, len(all)*2)
	for k, v := range all {
		vals = append(vals, resp.BulkStringVal(k), resp.BulkStringVal(v))
	}
	return resp.ArrayVal(vals)
}

func cmdHExists(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hexists' command")
	}
	ok, err := s.store.HExists(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdHLen(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hlen' command")
	}
	n, err := s.store.HLen(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	return resp.IntegerVal(int64(n))
}

// --- Pub/Sub ---

func cmdSubscribe(s *Server, c *Client, args []resp.Value) resp.Value {
	if c == nil || len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'subscribe' command")
	}
	if c.subscriber == nil {
		c.subscriber = pubsub.NewSubscriber()
	}
	c.subMode = true
	channels := make([]string, len(args))
	for i, a := range args {
		channels[i] = a.Str
	}
	s.ps.Subscribe(c.subscriber, channels...)
	// Start the forwarder goroutine to push messages to the TCP connection.
	s.startSubForwarder(c)
	return resp.Value{}
}

func cmdUnsubscribe(s *Server, c *Client, args []resp.Value) resp.Value {
	if c == nil {
		return resp.ErrorVal("ERR wrong number of arguments for 'unsubscribe' command")
	}
	if c.subscriber == nil {
		return resp.SimpleStringVal("OK")
	}
	channels := make([]string, len(args))
	for i, a := range args {
		channels[i] = a.Str
	}
	remaining := s.ps.Unsubscribe(c.subscriber, channels...)
	// Drain any remaining unsubscribe confirmations.
	s.drainPubSubMessages(c)
	if remaining == 0 {
		c.subMode = false
		if c.subForwarder != nil {
			close(c.subForwarder)
			c.subForwarder = nil
		}
	}
	return resp.Value{}
}

func cmdPublish(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'publish' command")
	}
	count := s.ps.Publish(args[0].Str, args[1].Str)
	return resp.IntegerVal(int64(count))
}

// --- Transaction ---

func cmdMulti(_ *Server, c *Client, _ []resp.Value) resp.Value {
	if c == nil {
		return resp.SimpleStringVal("OK")
	}
	if c.inMulti {
		return resp.ErrorVal("ERR MULTI calls can not be nested")
	}
	c.inMulti = true
	c.multiQueue = nil
	return resp.SimpleStringVal("OK")
}

func cmdExec(s *Server, c *Client, _ []resp.Value) resp.Value {
	if c == nil {
		return resp.NullArray()
	}
	if !c.inMulti {
		return resp.ErrorVal("ERR EXEC without MULTI")
	}
	c.inMulti = false
	results := make([]resp.Value, len(c.multiQueue))
	for i, cmdVal := range c.multiQueue {
		cmd, args := cmdVal.ToCommandArgs()
		handler, ok := s.handlers[cmd]
		if !ok {
			results[i] = resp.ErrorVal(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(cmd)))
			continue
		}
		results[i] = handler(s, c, args)
	}
	c.multiQueue = nil
	return resp.ArrayVal(results)
}

func cmdDiscard(_ *Server, c *Client, _ []resp.Value) resp.Value {
	if c == nil {
		return resp.SimpleStringVal("OK")
	}
	if !c.inMulti {
		return resp.ErrorVal("ERR DISCARD without MULTI")
	}
	c.inMulti = false
	c.multiQueue = nil
	return resp.SimpleStringVal("OK")
}

// --- Server ---

func cmdDBSize(s *Server, _ *Client, _ []resp.Value) resp.Value {
	return resp.IntegerVal(int64(s.store.DBSize()))
}

func cmdFlushDB(s *Server, _ *Client, _ []resp.Value) resp.Value {
	s.store.FlushDB()
	s.appendAOF("FLUSHDB", nil)
	return resp.SimpleStringVal("OK")
}

func cmdInfo(s *Server, _ *Client, _ []resp.Value) resp.Value {
	uptime := time.Since(s.startAt)
	info := fmt.Sprintf(
		"# Server\r\n"+
			"redis_version:0.1.0-clone\r\n"+
			"go_version:%s\r\n"+
			"process_id:%d\r\n"+
			"uptime_in_seconds:%d\r\n"+
			"uptime_in_days:%d\r\n"+
			"\r\n"+
			"# Clients\r\n"+
			"connected_clients:%d\r\n"+
			"\r\n"+
			"# Stats\r\n"+
			"total_connections_received:%d\r\n"+
			"total_commands_processed:%d\r\n"+
			"\r\n"+
			"# Keyspace\r\n"+
			"db0:keys=%d\r\n",
		runtime.Version(),
		os.Getpid(),
		int(uptime.Seconds()),
		int(uptime.Hours()/24),
		s.connectedCount.Load(),
		s.totalConns.Load(),
		s.totalCmds.Load(),
		s.store.DBSize(),
	)
	return resp.BulkStringVal(info)
}

func cmdConfig(_ *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'config' command")
	}
	sub := strings.ToUpper(args[0].Str)
	switch sub {
	case "GET":
		return resp.ArrayVal(nil)
	case "SET":
		return resp.SimpleStringVal("OK")
	default:
		return resp.ErrorVal(fmt.Sprintf("ERR Unknown subcommand or wrong number of arguments for CONFIG %s", sub))
	}
}
	s.handlers["PING"] = cmdPing
	s.handlers["ECHO"] = cmdEcho
	s.handlers["QUIT"] = cmdQuit
	s.handlers["COMMAND"] = cmdCommand

	// String
	s.handlers["SET"] = cmdSet
	s.handlers["GET"] = cmdGet
	s.handlers["MSET"] = cmdMSet
	s.handlers["MGET"] = cmdMGet
	s.handlers["INCR"] = cmdIncr
	s.handlers["DECR"] = cmdDecr
	s.handlers["INCRBY"] = cmdIncrBy
	s.handlers["DECRBY"] = cmdDecrBy
	s.handlers["APPEND"] = cmdAppend

	// Key
	s.handlers["DEL"] = cmdDel
	s.handlers["EXISTS"] = cmdExists
	s.handlers["TYPE"] = cmdType
	s.handlers["KEYS"] = cmdKeys
	s.handlers["RENAME"] = cmdRename
	s.handlers["EXPIRE"] = cmdExpire
	s.handlers["PEXPIRE"] = cmdPExpire
	s.handlers["TTL"] = cmdTTL
	s.handlers["PTTL"] = cmdPTTL
	s.handlers["PERSIST"] = cmdPersist

	// List
	s.handlers["LPUSH"] = cmdLPush
	s.handlers["RPUSH"] = cmdRPush
	s.handlers["LPOP"] = cmdLPop
	s.handlers["RPOP"] = cmdRPop
	s.handlers["LRANGE"] = cmdLRange
	s.handlers["LLEN"] = cmdLLen

	// Set
	s.handlers["SADD"] = cmdSAdd
	s.handlers["SREM"] = cmdSRem
	s.handlers["SMEMBERS"] = cmdSMembers
	s.handlers["SISMEMBER"] = cmdSIsMember
	s.handlers["SCARD"] = cmdSCard

	// Hash
	s.handlers["HSET"] = cmdHSet
	s.handlers["HGET"] = cmdHGet
	s.handlers["HDEL"] = cmdHDel
	s.handlers["HGETALL"] = cmdHGetAll
	s.handlers["HEXISTS"] = cmdHExists
	s.handlers["HLEN"] = cmdHLen

	// Pub/Sub
	s.handlers["SUBSCRIBE"] = cmdSubscribe
	s.handlers["UNSUBSCRIBE"] = cmdUnsubscribe
	s.handlers["PUBLISH"] = cmdPublish

	// Transaction
	s.handlers["MULTI"] = cmdMulti
	s.handlers["EXEC"] = cmdExec
	s.handlers["DISCARD"] = cmdDiscard

	// Server
}


// --- Connection ---

func cmdPing(_ *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) > 0 {
		return resp.BulkStringVal(args[0].Str)
	}
	return resp.SimpleStringVal("PONG")
}

func cmdEcho(_ *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'echo' command")
	}
	return resp.BulkStringVal(args[0].Str)
}

func cmdQuit(_ *Server, _ *Client, _ []resp.Value) resp.Value {
	return resp.SimpleStringVal("OK")
}

func cmdCommand(_ *Server, _ *Client, _ []resp.Value) resp.Value {
	return resp.SimpleStringVal("OK")
}

// --- String ---

func cmdSet(s *Server, c *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'set' command")
	}
	key := args[0].Str
	value := args[1].Str
	var ttl time.Duration
	nx := false
	xx := false

	i := 2
	for i < len(args) {
		opt := strings.ToUpper(args[i].Str)
		switch opt {
		case "EX":
			if i+1 >= len(args) {
				return resp.ErrorVal("ERR syntax error")
			}
			secs, err := resp.ParseInt(args[i+1])
			if err != nil || secs <= 0 {
				return resp.ErrorVal("ERR invalid expire time in 'set' command")
			}
			ttl = time.Duration(secs) * time.Second
			i += 2
		case "PX":
			if i+1 >= len(args) {
				return resp.ErrorVal("ERR syntax error")
			}
			ms, err := resp.ParseInt(args[i+1])
			if err != nil || ms <= 0 {
				return resp.ErrorVal("ERR invalid expire time in 'set' command")
			}
			ttl = time.Duration(ms) * time.Millisecond
			i += 2
		case "NX":
			nx = true
			i++
		case "XX":
			xx = true
			i++
		default:
			return resp.ErrorVal("ERR syntax error")
		}
	}

	if nx && xx {
		return resp.ErrorVal("ERR XX and NX options at the same time are not compatible")
	}

	if nx {
		if !s.store.SetNX(key, value, ttl) {
			return resp.NullBulkString()
		}
	} else if xx {
		if !s.store.SetXX(key, value, ttl) {
			return resp.NullBulkString()
		}
	} else {
		s.store.Set(key, value, ttl)
	}

	s.appendAOF("SET", args)
	return resp.SimpleStringVal("OK")
}

func cmdGet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'get' command")
	}
	val, ok := s.store.Get(args[0].Str)
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkStringVal(val)
}

func cmdMSet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 || len(args)%2 != 0 {
		return resp.ErrorVal("ERR wrong number of arguments for 'mset' command")
	}
	for i := 0; i < len(args); i += 2 {
		s.store.Set(args[i].Str, args[i+1].Str, 0)
	}
	s.appendAOF("MSET", args)
	return resp.SimpleStringVal("OK")
}

func cmdMGet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'mget' command")
	}
	results := make([]resp.Value, len(args))
	for i, arg := range args {
		val, ok := s.store.Get(arg.Str)
		if !ok {
			results[i] = resp.NullBulkString()
		} else {
			results[i] = resp.BulkStringVal(val)
		}
	}
	return resp.ArrayVal(results)
}

func cmdIncr(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'incr' command")
	}
	val, err := s.store.IncrBy(args[0].Str, 1)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("INCR", args)
	return resp.IntegerVal(val)
}

func cmdDecr(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'decr' command")
	}
	val, err := s.store.IncrBy(args[0].Str, -1)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("DECR", args)
	return resp.IntegerVal(val)
}

func cmdIncrBy(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'incrby' command")
	}
	delta, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	val, err := s.store.IncrBy(args[0].Str, delta)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("INCRBY", args)
	return resp.IntegerVal(val)
}

func cmdDecrBy(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'decrby' command")
	}
	delta, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	val, err := s.store.IncrBy(args[0].Str, -delta)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("DECRBY", args)
	return resp.IntegerVal(val)
}

func cmdAppend(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'append' command")
	}
	key := args[0].Str
	val, ok := s.store.Get(key)
	if !ok {
		val = ""
	}
	val += args[1].Str
	s.store.Set(key, val, 0)
	s.appendAOF("SET", []resp.Value{args[0], resp.BulkStringVal(val)})
	return resp.IntegerVal(int64(len(val)))
}

// --- Key ---

func cmdDel(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'del' command")
	}
	keys := make([]string, len(args))
	for i, a := range args {
		keys[i] = a.Str
	}
	count := s.store.Del(keys...)
	s.appendAOF("DEL", args)
	return resp.IntegerVal(int64(count))
}

func cmdExists(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'exists' command")
	}
	keys := make([]string, len(args))
	for i, a := range args {
		keys[i] = a.Str
	}
	count := s.store.Exists(keys...)
	return resp.IntegerVal(int64(count))
}

func cmdType(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'type' command")
	}
	return resp.SimpleStringVal(s.store.Type(args[0].Str))
}

func cmdKeys(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'keys' command")
	}
	keys := s.store.Keys(args[0].Str)
	vals := make([]resp.Value, len(keys))
	for i, k := range keys {
		vals[i] = resp.BulkStringVal(k)
	}
	return resp.ArrayVal(vals)
}

func cmdRename(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'rename' command")
	}
	err := s.store.Rename(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("RENAME", args)
	return resp.SimpleStringVal("OK")
}

func cmdExpire(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'expire' command")
	}
	secs, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	ok := s.store.Expire(args[0].Str, time.Duration(secs)*time.Second)
	s.appendAOF("EXPIRE", args)
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdPExpire(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'pexpire' command")
	}
	ms, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	ok := s.store.Expire(args[0].Str, time.Duration(ms)*time.Millisecond)
	s.appendAOF("PEXPIRE", args)
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdTTL(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'ttl' command")
	}
	ttl := s.store.GetTTL(args[0].Str)
	if ttl == -2 {
		return resp.IntegerVal(-2)
	}
	if ttl == -1 {
		return resp.IntegerVal(-1)
	}
	return resp.IntegerVal(int64(ttl.Seconds()))
}

func cmdPTTL(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'pttl' command")
	}
	ttl := s.store.GetTTL(args[0].Str)
	if ttl == -2 {
		return resp.IntegerVal(-2)
	}
	if ttl == -1 {
		return resp.IntegerVal(-1)
	}
	return resp.IntegerVal(ttl.Milliseconds())
}

func cmdPersist(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'persist' command")
	}
	ok := s.store.Persist(args[0].Str)
	s.appendAOF("PERSIST", args)
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

// --- List ---

func cmdLPush(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'lpush' command")
	}
	vals := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		vals[i-1] = args[i].Str
	}
	n, err := s.store.LPush(args[0].Str, vals...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("LPUSH", args)
	return resp.IntegerVal(int64(n))
}

func cmdRPush(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'rpush' command")
	}
	vals := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		vals[i-1] = args[i].Str
	}
	n, err := s.store.RPush(args[0].Str, vals...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("RPUSH", args)
	return resp.IntegerVal(int64(n))
}

func cmdLPop(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'lpop' command")
	}
	val, ok, err := s.store.LPop(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if !ok {
		return resp.NullBulkString()
	}
	s.appendAOF("LPOP", args)
	return resp.BulkStringVal(val)
}

func cmdRPop(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'rpop' command")
	}
	val, ok, err := s.store.RPop(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if !ok {
		return resp.NullBulkString()
	}
	s.appendAOF("RPOP", args)
	return resp.BulkStringVal(val)
}

func cmdLRange(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 3 {
		return resp.ErrorVal("ERR wrong number of arguments for 'lrange' command")
	}
	start, err := resp.ParseInt(args[1])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	stop, err := resp.ParseInt(args[2])
	if err != nil {
		return resp.ErrorVal("ERR value is not an integer or out of range")
	}
	items, err := s.store.LRange(args[0].Str, int(start), int(stop))
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	vals := make([]resp.Value, len(items))
	for i, item := range items {
		vals[i] = resp.BulkStringVal(item)
	}
	return resp.ArrayVal(vals)
}

func cmdLLen(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'llen' command")
	}
	n, err := s.store.LLen(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	return resp.IntegerVal(int64(n))
}

// --- Set ---

func cmdSAdd(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'sadd' command")
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = args[i].Str
	}
	n, err := s.store.SAdd(args[0].Str, members...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("SADD", args)
	return resp.IntegerVal(int64(n))
}

func cmdSRem(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'srem' command")
	}
	members := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		members[i-1] = args[i].Str
	}
	n, err := s.store.SRem(args[0].Str, members...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("SREM", args)
	return resp.IntegerVal(int64(n))
}

func cmdSMembers(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'smembers' command")
	}
	members, err := s.store.SMembers(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	vals := make([]resp.Value, len(members))
	for i, m := range members {
		vals[i] = resp.BulkStringVal(m)
	}
	return resp.ArrayVal(vals)
}

func cmdSIsMember(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'sismember' command")
	}
	ok, err := s.store.SIsMember(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdSCard(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'scard' command")
	}
	n, err := s.store.SCard(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	return resp.IntegerVal(int64(n))
}

// --- Hash ---

func cmdHSet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 3 || len(args)%2 == 0 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hset' command")
	}
	fields := make(map[string]string)
	for i := 1; i < len(args); i += 2 {
		fields[args[i].Str] = args[i+1].Str
	}
	n, err := s.store.HSet(args[0].Str, fields)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("HSET", args)
	return resp.IntegerVal(int64(n))
}

func cmdHGet(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hget' command")
	}
	val, ok, err := s.store.HGet(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if !ok {
		return resp.NullBulkString()
	}
	return resp.BulkStringVal(val)
}

func cmdHDel(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) < 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hdel' command")
	}
	fields := make([]string, len(args)-1)
	for i := 1; i < len(args); i++ {
		fields[i-1] = args[i].Str
	}
	n, err := s.store.HDel(args[0].Str, fields...)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	s.appendAOF("HDEL", args)
	return resp.IntegerVal(int64(n))
}

func cmdHGetAll(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hgetall' command")
	}
	all, err := s.store.HGetAll(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if all == nil {
		return resp.ArrayVal(nil)
	}
	vals := make([]resp.Value, 0, len(all)*2)
	for k, v := range all {
		vals = append(vals, resp.BulkStringVal(k), resp.BulkStringVal(v))
	}
	return resp.ArrayVal(vals)
}

func cmdHExists(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hexists' command")
	}
	ok, err := s.store.HExists(args[0].Str, args[1].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	if ok {
		return resp.IntegerVal(1)
	}
	return resp.IntegerVal(0)
}

func cmdHLen(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'hlen' command")
	}
	n, err := s.store.HLen(args[0].Str)
	if err != nil {
		return resp.ErrorVal(err.Error())
	}
	return resp.IntegerVal(int64(n))
}

// --- Pub/Sub ---

func cmdSubscribe(s *Server, c *Client, args []resp.Value) resp.Value {
	if c == nil || len(args) < 1 {
		return resp.ErrorVal("ERR wrong number of arguments for 'subscribe' command")
	}
	if c.subscriber == nil {
		c.subscriber = pubsub.NewSubscriber()
	}
	c.subMode = true
	channels := make([]string, len(args))
	for i, a := range args {
		channels[i] = a.Str
	}
	s.ps.Subscribe(c.subscriber, channels...)
	// Start the forwarder goroutine to push messages to the TCP connection.
	s.startSubForwarder(c)
	return resp.Value{}
}

func cmdUnsubscribe(s *Server, c *Client, args []resp.Value) resp.Value {
	if c == nil {
		return resp.ErrorVal("ERR wrong number of arguments for 'unsubscribe' command")
	}
	if c.subscriber == nil {
		return resp.SimpleStringVal("OK")
	}
	channels := make([]string, len(args))
	for i, a := range args {
		channels[i] = a.Str
	}
	remaining := s.ps.Unsubscribe(c.subscriber, channels...)
	// Drain any remaining unsubscribe confirmations.
	s.drainPubSubMessages(c)
	if remaining == 0 {
		c.subMode = false
		if c.subForwarder != nil {
			close(c.subForwarder)
			c.subForwarder = nil
		}
	}
	return resp.Value{}
}

func cmdPublish(s *Server, _ *Client, args []resp.Value) resp.Value {
	if len(args) != 2 {
		return resp.ErrorVal("ERR wrong number of arguments for 'publish' command")
	}
	count := s.ps.Publish(args[0].Str, args[1].Str)
	return resp.IntegerVal(int64(count))
}

// --- Transaction ---

func cmdMulti(_ *Server, c *Client, _ []resp.Value) resp.Value {
	if c == nil {
		return resp.SimpleStringVal("OK")
	}
	if c.inMulti {
		return resp.ErrorVal("ERR MULTI calls can not be nested")
	}
	c.inMulti = true
	c.multiQueue = nil
	return resp.SimpleStringVal("OK")
}

func cmdExec(s *Server, c *Client, _ []resp.Value) resp.Value {
	if c == nil {
		return resp.NullArray()
	}
	if !c.inMulti {
		return resp.ErrorVal("ERR EXEC without MULTI")
	}
	c.inMulti = false
	results := make([]resp.Value, len(c.multiQueue))
	for i, cmdVal := range c.multiQueue {
		cmd, args := cmdVal.ToCommandArgs()
		handler, ok := s.handlers[cmd]
		if !ok {
			results[i] = resp.ErrorVal(fmt.Sprintf("ERR unknown command '%s'", strings.ToLower(cmd)))
			continue
		}
		results[i] = handler(s, c, args)
	}
	c.multiQueue = nil
	return resp.ArrayVal(results)
}

func cmdDiscard(_ *Server, c *Client, _ []resp.Value) resp.Value {
	if c == nil {
		return resp.SimpleStringVal("OK")
	}
	if !c.inMulti {
		return resp.ErrorVal("ERR DISCARD without MULTI")
	}
	c.inMulti = false
	c.multiQueue = nil
	return resp.SimpleStringVal("OK")
}

// --- Server ---

