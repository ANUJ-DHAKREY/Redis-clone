package pubsub

import (
	"sync"

	"github.com/anuj-dhakrey/redis-clone/resp"
)

type Subscriber struct {
	mu       sync.Mutex
	channels map[string]struct{}
	msgCh    chan resp.Value
	closed   bool
}

func NewSubscriber() *Subscriber {
	return &Subscriber{
		channels: make(map[string]struct{}),
		msgCh:    make(chan resp.Value, 256),
	}
}

func (s *Subscriber) Chan() <-chan resp.Value {
	return s.msgCh
}

func (s *Subscriber) Close() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.closed {
		s.closed = true
		close(s.msgCh)
	}
}

func (s *Subscriber) send(v resp.Value) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	select {
	case s.msgCh <- v:
	default:
	}
}

type PubSub struct {
	mu       sync.RWMutex
	channels map[string]map[*Subscriber]struct{}
}

func New() *PubSub {
	return &PubSub{
		channels: make(map[string]map[*Subscriber]struct{}),
	}
}

func (ps *PubSub) Subscribe(sub *Subscriber, channels ...string) int {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	for _, ch := range channels {
		if _, ok := ps.channels[ch]; !ok {
			ps.channels[ch] = make(map[*Subscriber]struct{})
		}
		ps.channels[ch][sub] = struct{}{}
		sub.mu.Lock()
		sub.channels[ch] = struct{}{}
		sub.mu.Unlock()
		sub.send(resp.ArrayVal([]resp.Value{
			resp.BulkStringVal("subscribe"),
			resp.BulkStringVal(ch),
			resp.IntegerVal(int64(len(sub.channels))),
		}))
	}
	return len(sub.channels)
}

func (ps *PubSub) Unsubscribe(sub *Subscriber, channels ...string) int {
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if len(channels) == 0 {
		sub.mu.Lock()
		channels = make([]string, 0, len(sub.channels))
		for ch := range sub.channels {
			channels = append(channels, ch)
		}
		sub.mu.Unlock()
	}

	for _, ch := range channels {
		if subs, ok := ps.channels[ch]; ok {
			delete(subs, sub)
			if len(subs) == 0 {
				delete(ps.channels, ch)
			}
		}
		sub.mu.Lock()
		delete(sub.channels, ch)
		count := len(sub.channels)
		sub.mu.Unlock()
		sub.send(resp.ArrayVal([]resp.Value{
			resp.BulkStringVal("unsubscribe"),
			resp.BulkStringVal(ch),
			resp.IntegerVal(int64(count)),
		}))
	}
	return len(sub.channels)
}

func (ps *PubSub) Publish(channel, message string) int {
	ps.mu.RLock()
	subs, ok := ps.channels[channel]
	if !ok {
		ps.mu.RUnlock()
		return 0
	}
	targets := make([]*Subscriber, 0, len(subs))
	for sub := range subs {
		targets = append(targets, sub)
	}
	ps.mu.RUnlock()

	msg := resp.ArrayVal([]resp.Value{
		resp.BulkStringVal("message"),
		resp.BulkStringVal(channel),
		resp.BulkStringVal(message),
	})

	for _, sub := range targets {
		sub.send(msg)
	}
	return len(targets)
}

func (ps *PubSub) NumSub(channels ...string) map[string]int {
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	result := make(map[string]int, len(channels))
	for _, ch := range channels {
		if subs, ok := ps.channels[ch]; ok {
			result[ch] = len(subs)
		} else {
			result[ch] = 0
		}
	}
	return result
}

func (ps *PubSub) RemoveSubscriber(sub *Subscriber) {
	ps.Unsubscribe(sub)
	sub.Close()
}
