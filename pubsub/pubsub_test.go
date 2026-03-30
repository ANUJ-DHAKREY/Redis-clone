package pubsub

import (
	"sync"
	"testing"
	"time"
)

func TestSubscribePublish(t *testing.T) {
	ps := New()
	sub := NewSubscriber()
	defer sub.Close()

	ps.Subscribe(sub, "news")
	select {
	case <-sub.Chan():
	case <-time.After(time.Second):
		t.Fatal("timeout waiting for subscribe confirm")
	}

	count := ps.Publish("news", "hello")
	if count != 1 {
		t.Errorf("expected 1, got %d", count)
	}

	select {
	case msg := <-sub.Chan():
		if msg.Array[0].Str != "message" || msg.Array[2].Str != "hello" {
			t.Errorf("unexpected: %v", msg)
		}
	case <-time.After(time.Second):
		t.Fatal("timeout")
	}
}

func TestUnsubscribe(t *testing.T) {
	ps := New()
	sub := NewSubscriber()
	defer sub.Close()

	ps.Subscribe(sub, "ch1", "ch2")
	<-sub.Chan()
	<-sub.Chan()

	ps.Unsubscribe(sub, "ch1")
	<-sub.Chan()

	if ps.Publish("ch1", "msg") != 0 {
		t.Error("expected 0 after unsubscribe")
	}
	if ps.Publish("ch2", "msg") != 1 {
		t.Error("expected 1")
	}
}

func TestConcurrentPublish(t *testing.T) {
	ps := New()
	sub := NewSubscriber()
	defer sub.Close()

	ps.Subscribe(sub, "ch")
	<-sub.Chan()

	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ps.Publish("ch", "msg")
		}()
	}
	wg.Wait()

	received := 0
	for {
		select {
		case <-sub.Chan():
			received++
		case <-time.After(100 * time.Millisecond):
			goto done
		}
	}
done:
	if received != 100 {
		t.Errorf("expected 100, got %d", received)
	}
}

func TestRemoveSubscriber(t *testing.T) {
	ps := New()
	sub := NewSubscriber()
	ps.Subscribe(sub, "ch")
	<-sub.Chan()

	ps.RemoveSubscriber(sub)
	if ps.Publish("ch", "msg") != 0 {
		t.Error("expected 0 after removal")
	}
}
