package nbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os/exec"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

const testStream = "nbus:all"

// newValkey starts a private server for one test, because the retry rules rest
// on the server's own delivery counts and transactions.
func newValkey(t *testing.T) *redis.Client {
	t.Helper()
	bin, err := exec.LookPath("valkey-server")
	if err != nil {
		if bin, err = exec.LookPath("redis-server"); err != nil {
			t.Skip("needs valkey-server or redis-server")
		}
	}
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_, port, _ := net.SplitHostPort(addr)
	_ = l.Close()
	cmd := exec.Command(bin, "--port", port, "--bind", "127.0.0.1", "--save", "", "--dir", t.TempDir())
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	t.Cleanup(func() { _ = rdb.Close(); _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for deadline := time.Now().Add(10 * time.Second); rdb.Ping(t.Context()).Err() != nil; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("valkey did not start")
		}
	}
	return rdb
}

func newTestSubscriber(t *testing.T, rdb *redis.Client) *Subscriber {
	t.Helper()
	sub := NewSubscriber(rdb, Config{Source: "/test", Group: "g", Consumer: "c1"}, discardLogger())
	if err := sub.ensureGroup(t.Context(), testStream); err != nil {
		t.Fatal(err)
	}
	return sub
}

func publish(t *testing.T, rdb *redis.Client, channel string) {
	t.Helper()
	if err := NewPublisher(rdb, Config{Source: "/test"}, discardLogger()).PublishSync(t.Context(), channel, map[string]int{"n": 1}); err != nil {
		t.Fatal(err)
	}
}

// deliver reads every new entry and processes it, as Run does.
func deliver(t *testing.T, s *Subscriber) {
	t.Helper()
	res, err := s.rdb.XReadGroup(t.Context(), &redis.XReadGroupArgs{
		Group: "g", Consumer: "c1", Streams: []string{testStream, ">"}, Count: 100, Block: -1,
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		t.Fatal(err)
	}
	for _, str := range res {
		for _, m := range str.Messages {
			s.processMessage(t.Context(), testStream, m)
		}
	}
}

// reap makes every pending entry old enough to reclaim, then sweeps once.
func reap(t *testing.T, s *Subscriber) {
	t.Helper()
	for _, p := range pendingEntries(t, s.rdb) {
		if err := s.rdb.Do(t.Context(), "XCLAIM", testStream, "g", "c1", 0, p.ID,
			"IDLE", (ReapMinIdle + time.Second).Milliseconds(), "RETRYCOUNT", p.RetryCount, "JUSTID").Err(); err != nil {
			t.Fatal(err)
		}
	}
	s.reapStale(t.Context(), testStream)
}

func pendingEntries(t *testing.T, rdb *redis.Client) []redis.XPendingExt {
	t.Helper()
	p, err := rdb.XPendingExt(t.Context(), &redis.XPendingExtArgs{Stream: testStream, Group: "g", Start: "-", End: "+", Count: 100}).Result()
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func handlerDeadLetters(t *testing.T, rdb *redis.Client) []handlerDeadLetter {
	t.Helper()
	msgs, err := rdb.XRange(t.Context(), "nbus:bus.dead_letter", "-", "+").Result()
	if err != nil {
		t.Fatal(err)
	}
	out := make([]handlerDeadLetter, len(msgs))
	for i, m := range msgs {
		env, _, err := decodeEntry(m)
		if err == nil {
			err = json.Unmarshal(env.Data, &out[i])
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	return out
}

func TestFailedHandlerIsRetriedAndFinishedOnesAreNot(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	good, flaky := 0, 0
	sub.On("job.*", func(context.Context, Envelope) error { good++; return nil })
	sub.On("job.*", func(context.Context, Envelope) error {
		if flaky++; flaky == 1 {
			return errors.New("database away")
		}
		return nil
	})
	publish(t, rdb, "job.created")

	deliver(t, sub)
	if n := len(pendingEntries(t, rdb)); n != 1 {
		t.Fatalf("pending after a failure = %d, want 1", n)
	}
	reap(t, sub)
	if good != 1 || flaky != 2 {
		t.Errorf("good ran %d times, flaky %d, want 1 and 2", good, flaky)
	}
	if n := len(pendingEntries(t, rdb)); n != 0 {
		t.Errorf("pending after the retry = %d, want 0", n)
	}
	if dl := handlerDeadLetters(t, rdb); len(dl) != 0 {
		t.Errorf("dead letters = %+v, want none", dl)
	}
}

func TestPermanentFailureIsDeadLetteredWithoutARetry(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	calls := 0
	sub.On("job.*", func(context.Context, Envelope) error {
		calls++
		return fmt.Errorf("pause: %w", Permanent(errors.New("no such layer")))
	})
	publish(t, rdb, "job.created")

	deliver(t, sub)
	reap(t, sub)
	if calls != 1 {
		t.Errorf("handler ran %d times, want 1", calls)
	}
	if n := len(pendingEntries(t, rdb)); n != 0 {
		t.Errorf("pending = %d, want 0", n)
	}
	dl := handlerDeadLetters(t, rdb)
	if len(dl) != 1 || dl[0].RetryCount != 0 || dl[0].Error != "pause: no such layer" {
		t.Errorf("dead letters = %+v, want one with no retries and the handler's error", dl)
	}
}

func TestPermanentFailureDoesNotCancelAnotherHandlersRetry(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	flaky := 0
	sub.On("job.*", func(context.Context, Envelope) error {
		if flaky++; flaky == 1 {
			return errors.New("database away")
		}
		return nil
	})
	sub.On("job.*", func(context.Context, Envelope) error { return Permanent(errors.New("bad payload")) })
	publish(t, rdb, "job.created")

	deliver(t, sub)
	if n := len(pendingEntries(t, rdb)); n != 1 {
		t.Fatalf("pending while one handler can still succeed = %d, want 1", n)
	}
	reap(t, sub)
	if flaky != 2 {
		t.Errorf("flaky handler ran %d times, want 2", flaky)
	}
	if dl := handlerDeadLetters(t, rdb); len(dl) != 1 || dl[0].Error != "bad payload" {
		t.Errorf("dead letters = %+v, want one for the permanent failure", dl)
	}
}

func TestPermanentKeepsNil(t *testing.T) {
	if err := Permanent(nil); err != nil {
		t.Errorf("Permanent(nil) = %v", err)
	}
}

func TestEventIsDeadLetteredAfterMaxDeliveries(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	calls := 0
	sub.On("job.*", func(context.Context, Envelope) error { calls++; return errors.New("always broken") })
	publish(t, rdb, "job.created")

	deliver(t, sub)
	for range MaxDeliveries + 2 {
		reap(t, sub)
	}
	if calls != MaxDeliveries {
		t.Errorf("handler ran %d times, want %d", calls, MaxDeliveries)
	}
	if n := len(pendingEntries(t, rdb)); n != 0 {
		t.Errorf("pending = %d, want 0", n)
	}
	dl := handlerDeadLetters(t, rdb)
	if len(dl) != 1 {
		t.Fatalf("dead letters = %d, want 1", len(dl))
	}
	d := dl[0]
	if d.FailureReason != "handler_failed" || d.OriginalType != "job.created" || d.Error != "always broken" ||
		d.RetryCount != MaxDeliveries-1 || d.Group != "g" {
		t.Errorf("dead letter = %+v", d)
	}
	if orig, err := rdb.XRange(t.Context(), d.Stream, d.StreamID, d.StreamID).Result(); err != nil || len(orig) != 1 {
		t.Errorf("dead letter does not locate the event: %v %v", orig, err)
	}
}

func TestSameEventDeliveredTwiceRunsOnce(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	calls := 0
	sub.On("job.*", func(context.Context, Envelope) error { calls++; return nil })
	env, _ := NewEnvelope("/test", "job.created", nil)
	raw, _ := json.Marshal(env)
	for range 2 {
		if err := rdb.XAdd(t.Context(), &redis.XAddArgs{Stream: testStream, Values: entryValues(env, string(raw))}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	deliver(t, sub)
	if calls != 1 {
		t.Errorf("handler ran %d times, want 1", calls)
	}
	if n := len(pendingEntries(t, rdb)); n != 0 {
		t.Errorf("pending = %d, want 0", n)
	}
}

func TestEventThatKeepsKillingItsConsumerIsDeadLettered(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	calls := 0
	sub.On("job.*", func(context.Context, Envelope) error { calls++; return nil })
	publish(t, rdb, "job.created")
	// Read without settling, then set the count that repeated crashes leave.
	if err := rdb.XReadGroup(t.Context(), &redis.XReadGroupArgs{Group: "g", Consumer: "dead", Streams: []string{testStream, ">"}}).Err(); err != nil {
		t.Fatal(err)
	}
	id := pendingEntries(t, rdb)[0].ID
	if err := rdb.Do(t.Context(), "XCLAIM", testStream, "g", "dead", 0, id, "RETRYCOUNT", MaxDeliveries, "JUSTID").Err(); err != nil {
		t.Fatal(err)
	}
	reap(t, sub)
	if calls != 0 || len(handlerDeadLetters(t, rdb)) != 1 || len(pendingEntries(t, rdb)) != 0 {
		t.Errorf("calls=%d dead letters=%d pending=%d, want 0, 1, 0", calls, len(handlerDeadLetters(t, rdb)), len(pendingEntries(t, rdb)))
	}
}

func TestDeadLetterEventNeverMakesAnotherDeadLetter(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	sub.On("#", func(context.Context, Envelope) error { return errors.New("no") })
	publish(t, rdb, "bus.dead_letter")
	deliver(t, sub)
	for range MaxDeliveries {
		reap(t, sub)
	}
	if n := rdb.XLen(t.Context(), "nbus:bus.dead_letter").Val(); n != 1 {
		t.Errorf("dead-letter stream has %d entries, want only the published one", n)
	}
	if n := len(pendingEntries(t, rdb)); n != 0 {
		t.Errorf("pending = %d, want 0", n)
	}
}

func TestShutdownDuringHandlerKeepsOrSettlesTheEvent(t *testing.T) {
	for name, tc := range map[string]struct {
		result  error
		pending int
	}{"finished": {nil, 0}, "interrupted": {context.Canceled, 1}} {
		t.Run(name, func(t *testing.T) {
			rdb := newValkey(t)
			sub := newTestSubscriber(t, rdb)
			ctx, cancel := context.WithCancel(t.Context())
			started := make(chan struct{})
			sub.On("job.*", func(context.Context, Envelope) error {
				close(started)
				cancel()
				return tc.result
			})
			done := make(chan struct{})
			go func() { sub.Run(ctx); close(done) }()
			publish(t, rdb, "job.created")
			<-started
			<-done
			if n := len(pendingEntries(t, rdb)); n != tc.pending {
				t.Errorf("pending = %d, want %d", n, tc.pending)
			}
		})
	}
}

func TestRunRecreatesALostGroupWithoutMissingEvents(t *testing.T) {
	rdb := newValkey(t)
	sub := newTestSubscriber(t, rdb)
	seen := make(chan string, 10)
	sub.On("job.*", func(_ context.Context, e Envelope) error { seen <- e.Type; return nil })
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { sub.Run(ctx); close(done) }()
	defer func() { cancel(); <-done }()

	publish(t, rdb, "job.first")
	next := func() string {
		select {
		case s := <-seen:
			return s
		case <-time.After(10 * time.Second):
			return "nothing"
		}
	}
	if got := next(); got != "job.first" {
		t.Fatalf("first event = %s", got)
	}
	if err := rdb.XGroupDestroy(t.Context(), testStream, "g").Err(); err != nil {
		t.Fatal(err)
	}
	publish(t, rdb, "job.second")
	if got := next(); got != "job.second" {
		t.Errorf("event published while the group was gone = %s", got)
	}
}
