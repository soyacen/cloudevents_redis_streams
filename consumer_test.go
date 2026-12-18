package redis_streams

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	ceprotocol "github.com/cloudevents/sdk-go/v2/protocol"
	"github.com/redis/go-redis/v9"
)

type fakeRedisError string

func (e fakeRedisError) Error() string { return string(e) }
func (e fakeRedisError) RedisError()   {}

type fakeConsumerClient struct {
	mu sync.Mutex

	groupErr    error
	groupCalls  int
	groupStream string
	groupName   string
	groupStart  string

	readFunc  func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd
	readArgs  []redis.XReadGroupArgs
	claimFunc func(context.Context, *redis.XAutoClaimArgs) *redis.XAutoClaimWithDeletedCmd
	claimArgs []redis.XAutoClaimArgs

	ackErr    error
	ackCalls  int
	ackStream string
	ackGroup  string
	ackIDs    []string
	ackCtx    context.Context

	closeErr   error
	closeCalls int
}

func (f *fakeConsumerClient) XGroupCreateMkStream(_ context.Context, stream, group, start string) *redis.StatusCmd {
	f.mu.Lock()
	f.groupCalls++
	f.groupStream, f.groupName, f.groupStart = stream, group, start
	err := f.groupErr
	f.mu.Unlock()
	return redis.NewStatusResult("OK", err)
}

func (f *fakeConsumerClient) XReadGroup(ctx context.Context, args *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
	copy := *args
	copy.Streams = append([]string(nil), args.Streams...)
	f.mu.Lock()
	f.readArgs = append(f.readArgs, copy)
	readFunc := f.readFunc
	f.mu.Unlock()
	if readFunc != nil {
		return readFunc(ctx, args)
	}
	return xStreamResult(nil, redis.Nil)
}

func (f *fakeConsumerClient) XAutoClaimWithDeleted(ctx context.Context, args *redis.XAutoClaimArgs) *redis.XAutoClaimWithDeletedCmd {
	copy := *args
	f.mu.Lock()
	f.claimArgs = append(f.claimArgs, copy)
	claimFunc := f.claimFunc
	f.mu.Unlock()
	if claimFunc != nil {
		return claimFunc(ctx, args)
	}
	return xAutoClaimResult(nil, firstPendingID, nil, nil)
}

func (f *fakeConsumerClient) XAck(ctx context.Context, stream, group string, ids ...string) *redis.IntCmd {
	f.mu.Lock()
	f.ackCalls++
	f.ackStream, f.ackGroup = stream, group
	f.ackIDs = append([]string(nil), ids...)
	f.ackCtx = ctx
	err := f.ackErr
	f.mu.Unlock()
	return redis.NewIntResult(int64(len(ids)), err)
}

func (f *fakeConsumerClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closeCalls++
	return f.closeErr
}

func xStreamResult(streams []redis.XStream, err error) *redis.XStreamSliceCmd {
	cmd := redis.NewXStreamSliceCmd(context.Background())
	cmd.SetVal(streams)
	cmd.SetErr(err)
	return cmd
}

func xAutoClaimResult(messages []redis.XMessage, next string, deleted []string, err error) *redis.XAutoClaimWithDeletedCmd {
	cmd := redis.NewXAutoClaimWithDeletedCmd(context.Background())
	cmd.SetVal(messages, next, deleted)
	cmd.SetErr(err)
	return cmd
}

func newFakeConsumer(t *testing.T, client *fakeConsumerClient, opts ...ConsumerOption) *Consumer {
	t.Helper()
	c := &Consumer{
		Stream:   "events",
		Group:    "workers",
		Consumer: "worker-1",
		client:   client,
		startID:  "0",
		block:    time.Millisecond,
	}
	for _, opt := range opts {
		if err := opt(c); err != nil {
			t.Fatalf("ConsumerOption error = %v", err)
		}
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func TestConsumerReceiveInitializesGroupOnce(t *testing.T) {
	client := &fakeConsumerClient{groupErr: fakeRedisError("BUSYGROUP Consumer Group name already exists")}
	client.readFunc = func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		return xStreamResult([]redis.XStream{{Stream: "events", Messages: []redis.XMessage{{ID: "1-1"}}}}, nil)
	}
	c := newFakeConsumer(t, client)

	for i := 0; i < 2; i++ {
		msg, err := c.Receive(context.Background())
		if err != nil || msg.(*Message).Msg.ID != "1-1" {
			t.Fatalf("Receive() = (%v, %v)", msg, err)
		}
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.groupCalls != 1 {
		t.Errorf("group creation calls = %d", client.groupCalls)
	}
	if client.groupStream != "events" || client.groupName != "workers" || client.groupStart != "0" {
		t.Errorf("group creation = %q %q %q", client.groupStream, client.groupName, client.groupStart)
	}
	if len(client.readArgs) != 2 {
		t.Fatalf("XREADGROUP calls = %d", len(client.readArgs))
	}
	args := client.readArgs[0]
	if args.Group != "workers" || args.Consumer != "worker-1" || args.Count != 1 || args.Block != time.Millisecond {
		t.Errorf("XREADGROUP args = %+v", args)
	}
	if len(args.Streams) != 2 || args.Streams[0] != "events" || args.Streams[1] != ">" {
		t.Errorf("XREADGROUP Streams = %v", args.Streams)
	}
}

func TestConsumerGroupErrorIsRetried(t *testing.T) {
	groupErr := errors.New("group initialization failed")
	client := &fakeConsumerClient{groupErr: groupErr}
	c := newFakeConsumer(t, client)
	for i := 0; i < 2; i++ {
		if _, err := c.Receive(context.Background()); !errors.Is(err, groupErr) {
			t.Fatalf("Receive() error = %v", err)
		}
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.groupCalls != 2 {
		t.Errorf("group creation calls = %d", client.groupCalls)
	}
}

func TestConsumerReceiveRetriesRedisNil(t *testing.T) {
	client := &fakeConsumerClient{}
	calls := 0
	client.readFunc = func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		calls++
		if calls == 1 {
			return xStreamResult(nil, redis.Nil)
		}
		return xStreamResult([]redis.XStream{{Messages: []redis.XMessage{{ID: "2-1"}}}}, nil)
	}
	c := newFakeConsumer(t, client)
	msg, err := c.Receive(context.Background())
	if err != nil || msg.(*Message).Msg.ID != "2-1" || calls != 2 {
		t.Fatalf("Receive() = (%v, %v), reads = %d", msg, err, calls)
	}
}

func TestConsumerReceiveError(t *testing.T) {
	readErr := errors.New("read failed")
	client := &fakeConsumerClient{readFunc: func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		return xStreamResult(nil, readErr)
	}}
	c := newFakeConsumer(t, client)
	if _, err := c.Receive(context.Background()); !errors.Is(err, readErr) {
		t.Fatalf("Receive() error = %v", err)
	}
}

func TestConsumerAutoClaimAndFinish(t *testing.T) {
	ackErr := errors.New("ack failed")
	client := &fakeConsumerClient{ackErr: ackErr}
	client.claimFunc = func(context.Context, *redis.XAutoClaimArgs) *redis.XAutoClaimWithDeletedCmd {
		return xAutoClaimResult([]redis.XMessage{{ID: "3-1"}}, firstPendingID, nil, nil)
	}
	client.readFunc = func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		t.Error("XREADGROUP called after a successful XAUTOCLAIM")
		return xStreamResult(nil, redis.Nil)
	}
	c := newFakeConsumer(t, client, WithAutoClaimMinIdle(time.Second))

	msg, err := c.Receive(context.Background())
	if err != nil {
		t.Fatalf("Receive() error = %v", err)
	}
	if err := msg.Finish(ceprotocol.ResultNACK); err != nil {
		t.Fatalf("NACK Finish() error = %v", err)
	}
	client.mu.Lock()
	if client.ackCalls != 0 {
		t.Fatal("NACK unexpectedly called XACK")
	}
	client.mu.Unlock()
	ackCtx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := msg.(*Message).FinishWithContext(ackCtx, nil); !errors.Is(err, ackErr) {
		t.Fatalf("ACK Finish() error = %v", err)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if client.ackCalls != 1 || client.ackCtx != ackCtx || client.ackStream != "events" || client.ackGroup != "workers" || len(client.ackIDs) != 1 || client.ackIDs[0] != "3-1" {
		t.Errorf("XACK = calls %d, stream %q, group %q, IDs %v", client.ackCalls, client.ackStream, client.ackGroup, client.ackIDs)
	}
	if len(client.claimArgs) != 1 || client.claimArgs[0].MinIdle != time.Second || client.claimArgs[0].Start != firstPendingID || client.claimArgs[0].Count != 1 {
		t.Errorf("XAUTOCLAIM args = %+v", client.claimArgs)
	}
}

func TestClaimAdvancesCursorAndAlternatesNewEntries(t *testing.T) {
	client := &fakeConsumerClient{}
	client.claimFunc = func(_ context.Context, args *redis.XAutoClaimArgs) *redis.XAutoClaimWithDeletedCmd {
		switch args.Start {
		case firstPendingID:
			return xAutoClaimResult(nil, "3-0", []string{"1-0"}, nil)
		case "3-0":
			return xAutoClaimResult([]redis.XMessage{{ID: "4-0"}}, firstPendingID, nil, nil)
		default:
			t.Fatalf("unexpected cursor %s", args.Start)
			return nil
		}
	}
	reads := 0
	client.readFunc = func(_ context.Context, args *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		if args.Block != -1 {
			t.Fatalf("expected nonblocking read, got %v", args.Block)
		}
		reads++
		if reads == 1 {
			return xStreamResult(nil, redis.Nil)
		}
		return xStreamResult([]redis.XStream{{Messages: []redis.XMessage{{ID: "5-0"}}}}, nil)
	}
	var deleted []string
	c := newFakeConsumer(t, client, WithAutoClaimMinIdle(time.Second), WithDeletedPendingHandler(func(ids []string) {
		deleted = append(deleted, ids...)
	}))
	for _, expected := range []string{"4-0", "5-0"} {
		msg, err := c.ReceiveMessage(t.Context())
		if err != nil || msg.Msg.ID != expected {
			t.Fatalf("ReceiveMessage = %v, %v, want %s", msg, err, expected)
		}
	}
	if len(deleted) != 1 || deleted[0] != "1-0" {
		t.Fatalf("deleted IDs = %v", deleted)
	}
}

func TestConsumerRecreatesMissingGroup(t *testing.T) {
	client := &fakeConsumerClient{}
	reads := 0
	client.readFunc = func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		reads++
		if reads == 1 {
			return xStreamResult(nil, fakeRedisError("NOGROUP group missing"))
		}
		return xStreamResult([]redis.XStream{{Messages: []redis.XMessage{{ID: "1-0"}}}}, nil)
	}
	c := newFakeConsumer(t, client)
	if _, err := c.ReceiveMessage(t.Context()); err != nil {
		t.Fatal(err)
	}
	if client.groupCalls != 2 {
		t.Fatalf("group creation calls = %d", client.groupCalls)
	}
}

func TestConsumerReceiveContextCancel(t *testing.T) {
	started := make(chan struct{})
	client := &fakeConsumerClient{readFunc: func(ctx context.Context, _ *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		close(started)
		<-ctx.Done()
		return xStreamResult(nil, ctx.Err())
	}}
	c := newFakeConsumer(t, client)
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() {
		_, err := c.Receive(ctx)
		result <- err
	}()
	<-started
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Receive() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Receive did not stop after context cancellation")
	}
}

func TestConsumerCloseInterruptsReceive(t *testing.T) {
	closeErr := errors.New("close failed")
	started := make(chan struct{})
	client := &fakeConsumerClient{
		closeErr: closeErr,
		readFunc: func(ctx context.Context, _ *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
			close(started)
			<-ctx.Done()
			return xStreamResult(nil, ctx.Err())
		},
	}
	c := newFakeConsumer(t, client)
	c.ownsClient = true
	result := make(chan error, 1)
	go func() {
		_, err := c.Receive(context.Background())
		result <- err
	}()
	<-started
	if err := c.Close(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("Close() error = %v", err)
	}
	if err := c.Close(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("second Close() error = %v", err)
	}
	select {
	case err := <-result:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Receive() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Receive did not stop after Close")
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.closeCalls != 1 {
		t.Errorf("client Close calls = %d", client.closeCalls)
	}
}

func TestConsumerOpenInboundStopsOnClose(t *testing.T) {
	client := &fakeConsumerClient{}
	c := newFakeConsumer(t, client)
	if err := c.ensureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- c.OpenInbound(context.Background()) }()
	if err := c.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatalf("OpenInbound() error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("OpenInbound did not stop after Close")
	}
}

func TestConsumerConcurrentReceive(t *testing.T) {
	client := &fakeConsumerClient{readFunc: func(context.Context, *redis.XReadGroupArgs) *redis.XStreamSliceCmd {
		return xStreamResult([]redis.XStream{{Messages: []redis.XMessage{{ID: "1-1"}}}}, nil)
	}}
	c := newFakeConsumer(t, client)
	const receivers = 8
	var wg sync.WaitGroup
	errs := make(chan error, receivers)
	for i := 0; i < receivers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := c.Receive(context.Background())
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Errorf("Receive() error = %v", err)
		}
	}
	client.mu.Lock()
	defer client.mu.Unlock()
	if client.groupCalls != 1 || len(client.readArgs) != receivers {
		t.Errorf("group calls = %d, read calls = %d", client.groupCalls, len(client.readArgs))
	}
}

func TestConsumerOptionsValidation(t *testing.T) {
	for _, test := range []struct {
		name     string
		stream   string
		group    string
		consumer string
		opts     []ConsumerOption
	}{
		{name: "empty stream", group: "g", consumer: "c"},
		{name: "empty group", stream: "s", consumer: "c"},
		{name: "empty consumer", stream: "s", group: "g"},
		{name: "empty start ID", stream: "s", group: "g", consumer: "c", opts: []ConsumerOption{WithGroupStartID("")}},
		{name: "negative block", stream: "s", group: "g", consumer: "c", opts: []ConsumerOption{WithReadBlock(-1)}},
		{name: "invalid claim idle", stream: "s", group: "g", consumer: "c", opts: []ConsumerOption{WithAutoClaimMinIdle(0)}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
			defer client.Close()
			if _, err := NewConsumerFromClient(client, test.stream, test.group, test.consumer, test.opts...); err == nil {
				t.Fatal("expected an error")
			}
		})
	}
}
