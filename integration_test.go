package redis_streams

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/event"
	ceprotocol "github.com/cloudevents/sdk-go/v2/protocol"
	"github.com/redis/go-redis/v9"
)

func integrationRedisClient(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR is not set; skipping Redis integration test")
	}
	client := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		t.Fatalf("Redis Ping() error = %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })
	return client
}

func integrationNames(t *testing.T) (stream, group, consumer string) {
	t.Helper()
	name := strings.NewReplacer("/", "_", " ", "_").Replace(t.Name())
	stream = fmt.Sprintf("cloudevents:test:%d:%s", time.Now().UnixNano(), name)
	return stream, stream + ":group", stream + ":consumer"
}

func cleanupStream(t *testing.T, client *redis.Client, stream string) {
	t.Helper()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := client.Del(ctx, stream).Err(); err != nil {
			t.Errorf("delete test stream: %v", err)
		}
	})
}

func waitForPending(t *testing.T, client *redis.Client, stream, group string, want int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	var last int64 = -1
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		pending, err := client.XPending(ctx, stream, group).Result()
		cancel()
		if err == nil {
			last = pending.Count
			if last == want {
				return
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("pending entries = %d, want %d", last, want)
}

func TestIntegrationCloudEventsClientRoundTrip(t *testing.T) {
	client := integrationRedisClient(t)
	for _, test := range []struct {
		name  string
		force func(context.Context) context.Context
	}{
		{name: "structured", force: binding.WithForceStructured},
		{name: "binary", force: binding.WithForceBinary},
	} {
		t.Run(test.name, func(t *testing.T) {
			stream, group, consumer := integrationNames(t)
			cleanupStream(t, client, stream)
			p, err := NewProtocolFromClient(client, stream, stream, group, consumer,
				WithConsumerOptions(WithReadBlock(20*time.Millisecond)))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = p.Close(context.Background()) })
			ceClient, err := cloudevents.NewClient(p)
			if err != nil {
				t.Fatal(err)
			}

			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			received := make(chan struct {
				id   string
				data []byte
			}, 1)
			receiverErr := make(chan error, 1)
			go func() {
				receiverErr <- ceClient.StartReceiver(ctx, func(_ context.Context, e event.Event) error {
					received <- struct {
						id   string
						data []byte
					}{id: e.ID(), data: append([]byte(nil), e.Data()...)}
					cancel()
					return nil
				})
			}()

			e := newTestEvent(t)
			if result := ceClient.Send(test.force(context.Background()), e); result != nil {
				t.Fatalf("CloudEvents Send() result = %v", result)
			}
			select {
			case got := <-received:
				if got.id != e.ID() || string(got.data) != string(e.Data()) {
					t.Errorf("received event = ID %q, data %v", got.id, got.data)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("timed out waiting for CloudEvents callback")
			}
			select {
			case err := <-receiverErr:
				if err != nil {
					t.Fatalf("StartReceiver() error = %v", err)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("StartReceiver did not stop")
			}
			waitForPending(t, client, stream, group, 0)

			entries, err := client.XRange(context.Background(), stream, "-", "+").Result()
			if err != nil || len(entries) != 1 {
				t.Fatalf("XRange() = (%v, %v)", entries, err)
			}
			if test.name == "structured" {
				if entries[0].Values[contentTypeField] != "application/cloudevents+json" {
					t.Errorf("stored content-type = %v", entries[0].Values[contentTypeField])
				}
			} else if entries[0].Values[prefix+"id"] != e.ID() {
				t.Errorf("stored ce_id = %v", entries[0].Values[prefix+"id"])
			}

			if err := p.Close(context.Background()); err != nil {
				t.Fatal(err)
			}
			if err := client.Ping(context.Background()).Err(); err != nil {
				t.Fatalf("external Redis client was closed: %v", err)
			}
		})
	}
}

func TestIntegrationNackAndAutoClaim(t *testing.T) {
	client := integrationRedisClient(t)
	stream, group, consumer := integrationNames(t)
	cleanupStream(t, client, stream)
	p, err := NewProtocolFromClient(client, stream, stream, group, consumer,
		WithConsumerOptions(WithReadBlock(20*time.Millisecond), WithAutoClaimMinIdle(20*time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })
	ceClient, err := cloudevents.NewClient(p)
	if err != nil {
		t.Fatal(err)
	}
	e := newTestEvent(t)
	if result := ceClient.Send(binding.WithForceBinary(context.Background()), e); result != nil {
		t.Fatalf("CloudEvents Send() result = %v", result)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	first, err := p.Receive(ctx)
	if err != nil {
		t.Fatalf("first Receive() error = %v", err)
	}
	firstID := first.(*Message).Msg.ID
	if err := first.Finish(ceprotocol.ResultNACK); err != nil {
		t.Fatalf("NACK Finish() error = %v", err)
	}
	waitForPending(t, client, stream, group, 1)
	time.Sleep(40 * time.Millisecond)

	second, err := p.Receive(ctx)
	if err != nil {
		t.Fatalf("second Receive() error = %v", err)
	}
	if secondID := second.(*Message).Msg.ID; secondID != firstID {
		t.Fatalf("claimed entry ID = %q, want %q", secondID, firstID)
	}
	got, err := binding.ToEvent(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	assertTestEvent(t, *got)
	if err := second.Finish(nil); err != nil {
		t.Fatalf("ACK Finish() error = %v", err)
	}
	waitForPending(t, client, stream, group, 0)
}

func TestIntegrationConcurrentReceive(t *testing.T) {
	client := integrationRedisClient(t)
	stream, group, consumer := integrationNames(t)
	cleanupStream(t, client, stream)
	p, err := NewProtocolFromClient(client, stream, stream, group, consumer,
		WithConsumerOptions(WithReadBlock(20*time.Millisecond)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = p.Close(context.Background()) })
	ceClient, err := cloudevents.NewClient(p)
	if err != nil {
		t.Fatal(err)
	}

	const count = 8
	for i := 0; i < count; i++ {
		e := newTestEvent(t)
		e.SetID(fmt.Sprintf("event-%d", i))
		if result := ceClient.Send(context.Background(), e); result != nil {
			t.Fatalf("CloudEvents Send() result = %v", result)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	type result struct {
		id  string
		err error
	}
	results := make(chan result, count)
	for i := 0; i < count; i++ {
		go func() {
			msg, err := p.Receive(ctx)
			if err != nil {
				results <- result{err: err}
				return
			}
			e, err := binding.ToEvent(ctx, msg)
			if err == nil {
				err = msg.Finish(nil)
			}
			if err != nil {
				results <- result{err: err}
				return
			}
			results <- result{id: e.ID()}
		}()
	}

	ids := make(map[string]struct{}, count)
	for i := 0; i < count; i++ {
		select {
		case result := <-results:
			if result.err != nil {
				t.Fatalf("concurrent Receive() error = %v", result.err)
			}
			if _, exists := ids[result.id]; exists {
				t.Fatalf("duplicate event ID %q", result.id)
			}
			ids[result.id] = struct{}{}
		case <-ctx.Done():
			t.Fatal("timed out waiting for concurrent receivers")
		}
	}
	waitForPending(t, client, stream, group, 0)
}

func TestIntegrationClaimCursor(t *testing.T) {
	client := integrationRedisClient(t)
	stream, group, _ := integrationNames(t)
	cleanupStream(t, client, stream)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	sender, err := NewSenderFromClient(client, stream)
	if err != nil {
		t.Fatal(err)
	}
	e := newTestEvent(t)
	const count = 12
	for i := range count {
		e.SetID(fmt.Sprintf("event-%d", i))
		if err := sender.SendWithFields(ctx, binding.ToMessage(&e), map[string]any{"opaque": []byte{0, 255}}); err != nil {
			t.Fatal(err)
		}
	}
	if err := client.XGroupCreateMkStream(ctx, stream, group, "0").Err(); err != nil {
		t.Fatal(err)
	}
	entries, err := client.XReadGroup(ctx, &redis.XReadGroupArgs{
		Group: group, Consumer: "abandoned", Streams: []string{stream, ">"}, Count: count, Block: -1,
	}).Result()
	if err != nil || len(entries) != 1 || len(entries[0].Messages) != count {
		t.Fatalf("XREADGROUP = %v, %v", entries, err)
	}
	want := make(map[string]bool)
	for _, entry := range entries[0].Messages[count-2:] {
		want[entry.ID] = true
		if err := client.Do(ctx, "XCLAIM", stream, group, "abandoned", 0, entry.ID, "IDLE", 120000, "JUSTID").Err(); err != nil {
			t.Fatal(err)
		}
	}
	consumer, err := NewConsumerFromClient(client, stream, group, "live", WithAutoClaimMinIdle(time.Minute), WithReadBlock(20*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer consumer.Close(ctx)
	type result struct {
		msg *Message
		err error
	}
	results := make(chan result, 2)
	for range 2 {
		go func() {
			msg, err := consumer.ReceiveMessage(ctx)
			results <- result{msg, err}
		}()
	}
	for range 2 {
		got := <-results
		if got.err != nil || !want[got.msg.Msg.ID] {
			t.Fatalf("ReceiveMessage = %v, %v", got.msg, got.err)
		}
		delete(want, got.msg.Msg.ID)
		if got.msg.Msg.Values["opaque"] != string([]byte{0, 255}) {
			t.Fatalf("metadata = %v", got.msg.Msg.Values)
		}
		canceled, stop := context.WithCancel(ctx)
		stop()
		if err := got.msg.FinishWithContext(canceled, nil); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled finish = %v", err)
		}
		if err := got.msg.FinishWithContext(ctx, nil); err != nil {
			t.Fatal(err)
		}
	}
	waitForPending(t, client, stream, group, count-2)
}

func TestIntegrationCloseAndClientOwnership(t *testing.T) {
	client := integrationRedisClient(t)
	stream, group, consumer := integrationNames(t)
	cleanupStream(t, client, stream)
	p, err := NewProtocolFromClient(client, stream, stream, group, consumer,
		WithConsumerOptions(WithReadBlock(0)))
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Consumer.ensureGroup(context.Background()); err != nil {
		t.Fatal(err)
	}
	receiveErr := make(chan error, 1)
	go func() {
		_, err := p.Receive(context.Background())
		receiveErr <- err
	}()
	if err := p.Close(context.Background()); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-receiveErr:
		if !errors.Is(err, io.EOF) {
			t.Fatalf("Receive() error = %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not interrupt XREADGROUP")
	}
	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("external Redis client was closed: %v", err)
	}

	owned, err := NewProtocol(&redis.Options{Addr: os.Getenv("REDIS_ADDR")}, stream, stream, group, consumer)
	if err != nil {
		t.Fatal(err)
	}
	if err := owned.Close(context.Background()); err != nil {
		t.Fatalf("owned Close() error = %v", err)
	}
	if err := owned.Close(context.Background()); err != nil {
		t.Fatalf("second owned Close() error = %v", err)
	}
	if err := owned.client.Ping(context.Background()).Err(); err == nil {
		t.Fatal("owned Redis client is still open")
	}
}
