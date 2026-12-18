package redis_streams

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/cloudevents/sdk-go/v2/binding"
	ceprotocol "github.com/cloudevents/sdk-go/v2/protocol"
	"github.com/redis/go-redis/v9"
)

const (
	defaultReadBlock = time.Second
	firstPendingID   = "0-0"
)

type consumerClient interface {
	XGroupCreateMkStream(ctx context.Context, stream string, group string, start string) *redis.StatusCmd
	XReadGroup(ctx context.Context, args *redis.XReadGroupArgs) *redis.XStreamSliceCmd
	XAutoClaimWithDeleted(ctx context.Context, args *redis.XAutoClaimArgs) *redis.XAutoClaimWithDeletedCmd
	XAck(ctx context.Context, stream string, group string, ids ...string) *redis.IntCmd
	Close() error
}

// Consumer receives CloudEvents through a Redis consumer group.
type Consumer struct {
	Stream   string
	Group    string
	Consumer string

	client           consumerClient
	startID          string
	block            time.Duration
	autoClaimMinIdle time.Duration
	ownsClient       bool

	groupMu      sync.Mutex
	groupCreated bool
	claimMu      sync.Mutex
	claimCursor  string
	preferNew    bool
	onDeleted    func([]string)

	ctx       context.Context
	cancel    context.CancelFunc
	closeOnce sync.Once
	closeErr  error
}

// NewConsumer creates a Consumer and owns the underlying Redis client.
func NewConsumer(options *redis.Options, stream, group, consumer string, opts ...ConsumerOption) (*Consumer, error) {
	if options == nil {
		return nil, errors.New("redis streams: redis options must not be nil")
	}
	clientOptions := *options
	clientOptions.ContextTimeoutEnabled = true
	client := redis.NewClient(&clientOptions)
	c, err := NewConsumerFromClient(client, stream, group, consumer, opts...)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	c.ownsClient = true
	return c, nil
}

// NewConsumerFromClient creates a Consumer using a caller-managed Redis client.
func NewConsumerFromClient(client redis.UniversalClient, stream, group, consumer string, opts ...ConsumerOption) (*Consumer, error) {
	if client == nil {
		return nil, errors.New("redis streams: redis client must not be nil")
	}
	if stream == "" {
		return nil, errors.New("redis streams: receive stream must not be empty")
	}
	if group == "" {
		return nil, errors.New("redis streams: consumer group must not be empty")
	}
	if consumer == "" {
		return nil, errors.New("redis streams: consumer name must not be empty")
	}
	c := &Consumer{
		Stream:   stream,
		Group:    group,
		Consumer: consumer,
		client:   client,
		startID:  "0",
		block:    defaultReadBlock,
	}
	for _, opt := range opts {
		if opt != nil {
			if err := opt(c); err != nil {
				return nil, err
			}
		}
	}
	c.ctx, c.cancel = context.WithCancel(context.Background())
	return c, nil
}

// OpenInbound initializes the consumer group and blocks until ctx is canceled
// or the Consumer is closed.
func (c *Consumer) OpenInbound(ctx context.Context) error {
	ctx, stop := c.commandContext(ctx)
	defer stop()
	if err := c.ensureGroup(ctx); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	<-ctx.Done()
	return nil
}

// Receive blocks until one entry is received, ctx is canceled, or the Consumer
// is closed. It is safe to call Receive concurrently.
func (c *Consumer) Receive(ctx context.Context) (binding.Message, error) {
	message, err := c.ReceiveMessage(ctx)
	if err != nil {
		return nil, err
	}
	return message, nil
}

// ReceiveMessage returns the Redis entry and its CloudEvents binding together.
// It is safe to call concurrently and honors the same lifecycle as Receive.
func (c *Consumer) ReceiveMessage(ctx context.Context) (*Message, error) {
	ctx, stop := c.commandContext(ctx)
	defer stop()

	for {
		if ctx.Err() != nil {
			return nil, io.EOF
		}
		if err := c.ensureGroup(ctx); err != nil {
			if ctx.Err() != nil {
				return nil, io.EOF
			}
			return nil, err
		}

		block := c.readBlock()
		if c.autoClaimMinIdle > 0 {
			messages, deleted, scanMore, err := c.claim(ctx)
			if len(deleted) > 0 && c.onDeleted != nil {
				c.onDeleted(deleted)
			}
			if err != nil {
				if ctx.Err() != nil {
					return nil, io.EOF
				}
				if c.missingGroup(err) {
					continue
				}
				return nil, err
			}
			if len(messages) > 0 {
				return newMessage(messages[0], c.client, c.Stream, c.Group), nil
			}
			if scanMore {
				block = -1
			}
		}

		streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.Group,
			Consumer: c.Consumer,
			Streams:  []string{c.Stream, ">"},
			Count:    1,
			Block:    block,
		}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, io.EOF
			}
			if c.missingGroup(err) {
				continue
			}
			return nil, err
		}
		for _, stream := range streams {
			if len(stream.Messages) > 0 {
				return newMessage(stream.Messages[0], c.client, c.Stream, c.Group), nil
			}
		}
	}
}

// claim serializes cursor advancement across concurrent receivers. After a
// successful claim, give new entries a nonblocking read before claiming again.
func (c *Consumer) claim(ctx context.Context) ([]redis.XMessage, []string, bool, error) {
	c.claimMu.Lock()
	defer c.claimMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, nil, false, err
	}
	if c.preferNew {
		c.preferNew = false
		return nil, nil, true, nil
	}
	if c.claimCursor == "" {
		c.claimCursor = firstPendingID
	}
	messages, next, deleted, err := c.client.XAutoClaimWithDeleted(ctx, &redis.XAutoClaimArgs{
		Stream: c.Stream, Group: c.Group, Consumer: c.Consumer,
		MinIdle: c.autoClaimMinIdle, Start: c.claimCursor, Count: 1,
	}).Result()
	if errors.Is(err, redis.Nil) {
		c.claimCursor = firstPendingID
		return nil, nil, false, nil
	}
	if err != nil {
		return nil, nil, false, err
	}
	c.claimCursor = next
	c.preferNew = len(messages) > 0
	return messages, deleted, next != firstPendingID, nil
}

func (c *Consumer) readBlock() time.Duration {
	block := c.block
	if block == 0 {
		block = defaultReadBlock
	}
	if c.autoClaimMinIdle > 0 {
		block = min(block, c.autoClaimMinIdle)
	}
	return max(block, time.Millisecond)
}

func (c *Consumer) missingGroup(err error) bool {
	if !redis.HasErrorPrefix(err, "NOGROUP") {
		return false
	}
	c.groupMu.Lock()
	c.groupCreated = false
	c.groupMu.Unlock()
	c.claimMu.Lock()
	c.claimCursor = firstPendingID
	c.preferNew = false
	c.claimMu.Unlock()
	return true
}

func (c *Consumer) ensureGroup(ctx context.Context) error {
	c.groupMu.Lock()
	defer c.groupMu.Unlock()
	if c.groupCreated {
		return nil
	}
	err := c.client.XGroupCreateMkStream(ctx, c.Stream, c.Group, c.startID).Err()
	if err != nil && !redis.HasErrorPrefix(err, "BUSYGROUP") {
		return err
	}
	c.groupCreated = true
	return nil
}

func (c *Consumer) commandContext(ctx context.Context) (context.Context, func()) {
	commandCtx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.ctx, cancel)
	return commandCtx, func() {
		stop()
		cancel()
	}
}

// Close interrupts blocked receives. It closes the Redis client only when this
// Consumer created it.
func (c *Consumer) Close(context.Context) error {
	c.closeOnce.Do(func() {
		c.cancel()
		if c.ownsClient {
			c.closeErr = c.client.Close()
		}
	})
	return c.closeErr
}

var _ ceprotocol.Opener = (*Consumer)(nil)
var _ ceprotocol.Receiver = (*Consumer)(nil)
var _ ceprotocol.Closer = (*Consumer)(nil)
