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

const defaultReadBlock = 5 * time.Second

type consumerClient interface {
	XGroupCreateMkStream(ctx context.Context, stream string, group string, start string) *redis.StatusCmd
	XReadGroup(ctx context.Context, args *redis.XReadGroupArgs) *redis.XStreamSliceCmd
	XAutoClaim(ctx context.Context, args *redis.XAutoClaimArgs) *redis.XAutoClaimCmd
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
	client := redis.NewClient(options)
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

		if c.autoClaimMinIdle > 0 {
			messages, _, err := c.client.XAutoClaim(ctx, &redis.XAutoClaimArgs{
				Stream:   c.Stream,
				Group:    c.Group,
				Consumer: c.Consumer,
				MinIdle:  c.autoClaimMinIdle,
				Start:    "0",
				Count:    1,
			}).Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				if ctx.Err() != nil {
					return nil, io.EOF
				}
				return nil, err
			}
			if len(messages) > 0 {
				return newMessage(messages[0], c.client, c.Stream, c.Group), nil
			}
		}

		streams, err := c.client.XReadGroup(ctx, &redis.XReadGroupArgs{
			Group:    c.Group,
			Consumer: c.Consumer,
			Streams:  []string{c.Stream, ">"},
			Count:    1,
			Block:    c.block,
		}).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return nil, io.EOF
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
