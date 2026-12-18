package redis_streams

import (
	"context"
	"errors"
	"sync"

	"github.com/cloudevents/sdk-go/v2/binding"
	ceprotocol "github.com/cloudevents/sdk-go/v2/protocol"
	"github.com/redis/go-redis/v9"
)

// Protocol acts as both a Redis Streams sender and consumer-group receiver.
type Protocol struct {
	Sender   *Sender
	Consumer *Consumer

	client          redis.UniversalClient
	ownsClient      bool
	senderOptions   []SenderOption
	consumerOptions []ConsumerOption
	closeOnce       sync.Once
	closeErr        error
}

// NewProtocol creates a Protocol and owns the underlying Redis client.
func NewProtocol(options *redis.Options, sendStream, receiveStream, group, consumer string, opts ...ProtocolOption) (*Protocol, error) {
	if options == nil {
		return nil, errors.New("redis streams: redis options must not be nil")
	}
	clientOptions := *options
	clientOptions.ContextTimeoutEnabled = true
	client := redis.NewClient(&clientOptions)
	p, err := NewProtocolFromClient(client, sendStream, receiveStream, group, consumer, opts...)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	p.client = client
	p.ownsClient = true
	return p, nil
}

// NewProtocolFromClient creates a Protocol using a caller-managed Redis client.
func NewProtocolFromClient(client redis.UniversalClient, sendStream, receiveStream, group, consumer string, opts ...ProtocolOption) (*Protocol, error) {
	p := &Protocol{}
	for _, opt := range opts {
		if opt != nil {
			if err := opt(p); err != nil {
				return nil, err
			}
		}
	}

	var err error
	p.Sender, err = NewSenderFromClient(client, sendStream, p.senderOptions...)
	if err != nil {
		return nil, err
	}
	p.Consumer, err = NewConsumerFromClient(client, receiveStream, group, consumer, p.consumerOptions...)
	if err != nil {
		return nil, err
	}
	return p, nil
}

func (p *Protocol) Send(ctx context.Context, in binding.Message, transformers ...binding.Transformer) error {
	return p.Sender.Send(ctx, in, transformers...)
}

func (p *Protocol) SendWithFields(ctx context.Context, in binding.Message, fields map[string]any, transformers ...binding.Transformer) error {
	return p.Sender.SendWithFields(ctx, in, fields, transformers...)
}

func (p *Protocol) OpenInbound(ctx context.Context) error {
	return p.Consumer.OpenInbound(ctx)
}

func (p *Protocol) Receive(ctx context.Context) (binding.Message, error) {
	return p.Consumer.Receive(ctx)
}

func (p *Protocol) ReceiveMessage(ctx context.Context) (*Message, error) {
	return p.Consumer.ReceiveMessage(ctx)
}

// Close stops receiving and closes the shared Redis client once when owned.
func (p *Protocol) Close(ctx context.Context) error {
	p.closeOnce.Do(func() {
		p.closeErr = errors.Join(
			p.Consumer.Close(ctx),
			p.Sender.Close(ctx),
		)
		if p.ownsClient {
			p.closeErr = errors.Join(p.closeErr, p.client.Close())
		}
	})
	return p.closeErr
}

var _ ceprotocol.Sender = (*Protocol)(nil)
var _ ceprotocol.Receiver = (*Protocol)(nil)
var _ ceprotocol.Opener = (*Protocol)(nil)
var _ ceprotocol.Closer = (*Protocol)(nil)
