package redis_streams

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/cloudevents/sdk-go/v2/binding"
	ceprotocol "github.com/cloudevents/sdk-go/v2/protocol"
	"github.com/redis/go-redis/v9"
)

type senderClient interface {
	XAdd(ctx context.Context, args *redis.XAddArgs) *redis.StringCmd
	Close() error
}

// Sender publishes CloudEvents to one Redis stream.
type Sender struct {
	Stream string

	client     senderClient
	xAddArgs   redis.XAddArgs
	ownsClient bool
	closeOnce  sync.Once
	closeErr   error
}

// NewSender creates a Sender and owns the underlying Redis client.
func NewSender(options *redis.Options, stream string, opts ...SenderOption) (*Sender, error) {
	if options == nil {
		return nil, errors.New("redis streams: redis options must not be nil")
	}
	clientOptions := *options
	clientOptions.ContextTimeoutEnabled = true
	client := redis.NewClient(&clientOptions)
	sender, err := NewSenderFromClient(client, stream, opts...)
	if err != nil {
		_ = client.Close()
		return nil, err
	}
	sender.ownsClient = true
	return sender, nil
}

// NewSenderFromClient creates a Sender using a caller-managed Redis client.
func NewSenderFromClient(client redis.UniversalClient, stream string, opts ...SenderOption) (*Sender, error) {
	if client == nil {
		return nil, errors.New("redis streams: redis client must not be nil")
	}
	if stream == "" {
		return nil, errors.New("redis streams: send stream must not be empty")
	}
	s := &Sender{Stream: stream, client: client}
	if err := s.applyOptions(opts...); err != nil {
		return nil, err
	}
	s.xAddArgs.Stream = stream
	s.xAddArgs.Values = nil
	if err := validateXAddArgs(s.xAddArgs); err != nil {
		return nil, err
	}
	return s, nil
}

func (s *Sender) Send(ctx context.Context, in binding.Message, transformers ...binding.Transformer) error {
	return s.SendWithFields(ctx, in, nil, transformers...)
}

// SendWithFields appends application-provided Redis fields to the encoded CloudEvent.
// The CloudEvents binding reserves content-type, data, and the ce_ namespace.
func (s *Sender) SendWithFields(ctx context.Context, in binding.Message, fields map[string]any, transformers ...binding.Transformer) (err error) {
	if in == nil {
		return errors.New("redis streams: input message must not be nil")
	}
	defer func() {
		if finishErr := in.Finish(err); finishErr != nil {
			finishErr = fmt.Errorf("redis streams: finish input message: %w", finishErr)
			if err == nil {
				err = finishErr
			} else {
				err = errors.Join(err, finishErr)
			}
		}
	}()

	args := s.xAddArgs
	args.Stream = s.Stream
	args.Values = nil
	if err = WriteXAddMessage(ctx, in, &args, transformers...); err != nil {
		return err
	}
	values := args.Values.(map[string]any)
	for name, value := range fields {
		lower := strings.ToLower(name)
		if lower == contentTypeField || lower == dataField || strings.HasPrefix(lower, prefix) {
			return fmt.Errorf("redis streams: field %q is reserved by the CloudEvents binding", name)
		}
		values[name] = value
	}
	id, err := s.client.XAdd(ctx, &args).Result()
	if err == nil && id == "" {
		return errors.New("redis streams: XADD returned no entry ID")
	}
	return err
}

// Close closes the Redis client only when this Sender created it.
func (s *Sender) Close(context.Context) error {
	s.closeOnce.Do(func() {
		if s.ownsClient {
			s.closeErr = s.client.Close()
		}
	})
	return s.closeErr
}

func (s *Sender) applyOptions(opts ...SenderOption) error {
	for _, opt := range opts {
		if opt != nil {
			if err := opt(s); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateXAddArgs(args redis.XAddArgs) error {
	if args.MaxLen < 0 {
		return errors.New("redis streams: XADD MaxLen must not be negative")
	}
	if args.MaxLen > 0 && args.MinID != "" {
		return errors.New("redis streams: XADD MaxLen and MinID are mutually exclusive")
	}
	if args.Limit != 0 && !args.Approx {
		return errors.New("redis streams: XADD Limit requires approximate trimming")
	}
	if args.Limit < redis.XTrimLimitDisabled {
		return fmt.Errorf("redis streams: XADD Limit must be >= %d", redis.XTrimLimitDisabled)
	}
	return nil
}

var _ ceprotocol.Sender = (*Sender)(nil)
var _ ceprotocol.Closer = (*Sender)(nil)
