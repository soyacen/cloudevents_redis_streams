package redis_streams

import (
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// ProtocolOption configures a Protocol.
type ProtocolOption func(*Protocol) error

// WithSenderOptions applies options to the Protocol's Sender.
func WithSenderOptions(opts ...SenderOption) ProtocolOption {
	return func(p *Protocol) error {
		p.senderOptions = opts
		return nil
	}
}

// WithConsumerOptions applies options to the Protocol's Consumer.
func WithConsumerOptions(opts ...ConsumerOption) ProtocolOption {
	return func(p *Protocol) error {
		p.consumerOptions = opts
		return nil
	}
}

// SenderOption configures a Sender.
type SenderOption func(*Sender) error

// WithXAddArgs configures the XADD arguments used for every send. Stream and
// Values are always supplied by the protocol implementation.
func WithXAddArgs(args redis.XAddArgs) SenderOption {
	return func(s *Sender) error {
		s.xAddArgs = args
		return nil
	}
}

// ConsumerOption configures a Consumer.
type ConsumerOption func(*Consumer) error

// WithGroupStartID sets the initial consumer-group ID. The default is "0".
func WithGroupStartID(id string) ConsumerOption {
	return func(c *Consumer) error {
		if id == "" {
			return errors.New("redis streams: consumer group start ID must not be empty")
		}
		c.startID = id
		return nil
	}
}

// WithReadBlock sets the maximum XREADGROUP block duration. Zero uses repeated
// one-second reads so cancellation and recovery remain observable.
// The default is one second.
func WithReadBlock(block time.Duration) ConsumerOption {
	return func(c *Consumer) error {
		if block < 0 {
			return errors.New("redis streams: read block duration must not be negative")
		}
		c.block = block
		return nil
	}
}

// WithAutoClaimMinIdle enables XAUTOCLAIM for entries idle for at least minIdle.
// Automatic claiming is disabled by default.
func WithAutoClaimMinIdle(minIdle time.Duration) ConsumerOption {
	return func(c *Consumer) error {
		if minIdle < time.Millisecond {
			return errors.New("redis streams: auto-claim minimum idle time must be at least one millisecond")
		}
		c.autoClaimMinIdle = minIdle
		return nil
	}
}

// WithDeletedPendingHandler observes IDs of deleted pending entries reported
// by Redis 7 or later. Concurrent receives may invoke handler concurrently.
func WithDeletedPendingHandler(handler func([]string)) ConsumerOption {
	return func(c *Consumer) error {
		c.onDeleted = handler
		return nil
	}
}
