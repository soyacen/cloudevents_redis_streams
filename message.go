package redis_streams

import (
	"bytes"
	"context"
	"fmt"
	"strings"

	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/binding/spec"
	ceprotocol "github.com/cloudevents/sdk-go/v2/protocol"
	"github.com/redis/go-redis/v9"
)

const (
	prefix           = "ce_"
	contentTypeField = "content-type"
	dataField        = "data"
)

var specs = spec.WithPrefix(prefix)

type ackClient interface {
	XAck(ctx context.Context, stream string, group string, ids ...string) *redis.IntCmd
}

// Message wraps a Redis Streams entry as a CloudEvents binding message.
// It can be read multiple times safely.
type Message struct {
	Msg    redis.XMessage
	Stream string
	Group  string

	client  ackClient
	format  format.Format
	version spec.Version
	initErr error
}

// NewMessage wraps msg. ACKs are sent to stream and group through client.
// A nil client disables acknowledgement, which is useful for read-only use.
func NewMessage(msg redis.XMessage, client redis.UniversalClient, stream, group string) *Message {
	return newMessage(msg, client, stream, group)
}

func newMessage(msg redis.XMessage, client ackClient, stream, group string) *Message {
	m := &Message{Msg: msg, Stream: stream, Group: group, client: client}

	contentType, err := redisFieldString(msg.Values, contentTypeField)
	if err != nil {
		m.initErr = err
		return m
	}
	if f := format.Lookup(contentType); f != nil {
		m.format = f
		return m
	}

	specVersion, err := redisFieldString(msg.Values, specs.PrefixedSpecVersionName())
	if err != nil {
		m.initErr = err
		return m
	}
	m.version = specs.Version(specVersion)
	return m
}

func (m *Message) ReadEncoding() binding.Encoding {
	if m.initErr != nil {
		return binding.EncodingUnknown
	}
	if m.version != nil {
		return binding.EncodingBinary
	}
	if m.format != nil {
		return binding.EncodingStructured
	}
	return binding.EncodingUnknown
}

func (m *Message) ReadStructured(ctx context.Context, encoder binding.StructuredWriter) error {
	if m.initErr != nil {
		return m.initErr
	}
	if m.format == nil {
		return binding.ErrNotStructured
	}
	data, ok, err := redisFieldBytes(m.Msg.Values, dataField)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("redis streams: structured message is missing field %q", dataField)
	}
	return encoder.SetStructuredEvent(ctx, m.format, bytes.NewReader(data))
}

func (m *Message) ReadBinary(ctx context.Context, encoder binding.BinaryWriter) error {
	if m.initErr != nil {
		return m.initErr
	}
	if m.version == nil {
		return binding.ErrNotBinary
	}

	for name, raw := range m.Msg.Values {
		lowerName := strings.ToLower(name)
		if !strings.HasPrefix(lowerName, prefix) && lowerName != contentTypeField {
			continue
		}
		value, err := redisValueString(name, raw)
		if err != nil {
			return err
		}

		if strings.HasPrefix(lowerName, prefix) {
			if attribute := m.version.Attribute(lowerName); attribute != nil {
				err = encoder.SetAttribute(attribute, value)
			} else {
				err = encoder.SetExtension(strings.TrimPrefix(lowerName, prefix), value)
			}
		} else {
			err = encoder.SetAttribute(m.version.AttributeFromKind(spec.DataContentType), value)
		}
		if err != nil {
			return err
		}
	}

	data, ok, err := redisFieldBytes(m.Msg.Values, dataField)
	if err != nil {
		return err
	}
	if ok {
		return encoder.SetData(bytes.NewReader(data))
	}
	return nil
}

func (m *Message) GetAttribute(kind spec.Kind) (spec.Attribute, interface{}) {
	if m.version == nil {
		return nil, nil
	}
	attribute := m.version.AttributeFromKind(kind)
	if attribute == nil {
		return nil, nil
	}
	name := attribute.PrefixedName()
	if kind == spec.DataContentType {
		name = contentTypeField
	}
	value, ok, err := redisFieldBytes(m.Msg.Values, name)
	if err != nil || !ok {
		return attribute, nil
	}
	return attribute, string(value)
}

func (m *Message) GetExtension(name string) interface{} {
	value, ok, err := redisFieldBytes(m.Msg.Values, prefix+strings.ToLower(name))
	if err != nil || !ok {
		return nil
	}
	return string(value)
}

// Finish acknowledges successfully handled entries. Failed entries remain in
// the consumer group's pending entries list for later recovery.
func (m *Message) Finish(err error) error {
	return m.FinishWithContext(context.Background(), err)
}

// FinishWithContext settles the entry with the supplied command context.
// A non-ACK result leaves the entry pending.
func (m *Message) FinishWithContext(ctx context.Context, err error) error {
	if m.client == nil || !ceprotocol.IsACK(err) {
		return nil
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	return m.client.XAck(ctx, m.Stream, m.Group, m.Msg.ID).Err()
}

func redisFieldString(values map[string]interface{}, name string) (string, error) {
	value, ok, err := redisFieldBytes(values, name)
	if err != nil || !ok {
		return "", err
	}
	return string(value), nil
}

func redisFieldBytes(values map[string]interface{}, name string) ([]byte, bool, error) {
	value, ok := values[name]
	if !ok {
		return nil, false, nil
	}
	data, err := redisValueBytes(name, value)
	return data, true, err
}

func redisValueString(name string, value interface{}) (string, error) {
	data, err := redisValueBytes(name, value)
	return string(data), err
}

func redisValueBytes(name string, value interface{}) ([]byte, error) {
	switch value := value.(type) {
	case string:
		return []byte(value), nil
	case []byte:
		return value, nil
	default:
		return nil, fmt.Errorf("redis streams: field %q has unsupported value type %T", name, value)
	}
}

var _ binding.Message = (*Message)(nil)
var _ binding.MessageMetadataReader = (*Message)(nil)
