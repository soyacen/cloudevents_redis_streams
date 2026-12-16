package redis_streams

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	cloudevents "github.com/cloudevents/sdk-go/v2"
	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/spec"
	"github.com/cloudevents/sdk-go/v2/event"
	"github.com/redis/go-redis/v9"
)

func newTestEvent(t *testing.T) event.Event {
	t.Helper()
	e := cloudevents.NewEvent()
	e.SetID("event-123")
	e.SetSource("/tests/redis-streams")
	e.SetType("com.example.redis")
	e.SetSubject("subject-1")
	e.SetTime(time.Date(2026, 12, 16, 10, 30, 0, 0, time.UTC))
	e.SetExtension("traceid", "trace-123")
	if err := e.SetData("application/octet-stream", []byte{0, 1, 2, 0xff, 'a'}); err != nil {
		t.Fatalf("SetData() error = %v", err)
	}
	return e
}

func assertTestEvent(t *testing.T, got event.Event) {
	t.Helper()
	if got.ID() != "event-123" {
		t.Errorf("ID = %q", got.ID())
	}
	if got.Source() != "/tests/redis-streams" {
		t.Errorf("Source = %q", got.Source())
	}
	if got.Type() != "com.example.redis" {
		t.Errorf("Type = %q", got.Type())
	}
	if got.Subject() != "subject-1" {
		t.Errorf("Subject = %q", got.Subject())
	}
	if got.DataContentType() != "application/octet-stream" {
		t.Errorf("DataContentType = %q", got.DataContentType())
	}
	if !bytes.Equal(got.Data(), []byte{0, 1, 2, 0xff, 'a'}) {
		t.Errorf("Data = %v", got.Data())
	}
	if fmt.Sprint(got.Extensions()["traceid"]) != "trace-123" {
		t.Errorf("traceid extension = %v", got.Extensions()["traceid"])
	}
}

func TestMessageRoundTrip(t *testing.T) {
	for _, test := range []struct {
		name     string
		force    func(context.Context) context.Context
		encoding binding.Encoding
	}{
		{name: "structured", force: binding.WithForceStructured, encoding: binding.EncodingStructured},
		{name: "binary", force: binding.WithForceBinary, encoding: binding.EncodingBinary},
	} {
		t.Run(test.name, func(t *testing.T) {
			e := newTestEvent(t)
			args := &redis.XAddArgs{}
			in := (*binding.EventMessage)(&e)
			if err := WriteXAddMessage(test.force(context.Background()), in, args); err != nil {
				t.Fatalf("WriteXAddMessage() error = %v", err)
			}
			values, ok := args.Values.(map[string]interface{})
			if !ok {
				t.Fatalf("Values type = %T", args.Values)
			}
			msg := NewMessage(redis.XMessage{ID: "1-1", Values: values}, nil, "events", "workers")
			if got := msg.ReadEncoding(); got != test.encoding {
				t.Fatalf("ReadEncoding() = %v, want %v", got, test.encoding)
			}
			for i := 0; i < 2; i++ {
				got, err := binding.ToEvent(context.Background(), msg)
				if err != nil {
					t.Fatalf("binding.ToEvent() error = %v", err)
				}
				assertTestEvent(t, *got)
			}

			if test.encoding == binding.EncodingStructured {
				if values[contentTypeField] != "application/cloudevents+json" {
					t.Errorf("content-type = %v", values[contentTypeField])
				}
				if _, ok := values[prefix+"id"]; ok {
					t.Errorf("structured message contains binary ce_id field")
				}
			} else {
				for _, name := range []string{prefix + "specversion", prefix + "id", prefix + "source", prefix + "type", prefix + "traceid", contentTypeField, dataField} {
					if _, ok := values[name]; !ok {
						t.Errorf("binary message missing field %q; fields = %v", name, reflect.ValueOf(values).MapKeys())
					}
				}
			}
		})
	}
}

func TestMessageMetadataReader(t *testing.T) {
	e := newTestEvent(t)
	args := &redis.XAddArgs{}
	in := (*binding.EventMessage)(&e)
	if err := WriteXAddMessage(binding.WithForceBinary(context.Background()), in, args); err != nil {
		t.Fatal(err)
	}
	msg := NewMessage(redis.XMessage{Values: args.Values.(map[string]interface{})}, nil, "events", "workers")

	attribute, value := msg.GetAttribute(spec.ID)
	if attribute == nil || attribute.Name() != "id" || value != e.ID() {
		t.Errorf("GetAttribute(ID) = (%v, %v)", attribute, value)
	}
	attribute, value = msg.GetAttribute(spec.DataContentType)
	if attribute == nil || value != e.DataContentType() {
		t.Errorf("GetAttribute(DataContentType) = (%v, %v)", attribute, value)
	}
	if got := msg.GetExtension("TRACEID"); got != "trace-123" {
		t.Errorf("GetExtension() = %v", got)
	}
	if got := msg.GetExtension("missing"); got != nil {
		t.Errorf("missing extension = %v", got)
	}
}

func TestWriteXAddMessageTransformer(t *testing.T) {
	e := newTestEvent(t)
	args := &redis.XAddArgs{}
	in := (*binding.EventMessage)(&e)
	transformer := binding.TransformerFunc(func(_ binding.MessageMetadataReader, writer binding.MessageMetadataWriter) error {
		return writer.SetExtension("transformed", "yes")
	})
	if err := WriteXAddMessage(binding.WithForceBinary(context.Background()), in, args, transformer); err != nil {
		t.Fatal(err)
	}
	values := args.Values.(map[string]interface{})
	if values[prefix+"transformed"] != "yes" {
		t.Errorf("transformed extension = %v", values[prefix+"transformed"])
	}
}

func TestMessageInvalidInput(t *testing.T) {
	t.Run("nil input message", func(t *testing.T) {
		if err := WriteXAddMessage(context.Background(), nil, &redis.XAddArgs{}); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("nil XAddArgs", func(t *testing.T) {
		e := newTestEvent(t)
		in := (*binding.EventMessage)(&e)
		if err := WriteXAddMessage(context.Background(), in, nil); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("unknown encoding", func(t *testing.T) {
		msg := NewMessage(redis.XMessage{Values: map[string]interface{}{dataField: "value"}}, nil, "events", "workers")
		if msg.ReadEncoding() != binding.EncodingUnknown {
			t.Fatalf("ReadEncoding() = %v", msg.ReadEncoding())
		}
		if _, err := binding.ToEvent(context.Background(), msg); err == nil {
			t.Fatal("expected an error")
		}
	})

	t.Run("invalid content type field", func(t *testing.T) {
		msg := NewMessage(redis.XMessage{Values: map[string]interface{}{contentTypeField: 42}}, nil, "events", "workers")
		if err := msg.ReadStructured(context.Background(), &xAddMessageWriter{}); err == nil || !strings.Contains(err.Error(), "unsupported value type") {
			t.Fatalf("ReadStructured() error = %v", err)
		}
	})

	t.Run("invalid binary attribute", func(t *testing.T) {
		msg := NewMessage(redis.XMessage{Values: map[string]interface{}{
			prefix + "specversion": "1.0",
			prefix + "id":          42,
		}}, nil, "events", "workers")
		if _, err := binding.ToEvent(context.Background(), msg); err == nil || !strings.Contains(err.Error(), "unsupported value type") {
			t.Fatalf("binding.ToEvent() error = %v", err)
		}
	})

	t.Run("structured data missing", func(t *testing.T) {
		msg := NewMessage(redis.XMessage{Values: map[string]interface{}{
			contentTypeField: "application/cloudevents+json",
		}}, nil, "events", "workers")
		if _, err := binding.ToEvent(context.Background(), msg); err == nil || !strings.Contains(err.Error(), dataField) {
			t.Fatalf("binding.ToEvent() error = %v", err)
		}
	})
}
