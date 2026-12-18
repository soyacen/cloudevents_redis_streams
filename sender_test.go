package redis_streams

import (
	"bytes"
	"context"
	"errors"
	"testing"

	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/spec"
	"github.com/redis/go-redis/v9"
)

func TestSenderSendWithFields(t *testing.T) {
	client := &fakeSenderClient{}
	sender := &Sender{Stream: "events", client: client}
	e := newTestEvent(t)
	fields := map[string]any{"label": "custom", "opaque": []byte{0, 255}}
	for _, force := range []func(context.Context) context.Context{binding.WithForceStructured, binding.WithForceBinary} {
		if err := sender.SendWithFields(force(t.Context()), binding.ToMessage(&e), fields); err != nil {
			t.Fatal(err)
		}
		values := client.args.Values.(map[string]any)
		if values["label"] != "custom" || !bytes.Equal(values["opaque"].([]byte), []byte{0, 255}) || len(fields) != 2 {
			t.Fatalf("XADD Values = %v, fields = %v", values, fields)
		}
	}
	for _, field := range []string{"content-type", "DATA", "CE_id", "ce_custom"} {
		client.args = nil
		in := &finishMessage{Message: binding.ToMessage(&e)}
		if err := sender.SendWithFields(t.Context(), in, map[string]any{field: "collision"}); err == nil || client.args != nil || !in.finished || in.finishInput == nil {
			t.Fatalf("reserved field %q accepted: %v", field, err)
		}
	}
}

type fakeSenderClient struct {
	args       *redis.XAddArgs
	err        error
	closeErr   error
	closeCalls int
}

func (f *fakeSenderClient) XAdd(_ context.Context, args *redis.XAddArgs) *redis.StringCmd {
	copy := *args
	f.args = &copy
	return redis.NewStringResult("1-1", f.err)
}

func (f *fakeSenderClient) Close() error {
	f.closeCalls++
	return f.closeErr
}

type finishMessage struct {
	binding.Message
	finished    bool
	finishInput error
	finishErr   error
}

func (m *finishMessage) Finish(err error) error {
	m.finished = true
	m.finishInput = err
	return m.finishErr
}

func (m *finishMessage) GetWrappedMessage() binding.Message {
	return m.Message
}

func (m *finishMessage) GetAttribute(kind spec.Kind) (spec.Attribute, interface{}) {
	return m.Message.(binding.MessageMetadataReader).GetAttribute(kind)
}

func (m *finishMessage) GetExtension(name string) interface{} {
	return m.Message.(binding.MessageMetadataReader).GetExtension(name)
}

func TestSenderSend(t *testing.T) {
	client := &fakeSenderClient{}
	sender := &Sender{
		Stream: "events",
		client: client,
		xAddArgs: redis.XAddArgs{
			Stream: "overridden",
			Values: "overridden",
			ID:     "*",
			MaxLen: 100,
			Approx: true,
			Limit:  10,
		},
	}
	e := newTestEvent(t)
	in := &finishMessage{Message: (*binding.EventMessage)(&e)}
	if err := sender.Send(binding.WithForceBinary(context.Background()), in); err != nil {
		t.Fatalf("Send() error = %v", err)
	}
	if client.args == nil {
		t.Fatal("XADD was not called")
	}
	if client.args.Stream != "events" || client.args.MaxLen != 100 || !client.args.Approx || client.args.Limit != 10 {
		t.Errorf("XADD args = %+v", client.args)
	}
	values, ok := client.args.Values.(map[string]interface{})
	if !ok || values[prefix+"id"] != e.ID() {
		t.Errorf("XADD Values = %#v", client.args.Values)
	}
	if !in.finished || in.finishInput != nil {
		t.Errorf("Finish called = %v, input = %v", in.finished, in.finishInput)
	}
}

func TestSenderSendJoinsErrors(t *testing.T) {
	xAddErr := errors.New("XADD failed")
	finishErr := errors.New("finish failed")
	client := &fakeSenderClient{err: xAddErr}
	sender := &Sender{Stream: "events", client: client}
	e := newTestEvent(t)
	in := &finishMessage{Message: (*binding.EventMessage)(&e), finishErr: finishErr}

	err := sender.Send(context.Background(), in)
	if !errors.Is(err, xAddErr) || !errors.Is(err, finishErr) {
		t.Fatalf("Send() error = %v", err)
	}
	if !errors.Is(in.finishInput, xAddErr) {
		t.Errorf("Finish() input = %v", in.finishInput)
	}
}

func TestSenderClose(t *testing.T) {
	closeErr := errors.New("close failed")
	client := &fakeSenderClient{closeErr: closeErr}
	sender := &Sender{client: client, ownsClient: true}
	if err := sender.Close(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("Close() error = %v", err)
	}
	if err := sender.Close(context.Background()); !errors.Is(err, closeErr) {
		t.Fatalf("second Close() error = %v", err)
	}
	if client.closeCalls != 1 {
		t.Errorf("client Close calls = %d", client.closeCalls)
	}

	external := &fakeSenderClient{}
	sender = &Sender{client: external}
	if err := sender.Close(context.Background()); err != nil || external.closeCalls != 0 {
		t.Errorf("external Close() error = %v, calls = %d", err, external.closeCalls)
	}
}

func TestSenderOptionsValidation(t *testing.T) {
	for _, test := range []struct {
		name string
		args redis.XAddArgs
	}{
		{name: "negative max len", args: redis.XAddArgs{MaxLen: -1}},
		{name: "trimming conflict", args: redis.XAddArgs{MaxLen: 1, MinID: "0"}},
		{name: "limit without approximation", args: redis.XAddArgs{MaxLen: 1, Limit: 1}},
		{name: "invalid limit", args: redis.XAddArgs{MaxLen: 1, Approx: true, Limit: -2}},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
			defer client.Close()
			if _, err := NewSenderFromClient(client, "events", WithXAddArgs(test.args)); err == nil {
				t.Fatal("expected an error")
			}
		})
	}

	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:0"})
	defer client.Close()
	if _, err := NewSenderFromClient(client, "", nil); err == nil {
		t.Fatal("expected an empty stream error")
	}
}
