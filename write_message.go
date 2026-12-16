package redis_streams

import (
	"context"
	"errors"
	"io"
	"strings"

	"github.com/cloudevents/sdk-go/v2/binding"
	"github.com/cloudevents/sdk-go/v2/binding/format"
	"github.com/cloudevents/sdk-go/v2/binding/spec"
	"github.com/cloudevents/sdk-go/v2/types"
	"github.com/redis/go-redis/v9"
)

// WriteXAddMessage writes a binding message to the Values of args. Other XADD
// settings in args are preserved.
func WriteXAddMessage(ctx context.Context, in binding.Message, args *redis.XAddArgs, transformers ...binding.Transformer) error {
	if in == nil {
		return errors.New("redis streams: input message must not be nil")
	}
	if args == nil {
		return errors.New("redis streams: XAddArgs must not be nil")
	}
	args.Values = nil
	writer := &xAddMessageWriter{}
	if _, err := binding.Write(ctx, in, writer, writer, transformers...); err != nil {
		return err
	}
	args.Values = writer.values
	return nil
}

type xAddMessageWriter struct {
	values map[string]interface{}
}

func (w *xAddMessageWriter) Start(context.Context) error {
	w.values = make(map[string]interface{})
	return nil
}

func (w *xAddMessageWriter) End(context.Context) error {
	return nil
}

func (w *xAddMessageWriter) SetStructuredEvent(_ context.Context, f format.Format, event io.Reader) error {
	data, err := io.ReadAll(event)
	if err != nil {
		return err
	}
	w.values = map[string]interface{}{
		contentTypeField: f.MediaType(),
		dataField:        string(data),
	}
	return nil
}

func (w *xAddMessageWriter) SetData(data io.Reader) error {
	value, err := io.ReadAll(data)
	if err != nil {
		return err
	}
	w.set(dataField, string(value))
	return nil
}

func (w *xAddMessageWriter) SetAttribute(attribute spec.Attribute, value interface{}) error {
	if attribute.Kind() == spec.DataContentType {
		return w.setValue(contentTypeField, value)
	}
	return w.setValue(prefix+attribute.Name(), value)
}

func (w *xAddMessageWriter) SetExtension(name string, value interface{}) error {
	return w.setValue(prefix+strings.ToLower(name), value)
}

func (w *xAddMessageWriter) setValue(name string, value interface{}) error {
	if value == nil {
		delete(w.values, name)
		return nil
	}
	formatted, err := types.Format(value)
	if err != nil {
		return err
	}
	w.set(name, formatted)
	return nil
}

func (w *xAddMessageWriter) set(name, value string) {
	if w.values == nil {
		w.values = make(map[string]interface{})
	}
	w.values[name] = value
}

var _ binding.StructuredWriter = (*xAddMessageWriter)(nil)
var _ binding.BinaryWriter = (*xAddMessageWriter)(nil)
