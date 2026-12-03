package pubsub

import (
	"context"
	"encoding/json"
	"log/slog"
	"testing"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"
)

type testAcknowledger struct{}

func (testAcknowledger) Ack(uint64, bool) error        { return nil }
func (testAcknowledger) Nack(uint64, bool, bool) error { return nil }
func (testAcknowledger) Reject(uint64, bool) error     { return nil }

func TestHandleDelivery_ExtractsTraceContextBeforeCallingHandler(t *testing.T) {
	exporter := tracetest.NewInMemoryExporter()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exporter))
	previousProvider := otel.GetTracerProvider()
	otel.SetTracerProvider(provider)
	t.Cleanup(func() {
		_ = provider.Shutdown(context.Background())
		otel.SetTracerProvider(previousProvider)
	})

	event := testEvent(t)
	body, err := json.Marshal(event)
	require.NoError(t, err)

	var traceID oteltrace.TraceID
	traceID[15] = 1
	var parentSpanID oteltrace.SpanID
	parentSpanID[7] = 1
	traceparent := "00-" + traceID.String() + "-" + parentSpanID.String() + "-01"

	tests := []struct {
		name       string
		headers    amqp.Table
		wantParent bool
	}{
		{
			name:       "with W3C trace context",
			headers:    amqp.Table{"traceparent": traceparent},
			wantParent: true,
		},
		{
			name:    "without trace headers",
			headers: nil,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			handlerCalled := false
			handler := func(ctx context.Context, received Envelope) error {
				handlerCalled = true
				assert.Equal(t, event, received)
				assert.True(t, oteltrace.SpanFromContext(ctx).SpanContext().IsValid())
				return nil
			}
			client := &Client{
				cfg:      testConfig(),
				logger:   slog.New(discardHandler()),
				shutdown: make(chan struct{}),
			}
			delivery := amqp.Delivery{
				Acknowledger: testAcknowledger{},
				Body:         body,
				Headers:      test.headers,
			}
			sub := &subscription{handler: handler}

			client.handleDelivery(context.Background(), sub, "test-queue", delivery)

			require.True(t, handlerCalled)
			spans := exporter.GetSpans()
			require.Len(t, spans, 1)
			assert.Equal(t, oteltrace.SpanKindConsumer, spans[0].SpanKind)
			if test.wantParent {
				assert.Equal(t, traceID, spans[0].SpanContext.TraceID())
				assert.Equal(t, parentSpanID, spans[0].Parent.SpanID())
				assert.True(t, spans[0].Parent.IsRemote())
			} else {
				assert.NotEqual(t, traceID, spans[0].SpanContext.TraceID())
				assert.False(t, spans[0].Parent.IsValid())
			}
			exporter.Reset()
		})
	}
}
