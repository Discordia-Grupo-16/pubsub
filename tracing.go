package pubsub

import (
	"context"

	amqp "github.com/rabbitmq/amqp091-go"
	"go.opentelemetry.io/otel/propagation"
)

var traceContextPropagator = propagation.TraceContext{}

func injectTraceContext(ctx context.Context) amqp.Table {
	carrier := propagation.MapCarrier{}
	traceContextPropagator.Inject(ctx, carrier)
	if len(carrier) == 0 {
		return nil
	}

	headers := make(amqp.Table, len(carrier))
	for key, value := range carrier {
		headers[key] = value
	}
	return headers
}

func extractTraceContext(ctx context.Context, headers amqp.Table) context.Context {
	carrier := propagation.MapCarrier{}
	for _, key := range traceContextPropagator.Fields() {
		if value, ok := headers[key].(string); ok {
			carrier[key] = value
		}
	}
	return traceContextPropagator.Extract(ctx, carrier)
}
