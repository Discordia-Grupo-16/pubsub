"""W3C Trace Context propagation for RabbitMQ message headers."""

from __future__ import annotations

from collections.abc import Mapping, MutableMapping
from typing import Any

from opentelemetry.context import Context
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

_propagator = TraceContextTextMapPropagator()


def inject_trace_context(headers: MutableMapping[str, Any]) -> None:
    """Inject the current trace context into AMQP message headers."""
    _propagator.inject(headers)


def extract_trace_context(headers: Mapping[str, Any] | None) -> Context:
    """Extract a W3C trace context, leaving legacy messages valid."""
    return _propagator.extract(headers or {})
