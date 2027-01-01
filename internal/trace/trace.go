// Package trace follows an alert on its way through the relay and measures how
// long the steps take.
//
// The way of one alert is one trace: gcn.receive when it comes in, store.save
// when it is stored, and a deliver.send for each try at a receiver. The
// beginning is stored with the alert, so the trace goes on after a restart and
// in another relay. A receiver's address never goes into a trace.
package trace

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const endpoint = "OTEL_EXPORTER_OTLP_ENDPOINT"

// Start sends traces to the address in OTEL_EXPORTER_OTLP_ENDPOINT, or does
// nothing if that is empty. Nobody waits for them: if the address does not
// answer, or there are more than fit in memory, traces get lost and alerts go
// out as before. Call stop at the end to send the last ones.
func Start(ctx context.Context, version string, log *slog.Logger) (stop func(context.Context) error, err error) {
	if os.Getenv(endpoint) == "" {
		return func(context.Context) error { return nil }, nil
	}
	otel.SetErrorHandler(seldom(log, time.Hour))
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, err
	}
	host, _ := os.Hostname()
	res, err := resource.Merge(resource.Default(), resource.NewSchemaless(
		attribute.String("service.name", "burst-relay"),
		attribute.String("service.version", version),
		attribute.String("service.instance.id", host),
	))
	if err != nil {
		return nil, err
	}
	p := sdk.NewTracerProvider(sdk.WithBatcher(exp), sdk.WithResource(res))
	otel.SetTracerProvider(p)
	return p.Shutdown, nil
}

// seldom writes a problem with the traces into the log, and then none for a while.
func seldom(log *slog.Logger, pause time.Duration) otel.ErrorHandlerFunc {
	var mu sync.Mutex
	var next time.Time
	return func(err error) {
		mu.Lock()
		defer mu.Unlock()
		if now := time.Now(); now.After(next) {
			next = now.Add(pause)
			log.Warn("traces get lost; alerts do not", "error", err)
		}
	}
}

// Tracer makes spans. Without Start they go nowhere.
func Tracer() trace.Tracer {
	return otel.Tracer("github.com/abhinav343/burst-relay")
}

// Header writes down where ctx is in its trace, in the W3C form "traceparent".
// It is empty if nothing is being followed.
func Header(ctx context.Context) string {
	m := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, m)
	return m["traceparent"]
}

// From goes on from where Header was called.
func From(ctx context.Context, header string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": header})
}

// Seconds makes a histogram for how long something takes.
func Seconds(name, help string) prometheus.Histogram {
	return prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: []float64{0.01, 0.05, 0.1, 0.5, 1, 2, 5, 10, 30, 60}})
}
