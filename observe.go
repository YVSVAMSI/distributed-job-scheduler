package main

import (
	"context"
	"fmt"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"log"
	"net/http"
	"os"
	"strings"
)

func tracing(role string) {
	if os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") == "" {
		return
	}
	exp, e := otlptracehttp.New(context.Background())
	if e != nil {
		log.Fatal(e)
	}
	otel.SetTracerProvider(sdk.NewTracerProvider(sdk.WithBatcher(exp), sdk.WithResource(resource.NewSchemaless(attribute.String("service.name", "scheduler-"+role)))))
}
func span(parent, name string, id int64) (string, trace.Span) {
	p := propagation.TraceContext{}
	carrier := propagation.MapCarrier{"traceparent": parent}
	ctx, s := otel.Tracer("scheduler").Start(p.Extract(context.Background(), carrier), name)
	if id != 0 {
		s.SetAttributes(attribute.Int64("run.id", id))
	}
	p.Inject(ctx, carrier)
	return carrier["traceparent"], s
}
func (s Store) metrics(w http.ResponseWriter, r *http.Request) {
	bounds := []string{"0.001", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1", "2.5", "5", "10"}
	var depth, expired, rejected, lower, count int64
	var lag, sum float64
	dest := []any{&depth, &expired, &rejected, &lower, &lag, &sum, &count}
	counts := make([]int64, len(bounds))
	var filters []string
	for i, b := range bounds {
		filters = append(filters, "count(*) FILTER (WHERE delay <= "+b+")")
		dest = append(dest, &counts[i])
	}
	// Keep the rolling gauge separate from the cumulative histogram.
	e := s.QueryRowContext(r.Context(), `SELECT
(SELECT count(*) FROM runs WHERE state='pending' AND available<=now()),
(SELECT count(*) FROM events WHERE kind='expired'),
(SELECT count(*) FROM events WHERE kind='rejected'),
(SELECT count(*) FROM events WHERE kind='rejected' AND token<current_token),
coalesce(percentile_cont(.99) WITHIN GROUP(ORDER BY delay) FILTER(WHERE started>now()-interval '5 minutes'),0),
coalesce(sum(delay),0),count(*),`+strings.Join(filters, ",")+`
FROM (SELECT started,extract(epoch FROM started-scheduled_for) AS delay FROM runs WHERE started IS NOT NULL) samples`).Scan(dest...)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "scheduler_queue_depth %d\nscheduler_lease_expirations_total %d\nscheduler_lag_p99_seconds %f\n", depth, expired, lag)
	fmt.Fprintf(w, "# TYPE stale_fence_rejections_total counter\nstale_fence_rejections_total %d\n# TYPE scheduling_lag_seconds histogram\n", rejected)
	fmt.Fprintf(w, "# TYPE scheduler_lower_token_rejections_total counter\nscheduler_lower_token_rejections_total %d\n", lower)
	for i, b := range bounds {
		fmt.Fprintf(w, "scheduling_lag_seconds_bucket{le=%q} %d\n", b, counts[i])
	}
	fmt.Fprintf(w, "scheduling_lag_seconds_bucket{le=\"+Inf\"} %d\nscheduling_lag_seconds_sum %g\nscheduling_lag_seconds_count %d\n", count, sum, count)
}
