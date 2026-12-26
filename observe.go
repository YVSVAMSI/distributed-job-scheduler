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
	"log"
	"net/http"
	"os"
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
func span(parent, name string, id int64) (string, func()) {
	p := propagation.TraceContext{}
	carrier := propagation.MapCarrier{"traceparent": parent}
	ctx, s := otel.Tracer("scheduler").Start(p.Extract(context.Background(), carrier), name)
	s.SetAttributes(attribute.Int64("run.id", id))
	p.Inject(ctx, carrier)
	return carrier["traceparent"], func() { s.End() }
}
func (s Store) metrics(w http.ResponseWriter, r *http.Request) {
	var depth, expired int64
	var lag float64
	e := s.QueryRow(`SELECT (SELECT count(*) FROM runs WHERE state='pending' AND available<=now()),
(SELECT count(*) FROM events WHERE kind='expired'),
coalesce(percentile_cont(.99) WITHIN GROUP(ORDER BY extract(epoch FROM started-scheduled_for)),0)
FROM runs WHERE started>now()-interval '5 minutes'`).Scan(&depth, &expired, &lag)
	if e != nil {
		http.Error(w, e.Error(), 500)
		return
	}
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "scheduler_queue_depth %d\nscheduler_lease_expirations_total %d\nscheduler_lag_p99_seconds %f\n", depth, expired, lag)
}
