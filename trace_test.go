package main

import (
	"encoding/json"
	"go.opentelemetry.io/otel"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"net"
	"net/http/httptest"
	"scheduler/rpc"
	"strings"
	"testing"
	"time"
)

func TestTraceContinuity(t *testing.T) {
	s := setup(t)
	exp := tracetest.NewInMemoryExporter()
	tp := sdk.NewTracerProvider(sdk.WithSyncer(exp))
	old := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	defer otel.SetTracerProvider(old)
	ln, e := net.Listen("tcp", "127.0.0.1:0")
	must(t, e)
	g := grpc.NewServer()
	rpc.RegisterWorkerServer(g, &worker{s: s, slots: make(chan struct{}, 1)})
	go g.Serve(ln)
	defer g.Stop()
	cc, e := grpc.NewClient(ln.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	must(t, e)
	defer cc.Close()
	w := httptest.NewRecorder()
	s.api().ServeHTTP(w, httptest.NewRequest("POST", "/jobs", strings.NewReader(`{"tenant":"trace","payload":{"text":"ok"}}`)))
	if w.Code != 201 {
		t.Fatal(w.Body)
	}
	var j struct{ ID string }
	must(t, json.Unmarshal(w.Body.Bytes(), &j))
	c, e := s.claim()
	must(t, e)
	s.dispatch(cc, c)
	until := time.Now().Add(4 * time.Second)
	for len(exp.GetSpans()) < 3 && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	spans := map[string]tracetest.SpanStub{}
	for _, sp := range exp.GetSpans() {
		spans[sp.Name] = sp
		t.Logf("name=%q trace=%s span=%s parent=%s", sp.Name, sp.SpanContext.TraceID(), sp.SpanContext.SpanID(), sp.Parent.SpanID())
	}
	a, b, d := spans["submit"], spans["dispatch"], spans["execute and commit"]
	if !a.SpanContext.IsValid() || !b.SpanContext.IsValid() || !d.SpanContext.IsValid() || a.Parent.IsValid() || a.SpanContext.TraceID() != b.SpanContext.TraceID() || b.SpanContext.TraceID() != d.SpanContext.TraceID() || b.Parent.SpanID() != a.SpanContext.SpanID() || d.Parent.SpanID() != b.SpanContext.SpanID() {
		t.Fatal("broken trace")
	}
	must(t, s.check(1, "infinity"))
	for _, attr := range a.Attributes {
		if attr.Key == "job.id" && attr.Value.AsString() == j.ID {
			return
		}
	}
	t.Fatal("submission span missing returned job ID")
}
