package main

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

func TestTraceGoesOn(t *testing.T) {
	if os.Getenv("GOKSTREAMS_TEST_BROKERS") == "" {
		t.Skip("needs GOKSTREAMS_TEST_BROKERS")
	}
	brokers := strings.Split(os.Getenv("GOKSTREAMS_TEST_BROKERS"), ",")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	in := fmt.Sprintf("traced-%d", time.Now().UnixNano())
	cl, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.ConsumeTopics(in+"-out"), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	if _, err := kadm.NewClient(cl).CreateTopics(ctx, 1, 1, nil, in, in+"-out"); err != nil {
		t.Fatal(err)
	}
	const id = "4bf92f3577b34da6a3ce929d0e0e4736"
	if err := cl.ProduceSync(ctx, &kgo.Record{Topic: in, Value: []byte("v"), Headers: []kgo.RecordHeader{
		{Key: "traceparent", Value: []byte("00-" + id + "-00f067aa0ba902b7-01")}}}).FirstErr(); err != nil {
		t.Fatal(err)
	}
	spans := tracetest.NewInMemoryExporter()
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() {
		done <- gokstreams.Run(run, config(brokers, in, in+"-out", sdk.NewTracerProvider(sdk.WithSyncer(spans))))
	}()
	fs := cl.PollFetches(ctx)
	if err := fs.Err(); err != nil {
		t.Fatal(err)
	}
	r := fs.Records()[0]
	if len(r.Headers) == 0 || !strings.Contains(string(r.Headers[0].Value), id) {
		t.Errorf("the result has headers %v", r.Headers)
	}
	stop()
	<-done
	names := map[string]bool{}
	for _, s := range spans.GetSpans() {
		if s.SpanContext.TraceID().String() == id {
			names[s.Name] = true
		}
	}
	t.Log(names)
	if len(names) < 3 { // received, looked at, sent
		t.Errorf("spans in the trace: %v", names)
	}
}
