// Results carry on the trace of the record they came from. This uses kotel, the
// OpenTelemetry plugin of the Kafka client; the library itself only passes the
// context along. It is a module of its own to keep OpenTelemetry out of the
// library's dependencies.
package main

import (
	"context"
	"flag"
	"log"
	"os"
	"os/signal"
	"strings"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/plugin/kotel"
	"go.opentelemetry.io/otel/propagation"
	sdk "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

// config is a program that copies records, and traces them.
func config(brokers []string, in, out string, tp trace.TracerProvider) gokstreams.Config {
	hooks := kotel.NewKotel(kotel.WithTracer(kotel.NewTracer(
		kotel.TracerProvider(tp), kotel.TracerPropagator(propagation.TraceContext{}))))
	tracer := tp.Tracer("example")
	return gokstreams.Config{
		Brokers: brokers, App: in + "-copier", Inputs: []string{in},
		Client: []kgo.Opt{kgo.WithHooks(hooks.Hooks()...)},
		Process: func(c *gokstreams.Context, r *kgo.Record) error {
			ctx, span := tracer.Start(c.Context(), "look at it")
			defer span.End()
			c.EmitRecord(&kgo.Record{Topic: out, Key: r.Key, Value: r.Value, Timestamp: r.Timestamp, Context: ctx})
			return nil
		},
	}
}

func main() {
	brokers := flag.String("brokers", "localhost:9092", "")
	flag.Parse()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	tp := sdk.NewTracerProvider() // add an exporter here
	defer tp.Shutdown(context.Background())
	if err := gokstreams.Run(ctx, config(strings.Split(*brokers, ","), "orders", "orders-copy", tp)); err != nil {
		log.Fatal(err)
	}
}
