package registry_test

import (
	"context"
	"encoding/hex"
	"errors"
	"os"
	"testing"

	"github.com/stengali/gokstreams"
	"github.com/stengali/gokstreams/registry"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
	"github.com/twmb/franz-go/pkg/sr/srfake"
	"google.golang.org/protobuf/types/known/apipb"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

// connect uses a registry at GOKSTREAMS_TEST_REGISTRY, or else a pretend one.
func connect(t *testing.T) (*sr.Client, func()) {
	url, stop := os.Getenv("GOKSTREAMS_TEST_REGISTRY"), func() {}
	if url == "" {
		f := srfake.New()
		url, stop = f.URL(), f.Close
		t.Cleanup(f.Close)
	}
	cl, err := sr.NewClient(sr.URLs(url))
	if err != nil {
		t.Fatal(err)
	}
	return cl, stop
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

type v1 struct {
	Name string `avro:"name"`
	Age  int32  `avro:"age"`
}

type v2 struct {
	Name string `avro:"name"`
	Age  int64  `avro:"age"`
	Town string `avro:"town"`
}

const (
	schema1 = `{"type":"record","name":"Person","fields":[{"name":"name","type":"string"},{"name":"age","type":"int"}]}`
	schema2 = `{"type":"record","name":"Person","fields":[{"name":"name","type":"string"},{"name":"town","type":"string","default":"?"},{"name":"age","type":"long"}]}`
	schema3 = `{"type":"record","name":"Person","fields":[{"name":"name","type":"int"}]}`
)

func TestAvro(t *testing.T) {
	ctx := context.Background()
	cl, stop := connect(t)
	subject := "people-value-" + t.Name()
	one := must(registry.Avro[v1](ctx, cl, subject, schema1))
	two := must(registry.Avro[v2](ctx, cl, subject, schema2))
	strange := must(registry.Avro[struct {
		Name int32 `avro:"name"`
	}](ctx, cl, subject+"-other", schema3))

	b := must(one.Encode(v1{"Ann", 42}))
	if b[0] != 0 || hex.EncodeToString(b[5:]) != "06416e6e54" { // length 3, Ann, 42, all zigzag
		t.Fatalf("%x", b)
	}
	if v := must(two.Decode(b)); v != (v2{"Ann", 42, "?"}) {
		t.Fatal(v)
	}
	if _, err := two.Decode(must(strange.Encode(struct {
		Name int32 `avro:"name"`
	}{1}))); err == nil || errors.Is(err, gokstreams.ErrTryAgain) {
		t.Fatal("expected a refusal for good, got", err)
	}
	if _, err := two.Decode([]byte("hello")); err == nil || errors.Is(err, gokstreams.ErrTryAgain) {
		t.Fatal("expected a refusal for good, got", err)
	}
	if _, err := two.Decode(append([]byte{0, 0x7f, 0, 0, 0}, 1)); err == nil || errors.Is(err, gokstreams.ErrTryAgain) {
		t.Fatal("expected a refusal for good, got", err)
	}

	// Inside a program, with a registry that goes away.
	tt := must(gokstreams.NewTester(gokstreams.Config{App: "a", Inputs: []string{"in"}, DeadLetter: "dead",
		Process: gokstreams.Typed(two, func(c *gokstreams.Context, r *kgo.Record, p v2) error {
			p.Age++
			return two.Emit(c, "out", r.Key, p)
		})}, 1))
	defer tt.Close()
	for _, v := range [][]byte{b, []byte("hello")} {
		if err := tt.Send(&kgo.Record{Topic: "in", Value: v}); err != nil {
			t.Fatal(err)
		}
	}
	if v := must(two.Decode(tt.Read("out")[0].Value)); v.Age != 43 || len(tt.Read("dead")) != 1 {
		t.Fatal(v)
	}
	if os.Getenv("GOKSTREAMS_TEST_REGISTRY") == "" {
		stop()
		b[4]++ // a schema that nobody has asked for yet
		b[4]++
		b[4]++
		if err := tt.Send(&kgo.Record{Topic: "in", Value: b}); !errors.Is(err, gokstreams.ErrTryAgain) || len(tt.Read("dead")) != 0 {
			t.Fatal(err)
		}
	}
}

func TestProtobuf(t *testing.T) {
	ctx := context.Background()
	cl, _ := connect(t)
	s := must(registry.Protobuf[*wrapperspb.StringValue](ctx, cl, "strings-value-"+t.Name(), wrappers))
	b := must(s.Encode(wrapperspb.String("hi")))
	// The eighth message of its file: a list of length 1, then 7, both zigzag.
	if hex.EncodeToString(b[5:]) != "020e"+"0a026869" {
		t.Fatalf("%x", b)
	}
	if v := must(s.Decode(b)); v.Value != "hi" {
		t.Fatal(v)
	}
	// The first message of a file is written in short.
	a := must(registry.Protobuf[*apipb.Api](ctx, cl, "apis-value-"+t.Name(), `syntax = "proto3"; message Api { string name = 1; }`))
	if b := must(a.Encode(&apipb.Api{Name: "x"})); hex.EncodeToString(b[5:]) != "00"+"0a0178" {
		t.Fatalf("%x", b)
	}
}

const wrappers = `syntax = "proto3";
package google.protobuf;
message DoubleValue { double value = 1; }
message FloatValue { float value = 1; }
message Int64Value { int64 value = 1; }
message UInt64Value { uint64 value = 1; }
message Int32Value { int32 value = 1; }
message UInt32Value { uint32 value = 1; }
message BoolValue { bool value = 1; }
message StringValue { string value = 1; }
message BytesValue { bytes value = 1; }
`

func TestJSON(t *testing.T) {
	cl, _ := connect(t)
	c := must(registry.JSON[v1](context.Background(), cl, "people-value-"+t.Name(), `{"$schema":"http://json-schema.org/draft-07/schema#","type":"object"}`))
	b := must(c.Encode(v1{"Ann", 42}))
	if b[0] != 0 || string(b[5:]) != `{"Name":"Ann","Age":42}` {
		t.Fatalf("%q", b)
	}
	if v := must(c.Decode(b)); v.Age != 42 {
		t.Fatal(v)
	}
}
