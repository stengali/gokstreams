package gokstreams

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// testBrokers skips tests that need a real Kafka 4.2+ unless one is given, as in
// GOKSTREAMS_TEST_BROKERS=localhost:9092 go test ./...
func testBrokers(t *testing.T) []string {
	b := os.Getenv("GOKSTREAMS_TEST_BROKERS")
	if b == "" {
		t.Skip("GOKSTREAMS_TEST_BROKERS is not set")
	}
	return strings.Split(b, ",")
}

// A transaction that never ends blocks one partition's changelog, as happened
// when Kafka itself was killed (KAFKA-20734). The other partitions must carry
// on, and the blocked one must recover by itself once the transaction ends.
func TestStuckPartitionDoesNotBlockOthers(t *testing.T) {
	brokers := testBrokers(t)
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Second)
	defer cancel()
	app := "stuck-" + uuid()[:8]
	in, changelog := app+"-in", app+"-s-changelog"

	plain, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	if err != nil {
		t.Fatal(err)
	}
	defer plain.Close()
	compact := "compact"
	adm := kadm.NewClient(plain)
	if _, err := adm.CreateTopic(ctx, 3, -1, nil, in); err != nil {
		t.Fatal(err)
	}
	if _, err := adm.CreateTopic(ctx, 3, -1, map[string]*string{"cleanup.policy": &compact}, changelog); err != nil {
		t.Fatal(err)
	}
	for p := range int32(3) {
		if err := plain.ProduceSync(ctx, &kgo.Record{Topic: in, Partition: p, Key: []byte("k"), Value: []byte("v")}).FirstErr(); err != nil {
			t.Fatal(err)
		}
	}

	other, err := kgo.NewClient(kgo.SeedBrokers(brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()),
		kgo.TransactionalID(app+"-other"), kgo.TransactionTimeout(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := other.BeginTransaction(); err != nil {
		t.Fatal(err)
	}
	if err := other.ProduceSync(ctx, &kgo.Record{Topic: changelog, Partition: 0, Key: []byte("k"), Value: []byte("never")}).FirstErr(); err != nil {
		t.Fatal(err)
	}

	var mu sync.Mutex
	var logs []string
	done := make(chan int32, 100)
	runCtx, stop := context.WithCancel(ctx)
	finished := make(chan error, 1)
	go func() {
		finished <- Run(runCtx, Config{
			Brokers: brokers, App: app, Inputs: []string{in}, Stores: []string{"s"}, TxnTimeout: time.Second,
			Process: func(c *Context, r *kgo.Record) error {
				if old := c.Get("s", r.Key); old != nil {
					t.Errorf("partition %d: state %q comes from a transaction that never committed", r.Partition, old)
				}
				c.Put("s", r.Key, r.Value)
				done <- r.Partition
				return nil
			},
			Logf: func(f string, a ...any) { mu.Lock(); logs = append(logs, fmt.Sprintf(f, a...)); mu.Unlock() },
		})
	}()
	defer func() { stop(); <-finished }()
	explained := func() bool {
		mu.Lock()
		defer mu.Unlock()
		return strings.Contains(strings.Join(logs, "\n"), "undecided transaction of producer")
	}

	got := map[int32]bool{}
	for deadline := time.After(25 * time.Second); !(got[1] && got[2] && explained()); {
		select {
		case p := <-done:
			got[p] = true
		case <-time.After(100 * time.Millisecond):
		case <-deadline:
			mu.Lock()
			defer mu.Unlock()
			t.Fatalf("partitions processed: %v, want 1 and 2, and an explanation for 0. Log:\n%s", got, strings.Join(logs, "\n"))
		}
	}
	if got[0] {
		t.Fatal("partition 0 was processed although its state was not readable yet")
	}
	if err := other.EndTransaction(ctx, kgo.TryAbort); err != nil {
		t.Fatal(err)
	}
	for !got[0] {
		select {
		case p := <-done:
			got[p] = true
		case <-time.After(20 * time.Second):
			t.Fatal("partition 0 did not recover after the transaction ended")
		}
	}
}
