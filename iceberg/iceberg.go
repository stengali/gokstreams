// Package iceberg copies a Kafka topic into an Apache Iceberg table, and
// every record lands there exactly once. It uses the official library
// github.com/apache/iceberg-go for the table itself.
//
// The position in the topic is kept in the table's own properties and changes
// in the same commit as the rows. So after a crash at any moment the table says
// how far it got, and a worker that lost a partition without noticing can no
// longer add to it.
package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// Sink describes one copy from a topic to a table. Run it in as many processes
// as you like; they share the partitions. Commits to one table happen one at a
// time, so a few workers are better than many.
type Sink struct {
	Brokers []string
	Topic   string

	// Name is the consumer group and the name the position is saved under.
	// Another name starts again at the beginning of the topic.
	Name string

	// Load returns the current table. It is called before every commit, so it
	// has to ask the catalog and not return a saved copy.
	Load func(ctx context.Context) (*table.Table, error)

	// Row makes one row out of a record: a value for each column in the order
	// of the table's schema, nil for null. Returning no row skips the record.
	// Numbers, text, bytes, booleans and times go in as they are, decimals and
	// UUIDs as text, lists and structs as anything encoding/json can write.
	Row func(r *kgo.Record) ([]any, error)

	// Upsert replaces the earlier row with the same key instead of adding one.
	// The key is the table's identifier fields. A record without a value
	// deletes the row; Row still has to return its key columns. All records of
	// one key must be in one partition. Needs table format 2 or newer.
	Upsert bool

	// Every is the time between commits. Default one minute. Each commit makes
	// new files, so very short times make a table slow to read.
	Every time.Duration
	// MaxRows commits earlier when this many rows wait in memory. Default 200,000.
	MaxRows int

	Client []kgo.Opt // extra options for the Kafka client, such as TLS
	Logf   func(format string, args ...any)
}

// errAgain: what we hold doesn't follow on what the table has. Start over from
// the table.
var errAgain = errors.New("iceberg: the table has moved on")

// Run copies until the context ends or something fails that trying again
// doesn't fix. Starting it again is always safe.
func (s Sink) Run(ctx context.Context) error {
	if s.Topic == "" || s.Name == "" || s.Load == nil || s.Row == nil {
		return errors.New("iceberg: Topic, Name, Load and Row are required")
	}
	if s.Every <= 0 {
		s.Every = time.Minute
	}
	if s.MaxRows <= 0 {
		s.MaxRows = 200_000
	}
	if s.Logf == nil {
		s.Logf = func(string, ...any) {}
	}
	t, err := s.Load(ctx)
	if err != nil {
		return err
	}
	if err := s.check(t); err != nil {
		return err
	}
	for {
		err := s.session(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !errors.Is(err, errAgain) {
			return err
		}
		s.Logf("%v, reading its position again", err)
	}
}

func (s Sink) check(t *table.Table) error {
	if !s.Upsert {
		return nil
	}
	if t.Metadata().FormatVersion() < 2 {
		return errors.New("iceberg: Upsert needs table format version 2 or newer")
	}
	keys := t.Schema().IdentifierFieldIDs
	if len(keys) == 0 {
		return errors.New("iceberg: Upsert needs identifier fields in the table's schema")
	}
	// A delete only reaches rows in its own table partition.
	spec := t.Spec()
	for _, f := range spec.Fields() {
		for _, id := range f.SourceIDs {
			if !slices.Contains(keys, id) {
				return fmt.Errorf("iceberg: Upsert needs every column the table is partitioned by to be an identifier field, and %q is not", f.Name)
			}
		}
	}
	return nil
}

// span is what we hold of one partition: records from the position the table
// has up to the position it will have.
type span struct{ from, to int64 }

type session struct {
	Sink
	mu    sync.Mutex
	spans map[int32]*span
	admin *kadm.Client
	rows  []row
	since time.Time
	err   error // from a callback
}

type row struct {
	cells []any
	gone  bool
}

func (s Sink) session(ctx context.Context) error {
	w := &session{Sink: s, spans: map[int32]*span{}, since: time.Now()}
	opts := append([]kgo.Opt{
		kgo.SeedBrokers(s.Brokers...),
		kgo.ConsumerGroup(s.Name),
		kgo.ConsumeTopics(s.Topic),
		kgo.FetchIsolationLevel(kgo.ReadCommitted()),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.AdjustFetchOffsetsFn(w.positions),
		kgo.OnPartitionsRevoked(func(ctx context.Context, cl *kgo.Client, gone map[string][]int32) {
			w.mu.Lock()
			defer w.mu.Unlock()
			if len(gone[s.Topic]) == 0 || w.err != nil {
				return
			}
			w.err = w.commit(ctx, cl)
			for _, p := range gone[s.Topic] {
				delete(w.spans, p)
			}
		}),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, gone map[string][]int32) {
			w.mu.Lock()
			defer w.mu.Unlock()
			if len(gone[s.Topic]) > 0 && w.err == nil {
				w.err = errAgain
			}
		}),
	}, s.Client...)
	// Its own client, since this one is asked from inside the other's callbacks.
	own, err := kgo.NewClient(append([]kgo.Opt{kgo.SeedBrokers(s.Brokers...)}, s.Client...)...)
	if err != nil {
		return err
	}
	defer own.Close()
	w.admin = kadm.NewClient(own)
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer cl.CloseAllowingRebalance()
	for {
		wait, cancel := context.WithDeadline(ctx, w.since.Add(s.Every))
		fs := cl.PollFetches(wait)
		cancel()
		err := w.step(ctx, cl, fs)
		cl.AllowRebalance()
		if err != nil {
			// The rows we hold are not in the table, and must not go there when
			// closing the client gives the partitions back.
			w.mu.Lock()
			w.err = err
			w.mu.Unlock()
			return err
		}
	}
}

func (w *session) step(ctx context.Context, cl *kgo.Client, fs kgo.Fetches) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.err != nil {
		return w.err
	}
	for _, e := range fs.Errors() {
		var group *kgo.ErrGroupSession
		if errors.As(e.Err, &group) { // the client joins again by itself
			w.Logf("%v", e.Err)
			continue
		}
		if !errors.Is(e.Err, context.DeadlineExceeded) && !errors.Is(e.Err, context.Canceled) {
			return fmt.Errorf("iceberg: reading %s partition %d: %w", e.Topic, e.Partition, e.Err)
		}
	}
	for it := fs.RecordIter(); !it.Done(); {
		if err := w.add(it.Next()); err != nil {
			return err
		}
	}
	// A clean stop leaves nothing behind.
	if ctx.Err() != nil {
		last, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		if err := w.commit(last, cl); err != nil {
			w.Logf("last commit: %v", err)
		}
		return ctx.Err()
	}
	if len(w.rows) < w.MaxRows && time.Since(w.since) < w.Every {
		return nil
	}
	return w.commit(ctx, cl)
}

func (w *session) add(r *kgo.Record) error {
	sp := w.spans[r.Partition]
	if sp == nil {
		return errAgain
	}
	cells, err := w.Row(r)
	if err != nil {
		return fmt.Errorf("iceberg: record %s/%d/%d: %w", r.Topic, r.Partition, r.Offset, err)
	}
	sp.to = r.Offset + 1
	if cells == nil {
		return nil
	}
	w.rows = append(w.rows, row{cells, w.Upsert && r.Value == nil})
	return nil
}

func (s Sink) property(p int32) string {
	return fmt.Sprintf("gokstreams.%s.%s.%d", s.Name, s.Topic, p)
}

// stored reads a partition's position out of the table, 0 when it has none.
func (s Sink) stored(t *table.Table, p int32) (int64, error) {
	v, ok := t.Properties()[s.property(p)]
	if !ok {
		return 0, nil
	}
	return strconv.ParseInt(v, 10, 64)
}

// positions replaces the offsets Kafka has for the group by the table's.
func (w *session) positions(ctx context.Context, all map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	t, err := w.Load(ctx)
	if err != nil {
		return nil, err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	first, err := w.admin.ListStartOffsets(ctx, w.Topic)
	if err != nil {
		return nil, err
	}
	for p := range all[w.Topic] {
		at, err := w.stored(t, p)
		if err != nil {
			return nil, err
		}
		if o, ok := first.Lookup(w.Topic, p); ok && o.Err == nil && o.Offset > at && at > 0 {
			w.Logf("partition %d: Kafka has already removed records %d to %d, which are not in the table", p, at, o.Offset-1)
		}
		w.spans[p] = &span{at, at}
		all[w.Topic][p] = kgo.NewOffset().At(at)
	}
	return all, nil
}

// commit adds the rows and the new positions to the table in one step.
func (w *session) commit(ctx context.Context, cl *kgo.Client) error {
	w.since = time.Now()
	// Without rows the positions stay as they are: a commit that leaves the
	// table's contents alone isn't checked against other commits. The records
	// were all skipped, and after a restart they will be again.
	if len(w.rows) == 0 {
		return nil
	}
	moved := map[int32]span{}
	for p, sp := range w.spans {
		if sp.to > sp.from {
			moved[p] = *sp
		}
	}
	t, err := w.Load(ctx)
	if err != nil {
		return err
	}
	rows := w.rows
	if w.Upsert {
		if rows, err = newest(t.Schema(), rows); err != nil {
			return err
		}
	}
	data, deletes, err := w.write(ctx, t, rows)
	if err != nil {
		return err
	}
	var failed error
	for try := 0; ; try++ {
		landed, free := 0, 0
		for p, sp := range moved {
			switch at, err := w.stored(t, p); {
			case err != nil:
				return err
			case at == sp.to:
				landed++
			case at == sp.from:
				free++
			}
		}
		// A commit whose answer got lost may have worked: then the table is where
		// we wanted it. If it is neither there nor where we began, others have
		// written. Our files may be in use even so, so they are never removed here.
		if landed == len(moved) {
			break
		}
		if free != len(moved) {
			return errAgain
		}
		if try == 20 {
			return fmt.Errorf("iceberg: commit: %w", failed)
		}
		if try > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(min(time.Duration(try)*50*time.Millisecond, time.Second)):
			}
		}
		if failed = w.try(ctx, t, moved, data, deletes); failed == nil {
			break
		}
		w.Logf("commit, attempt %d: %v", try+1, failed)
		if t, err = w.Load(ctx); err != nil {
			return err
		}
	}
	clear(w.rows)
	w.rows = w.rows[:0]
	done := map[int32]kgo.EpochOffset{}
	for p, sp := range moved {
		w.spans[p].from = sp.to
		done[p] = kgo.EpochOffset{Epoch: -1, Offset: sp.to}
	}
	// Kafka gets the positions too, only so that its tools can show the delay.
	if cl != nil {
		cl.CommitOffsets(ctx, map[string]map[int32]kgo.EpochOffset{w.Topic: done}, nil)
	}
	return nil
}

// try makes one commit that the catalog accepts only if nobody else has
// committed since t was loaded.
func (w *session) try(ctx context.Context, t *table.Table, moved map[int32]span, data, deletes []ice.DataFile) error {
	tx := t.NewTransaction()
	if err := tx.AssertRefSnapshotID(""); err != nil {
		return err
	}
	at := ice.Properties{}
	for p, sp := range moved {
		at[w.property(p)] = strconv.FormatInt(sp.to, 10)
	}
	if err := tx.SetProperties(at); err != nil {
		return err
	}
	if len(deletes) > 0 {
		if err := tx.NewRowDelta(nil).AddRows(data...).AddDeletes(deletes...).Commit(ctx); err != nil {
			return err
		}
	} else if err := tx.AddDataFiles(ctx, data, nil); err != nil {
		return err
	}
	_, err := tx.Commit(ctx)
	return err
}

// newest keeps the last row of every key.
func newest(sc *ice.Schema, rows []row) ([]row, error) {
	_, keys := keyColumns(sc)
	out, place := rows[:0:0], map[string]int{}
	for _, r := range rows {
		if len(r.cells) != sc.NumFields() {
			return nil, fmt.Errorf("iceberg: Row returned %d values for %d columns", len(r.cells), sc.NumFields())
		}
		var key bytes.Buffer
		for _, c := range keys {
			if r.cells[c] == nil {
				return nil, fmt.Errorf("iceberg: Row returned no value for the key column %q", sc.Field(c).Name)
			}
			// As JSON, so that equal values of different Go types are one key.
			if err := json.NewEncoder(&key).Encode(plain(r.cells[c])); err != nil {
				return nil, err
			}
		}
		if i, ok := place[key.String()]; ok {
			out[i] = r
			continue
		}
		place[key.String()] = len(out)
		out = append(out, r)
	}
	return out, nil
}

func plain(v any) any {
	if t, ok := v.(time.Time); ok {
		return t.UnixNano()
	}
	return v
}

// keyColumns gives the identifier fields: their ids and places in the schema.
func keyColumns(sc *ice.Schema) (ids, at []int) {
	for i, f := range sc.Fields() {
		if slices.Contains(sc.IdentifierFieldIDs, f.ID) {
			ids, at = append(ids, f.ID), append(at, i)
		}
	}
	return
}

// write makes the files for the rows. They are not part of the table yet.
func (w *session) write(ctx context.Context, t *table.Table, rows []row) (data, deletes []ice.DataFile, err error) {
	schema, err := table.SchemaToArrowSchema(t.Schema(), nil, true, false)
	if err != nil {
		return nil, nil, err
	}
	live := make([]row, 0, len(rows))
	for _, r := range rows {
		if !r.gone {
			live = append(live, r)
		}
	}
	if len(live) > 0 {
		for f, err := range table.WriteRecords(ctx, t, schema, batches(schema, live, nil)) {
			if err != nil {
				return nil, nil, fmt.Errorf("iceberg: writing rows: %w", err)
			}
			data = append(data, f)
		}
	}
	if w.Upsert {
		ids, at := keyColumns(t.Schema())
		fields := make([]arrow.Field, len(at))
		for i, c := range at {
			fields[i] = schema.Field(c)
		}
		deletes, err = t.NewTransaction().WriteEqualityDeletes(ctx, ids, batches(arrow.NewSchema(fields, nil), rows, at))
		if err != nil {
			return nil, nil, fmt.Errorf("iceberg: writing deletes: %w", err)
		}
	}
	return data, deletes, nil
}

// batches turns rows into Arrow batches, with only the given columns if any.
func batches(schema *arrow.Schema, rows []row, columns []int) func(func(arrow.RecordBatch, error) bool) {
	return func(yield func(arrow.RecordBatch, error) bool) {
		b := array.NewRecordBuilder(memory.DefaultAllocator, schema)
		defer b.Release()
		for part := range slices.Chunk(rows, 10_000) {
			for _, r := range part {
				cells := r.cells
				if columns != nil {
					cells = make([]any, len(columns))
					for i, c := range columns {
						cells[i] = r.cells[c]
					}
				}
				if len(cells) != schema.NumFields() {
					yield(nil, fmt.Errorf("Row returned %d values for %d columns", len(cells), schema.NumFields()))
					return
				}
				for i, v := range cells {
					if err := put(b.Field(i), v); err != nil {
						yield(nil, fmt.Errorf("column %q: %w", schema.Field(i).Name, err))
						return
					}
				}
			}
			if !yield(b.NewRecordBatch(), nil) {
				return
			}
		}
	}
}

func put(b array.Builder, v any) error {
	switch v := v.(type) {
	case nil:
		b.AppendNull()
		return nil
	case string:
		if b, ok := b.(*array.StringBuilder); ok {
			b.Append(v)
			return nil
		}
		return b.AppendValueFromString(v)
	case []byte:
		switch b := b.(type) {
		case *array.BinaryBuilder:
			b.Append(v)
			return nil
		case *array.StringBuilder:
			b.Append(string(v))
			return nil
		case *array.FixedSizeBinaryBuilder:
			if want := b.Type().(*arrow.FixedSizeBinaryType).ByteWidth; len(v) != want {
				return fmt.Errorf("%d bytes instead of %d", len(v), want)
			}
			b.Append(v)
			return nil
		}
	case time.Time:
		switch b := b.(type) {
		case *array.TimestampBuilder:
			at, err := arrow.TimestampFromTime(v, b.Type().(*arrow.TimestampType).Unit)
			if err == nil {
				b.Append(at)
			}
			return err
		case *array.Date32Builder:
			b.Append(arrow.Date32FromTime(v))
			return nil
		}
	case int64:
		if b, ok := b.(*array.Int64Builder); ok {
			b.Append(v)
			return nil
		}
	case float64:
		if b, ok := b.(*array.Float64Builder); ok {
			b.Append(v)
			return nil
		}
	}
	// Everything else by way of JSON, which checks the type and the range.
	j, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.UnmarshalJSON(slices.Concat([]byte{'['}, j, []byte{']'}))
}
