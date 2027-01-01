package iceberg

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/catalog"
	sqlcat "github.com/apache/iceberg-go/catalog/sql"
	"github.com/apache/iceberg-go/table"
	"github.com/uptrace/bun/driver/sqliteshim"
)

func newTable(t *testing.T, sc *ice.Schema, opts ...catalog.CreateTableOpt) func(context.Context) (*table.Table, error) {
	t.Helper()
	db, err := sql.Open(sqliteshim.ShimName, "file:"+t.TempDir()+"/c.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	c, err := sqlcat.NewCatalog(t.Context(), "t", db, sqlcat.SQLite, ice.Properties{
		"init_catalog_tables": "true", "warehouse": "file://" + t.TempDir()})
	if err != nil {
		t.Fatal(err)
	}
	c.CreateNamespace(t.Context(), catalog.ToIdentifier("n"), nil)
	id := catalog.ToIdentifier("n", "t")
	if _, err := c.CreateTable(t.Context(), id, sc, opts...); err != nil {
		t.Fatal(err)
	}
	return func(ctx context.Context) (*table.Table, error) { return c.LoadTable(ctx, id) }
}

func rows(t *testing.T, load func(context.Context) (*table.Table, error)) []string {
	t.Helper()
	tb, err := load(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	a, err := tb.Scan().ToArrowTable(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Release()
	out := make([]string, a.NumRows())
	for c := range int(a.NumCols()) {
		i := 0
		for _, ch := range a.Column(c).Data().Chunks() {
			for j := range ch.Len() {
				out[i] += ch.ValueStr(j) + " "
				i++
			}
		}
	}
	slices.Sort(out)
	return out
}

func TestEveryType(t *testing.T) {
	dec, err := ice.DecimalTypeOf(10, 2)
	if err != nil {
		t.Fatal(err)
	}
	types := []ice.Type{ice.PrimitiveTypes.Bool, ice.PrimitiveTypes.Int32, ice.PrimitiveTypes.Int64,
		ice.PrimitiveTypes.Float32, ice.PrimitiveTypes.Float64, dec, ice.PrimitiveTypes.Date,
		ice.PrimitiveTypes.TimestampTz, ice.PrimitiveTypes.String, ice.PrimitiveTypes.Binary, ice.PrimitiveTypes.UUID,
		&ice.ListType{ElementID: 100, Element: ice.PrimitiveTypes.String}}
	var fs []ice.NestedField
	for i, ty := range types {
		fs = append(fs, ice.NestedField{ID: i + 1, Name: fmt.Sprint("c", i), Type: ty})
	}
	load := newTable(t, ice.NewSchema(0, fs...))
	w := &session{Sink: Sink{Name: "x", Topic: "y", Load: load, Logf: t.Logf}, spans: map[int32]*span{0: {0, 1}}}
	at := time.Date(2026, 12, 31, 23, 59, 58, 0, time.UTC)
	w.rows = []row{{cells: []any{true, 7, int64(1) << 60, 1.5, 2.5, "12.34", at, at, "text", []byte("ab"),
		"f81d4fae-7dec-11d0-a765-00a0c91e6bf6", []string{"p", "q"}}}, {cells: make([]any, len(types))}}
	if err := w.commit(t.Context(), nil); err != nil {
		t.Fatal(err)
	}
	got := strings.Join(rows(t, load), "\n")
	t.Log(got)
	for _, want := range []string{"true 7 1152921504606846976 1.5 2.5 12.34 2026-12-31 2026-12-31", "f81d4fae", `["p","q"]`} {
		if !strings.Contains(got, want) {
			t.Errorf("no %q", want)
		}
	}
	// A value that doesn't fit is an error, not a wrong number.
	w.spans[0].to, w.rows = 2, []row{{cells: append([]any{true, int64(1) << 40}, make([]any, len(types)-2)...)}}
	if err := w.commit(t.Context(), nil); err == nil {
		t.Error("a number too large for the column went in")
	}
}

// Two workers believe they own the same partition.
func TestSecondOwnerIsRefused(t *testing.T) {
	load := newTable(t, ice.NewSchemaWithIdentifiers(0, []int{1},
		ice.NestedField{ID: 1, Name: "k", Type: ice.PrimitiveTypes.String, Required: true},
		ice.NestedField{ID: 2, Name: "v", Type: ice.PrimitiveTypes.Int64}),
		catalog.WithProperties(ice.Properties{"format-version": "2"}))
	s := Sink{Name: "x", Topic: "y", Load: load, Upsert: true, Logf: t.Logf}
	put := func(from, to int64, rows ...row) error {
		return (&session{Sink: s, rows: rows, spans: map[int32]*span{0: {from, to}}}).commit(t.Context(), nil)
	}
	if err := put(0, 3, row{cells: []any{"a", 1}}, row{cells: []any{"b", 1}}, row{cells: []any{"a", 2}}); err != nil {
		t.Fatal(err)
	}
	if err := put(0, 2, row{cells: []any{"a", 1}}, row{cells: []any{"b", 1}}); err != errAgain {
		t.Fatal("the late worker got", err)
	}
	if err := put(3, 5, row{cells: []any{"b", nil}, gone: true}, row{cells: []any{"c", 9}}); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(rows(t, load), "|"); got != "a 2 |c 9 " {
		t.Fatal(got)
	}
}
