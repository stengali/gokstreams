package gokstreams

import (
	"fmt"
	"maps"
	"math/rand/v2"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Random changes of two tables, and after each one the results so far must be
// those of a join by hand.
func TestTables(t *testing.T) {
	for kind := range 6 {
		keepLeft, keepRight, foreign := kind&1 != 0, kind&2 != 0, kind >= 4
		t.Run(fmt.Sprintf("left=%v right=%v foreign=%v", keepLeft, keepRight, foreign), func(t *testing.T) {
			changed := func(c *Context, key, l, r []byte) error {
				if l == nil && r == nil {
					c.Emit("out", key, nil)
					return nil
				}
				c.Emit("out", key, fmt.Appendf(nil, "%q %q", l, r))
				return nil
			}
			cfg := Config{App: "a", Inputs: []string{"l", "r"}, Stores: []string{"s"}}
			if foreign {
				j := &JoinForeign{Name: "j", Left: "l", Right: "r", Store: "s", KeepLeft: keepLeft, Changed: changed,
					Key: func(_, v []byte) ([]byte, error) {
						if v[0] == '-' {
							return nil, nil
						}
						return v[:1], nil
					}}
				cfg.Process, cfg.Regroup = j.Process, j.Steps()
			} else {
				cfg.Process = (&JoinTables{Left: "l", Right: "r", Store: "s", KeepLeft: keepLeft, KeepRight: keepRight, Changed: changed}).Process
			}
			k, err := NewTester(cfg, 3)
			if err != nil {
				t.Fatal(err)
			}
			defer k.Close()
			tables := map[string]map[string]string{"l": {}, "r": {}}
			got := map[string]string{}
			for i := range 1500 {
				topic := []string{"l", "r"}[rand.IntN(2)]
				key, value := fmt.Sprint(rand.IntN(8)), fmt.Sprintf("%c%d", "01234567-"[rand.IntN(9)], i)
				r := &kgo.Record{Topic: topic, Key: []byte(key), Value: []byte(value)}
				tables[topic][key] = value
				if rand.IntN(4) == 0 {
					r.Value = nil
					delete(tables[topic], key)
				}
				if err := k.Send(r); err != nil {
					t.Fatal(err)
				}
				if i%100 == 0 {
					if err := k.Restart(); err != nil {
						t.Fatal(err)
					}
				}
				for _, o := range k.Read("out") {
					if got[string(o.Key)] = string(o.Value); o.Value == nil {
						delete(got, string(o.Key))
					}
				}
				want := map[string]string{}
				for lk, l := range tables["l"] {
					name := lk
					if foreign {
						name = l[:1]
					}
					if r, ok := tables["r"][name]; ok || keepLeft {
						want[lk] = fmt.Sprintf("%q %q", l, r)
					}
				}
				for rk, r := range tables["r"] {
					if _, ok := tables["l"][rk]; !ok && keepRight && !foreign {
						want[rk] = fmt.Sprintf("%q %q", "", r)
					}
				}
				if !maps.Equal(got, want) {
					t.Fatalf("after %d changes\ngot  %v\nwant %v", i+1, got, want)
				}
			}
		})
	}
}
