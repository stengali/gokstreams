package pattern

import (
	"bufio"
	"cmp"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stengali/gokstreams"
	"github.com/twmb/franz-go/pkg/kgo"
)

// A scase is a pattern over letters, one event a second, and its inputs. Flink has
// the same in compare/flink.
type scase struct {
	Steps   []sstep  `json:"steps"`
	Absent  string   `json:"absent"`
	Within  int      `json:"within"`
	Overlap int      `json:"overlap"`
	Inputs  []string `json:"inputs"`
	Flink   []string `json:"flink,omitempty"` // matches per input
}

type sstep struct {
	Fits     string `json:"fits"`
	Min      int    `json:"min"`
	Max      int    `json:"max"`
	Optional bool   `json:"optional"`
	Greedy   bool   `json:"greedy"`
	Until    string `json:"until"`
	After    Gap    `json:"after"`
	Between  Gap    `json:"between"`
	Without  string `json:"without"`
}

func fits(letters string) func(string, *Match[string]) bool {
	if letters == "" {
		return nil
	}
	return func(e string, _ *Match[string]) bool { return strings.Contains(letters, e) }
}

func (s *scase) pattern() Pattern[string] {
	p := Pattern[string]{Within: time.Duration(s.Within) * time.Second, Absent: fits(s.Absent), Overlap: Overlap(s.Overlap)}
	for i, t := range s.Steps {
		p.Steps = append(p.Steps, Step[string]{Name: fmt.Sprint(i), Where: fits(t.Fits), Min: t.Min, Max: t.Max,
			Optional: t.Optional, Greedy: t.Greedy, Until: fits(t.Until), After: t.After, Between: t.Between, Without: fits(t.Without)})
	}
	return p
}

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// run gives the matches per input, each as step@position. The events get there
// out of order, and the program is restarted now and then.
func run(t testing.TB, s *scase, shuffle bool) []string {
	t.Helper()
	d := Detector[string]{Store: "s", Pattern: s.pattern(), Grace: 3 * time.Second,
		Decode: func(b []byte) (string, error) { return string(b), nil },
		Found: func(c *gokstreams.Context, key []byte, m *Match[string]) error {
			var out []string
			m.Each(func(step string, e *Event[string]) {
				out = append(out, fmt.Sprintf("%s@%d", step, int(e.Time.Sub(start).Seconds())))
			})
			c.Emit("out", key, []byte(strings.Join(out, " ")))
			return nil
		},
		Late: func(c *gokstreams.Context, r *kgo.Record) { t.Errorf("late: %v", r.Timestamp) },
	}
	k, err := gokstreams.NewTester(gokstreams.Config{App: "p", Inputs: []string{"in"}, Stores: []string{"s"},
		Process: func(c *gokstreams.Context, r *kgo.Record) error { return d.Add(c, r, r.Key) }}, 1)
	if err != nil {
		t.Fatal(err)
	}
	defer k.Close()
	var all []*kgo.Record
	for i, in := range s.Inputs {
		for j, l := range in {
			all = append(all, &kgo.Record{Topic: "in", Key: []byte(fmt.Sprint(i)), Value: []byte(string(l)), Timestamp: start.Add(time.Duration(j) * time.Second)})
		}
	}
	rank := map[*kgo.Record]float64{}
	for _, r := range all {
		rank[r] = r.Timestamp.Sub(start).Seconds()
		if shuffle {
			rank[r] += rand.Float64() * 2.9
		}
	}
	slices.SortStableFunc(all, func(a, b *kgo.Record) int {
		if rank[a] < rank[b] {
			return -1
		} else if rank[a] > rank[b] {
			return 1
		}
		return 0
	})
	all = append(all, &kgo.Record{Topic: "in", Key: []byte("end"), Value: []byte("-"), Timestamp: start.Add(time.Hour)})
	for i, r := range all {
		if err := k.Send(r); err != nil {
			t.Fatal(err)
		}
		if shuffle && i%50 == 49 {
			if err := k.Restart(); err != nil {
				t.Fatal(err)
			}
		}
	}
	got := make([][]string, len(s.Inputs))
	for _, r := range k.Read("out") {
		var i int
		fmt.Sscan(string(r.Key), &i)
		got[i] = append(got[i], string(r.Value))
	}
	out := make([]string, len(got))
	for i, g := range got {
		slices.Sort(g)
		out[i] = strings.Join(g, ",")
	}
	return out
}

func random() *scase {
	set := func(n int) string {
		l := []byte("abcd")
		rand.Shuffle(4, func(i, j int) { l[i], l[j] = l[j], l[i] })
		return string(l[:n])
	}
	s := &scase{Within: 3 + rand.IntN(8), Overlap: max(0, rand.IntN(5)-2)}
	steps := 1 + rand.IntN(4)
	for i := range steps {
		t := sstep{Fits: set(1 + rand.IntN(5)/3), Min: 1, Max: 1, After: Gap(rand.IntN(3))}
		switch rand.IntN(4) {
		case 0:
			t.Max = Many
			if rand.IntN(3) == 0 {
				t.Until = set(1)
			}
		case 1:
			t.Min = 1 + rand.IntN(2)
			t.Max = t.Min + rand.IntN(2)
		}
		t.Between = Gap(rand.IntN(3))
		t.Greedy = t.Max != 1 && i < steps-1 && rand.IntN(3) == 0
		t.Optional = rand.IntN(4) == 0 && steps > 1
		if i == 0 {
			t.After = 0
		} else if !s.Steps[i-1].Optional && t.After != Adjacent && rand.IntN(4) == 0 {
			for t.Without = set(1); strings.Contains(t.Fits, t.Without); {
				t.Without = set(1)
			}
		}
		s.Steps = append(s.Steps, t)
	}
	if !s.Steps[steps-1].Optional && rand.IntN(6) == 0 {
		for s.Absent = set(1); strings.Contains(s.Steps[steps-1].Fits, s.Absent); {
			s.Absent = set(1)
		}
	}
	for range 25 {
		b := make([]byte, 4+rand.IntN(9))
		for i := range b {
			b[i] = "abcd"[rand.IntN(4)]
		}
		s.Inputs = append(s.Inputs, string(b))
	}
	return s
}

// TestFlink compares with the answers that Flink CEP gave, in testdata. To make
// new ones see compare/flink/README.md.
func TestFlink(t *testing.T) {
	if f := os.Getenv("GOKSTREAMS_NEW_PATTERNS"); f != "" {
		w, err := os.Create(f)
		if err != nil {
			t.Fatal(err)
		}
		defer w.Close()
		for n := 0; n < 400; {
			s := random()
			if p := s.pattern(); p.check() == nil {
				json.NewEncoder(w).Encode(s)
				n++
			}
		}
		return
	}
	f, err := os.Open("testdata/flink.jsonl.gz")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	patterns, matches, same, other := 0, 0, 0, map[string]int{}
	lines := bufio.NewScanner(z)
	lines.Buffer(nil, 64<<20)
	for lines.Scan() {
		var s scase
		if err := json.Unmarshal(lines.Bytes(), &s); err != nil {
			t.Fatal(err)
		}
		patterns++
		equal := true
		for i, got := range run(t, &s, true) {
			if s.Flink[i] != "" {
				matches += 1 + strings.Count(s.Flink[i], ",")
			}
			if got == s.Flink[i] {
				continue
			}
			equal = false
			if why := s.mayDiffer(); why != "" {
				other[why]++
				break
			}
			b, _ := json.Marshal(s.Steps)
			t.Errorf("line %d: %s absent=%q within=%d overlap=%d\ninput %s\nflink %s\nhere  %s", patterns, b, s.Absent, s.Within, s.Overlap, s.Inputs[i], s.Flink[i], got)
			break
		}
		if equal {
			same++
		}
	}
	t.Logf("%d patterns, %d matches in Flink; %d patterns the same; the others: %v", patterns, matches, same, other)
}

// mayDiffer names what in a pattern Flink is known to treat differently. For
// each of these TestByRule shows that we do as documented.
func (s *scase) mayDiffer() string {
	several, optional := false, false
	for i, t := range s.Steps {
		if t.Greedy {
			return "Greedy" // Flink still refuses to go on when the step is full or broken off
		}
		if t.Without != "" {
			if several {
				return "Without" // in Flink it also looks between the events of steps before it
			}
			for _, u := range s.Steps[i:] { // or refuses events that a later step takes
				if t.Optional && strings.Contains(u.Fits, t.Without) {
					return "Without"
				}
			}
		}
		several = several || t.Max != 1
		optional = optional || t.Optional
	}
	switch {
	case s.Absent != "" && s.Steps[len(s.Steps)-1].Max != 1:
		return "Absent" // as with Without
	case s.Overlap != 0 && optional:
		return "Overlap" // another choice among matches with the same start and end
	}
	return ""
}

// byRule finds the matches by trying all sequences of events and testing each
// against the rules as they are written down, without looking at how Pattern
// does it.
func byRule(s *scase, in string) string {
	has := func(set string, i int) bool { return set != "" && strings.Contains(set, in[i:i+1]) }
	type pick struct{ step, at int }
	fine := func(m []pick) bool { // may the last one follow the others?
		cur := m[len(m)-1]
		c := s.Steps[cur.step]
		if !has(c.Fits, cur.at) || has(c.Until, cur.at) {
			return false
		}
		prev, n := pick{-1, cur.at - 1}, 0
		if len(m) > 1 {
			prev = m[len(m)-2]
			for _, p := range m[:len(m)-1] {
				if p.step == prev.step {
					n++
				}
			}
			p := s.Steps[prev.step]
			if cur.at-m[0].at >= s.Within {
				return false
			}
			if cur.step == prev.step && p.Max != Many && n+1 > max(p.Max, 1) || cur.step != prev.step && n < p.Min {
				return false
			}
		}
		gap := c.After
		if cur.step == prev.step {
			gap = c.Between
		}
		for k := prev.step + 1; k < cur.step; k++ {
			if !s.Steps[k].Optional {
				return false
			}
		}
		for g := prev.at + 1; g < cur.at; g++ {
			if gap == Adjacent || gap == Skip && has(c.Fits, g) || cur.step == prev.step && has(c.Until, g) {
				return false
			}
			for k := prev.step + 1; k <= cur.step; k++ {
				if has(s.Steps[k].Without, g) {
					return false
				}
			}
		}
		// No greedy step on the way could have had one of these.
		for k := max(prev.step, 0); k < cur.step; k++ {
			g := s.Steps[k]
			link, over := g.After, false
			if k == prev.step {
				link = g.Between
				over = g.Max != Many && n >= g.Max
			}
			for i := prev.at + 1; i <= cur.at && g.Greedy; i++ {
				if has(g.Until, i) {
					over = over || k == prev.step
				} else if !over && has(g.Fits, i) && (link != Adjacent || i == prev.at+1) {
					return false
				}
			}
		}
		return true
	}
	type match struct {
		m     []pick
		ready int
	}
	var all []match
	var try func(m []pick)
	try = func(m []pick) {
		from, step := 0, 0
		if len(m) > 0 {
			last := m[len(m)-1]
			from, step = last.at+1, last.step
			n := 0
			for _, p := range m {
				if p.step == step {
					n++
				}
			}
			done := n >= s.Steps[step].Min
			for _, t := range s.Steps[step+1:] {
				done = done && t.Optional
			}
			ready := last.at
			if s.Absent != "" {
				ready = m[0].at + s.Within
				for i := from; i < min(ready, len(in)); i++ {
					done = done && !has(s.Absent, i)
				}
			}
			if done {
				all = append(all, match{slices.Clone(m), ready})
			}
		}
		for at := from; at < len(in); at++ {
			for k := step; k < len(s.Steps); k++ {
				if next := append(slices.Clip(m), pick{k, at}); fine(next) {
					try(next)
				}
			}
		}
	}
	try(nil)
	slices.SortStableFunc(all, func(a, b match) int {
		return cmp.Or(a.ready-b.ready, a.m[0].at-b.m[0].at, len(b.m)-len(a.m), slices.CompareFunc(a.m, b.m, func(a, b pick) int {
			return cmp.Or(a.at-b.at, a.step-b.step)
		}))
	})
	var out []string
	first, last := map[int]bool{}, -1
	for _, a := range all {
		if s.Overlap == int(OnePerStart) && first[a.m[0].at] || s.Overlap == int(None) && a.m[0].at <= last {
			continue
		}
		first[a.m[0].at], last = true, a.m[len(a.m)-1].at
		var b []string
		for _, p := range a.m {
			b = append(b, fmt.Sprintf("%d@%d", p.step, p.at))
		}
		out = append(out, strings.Join(b, " "))
	}
	slices.Sort(out)
	return strings.Join(out, ",")
}

func TestByRule(t *testing.T) {
	matches, n := 0, 0
	for end := time.Now().Add(3 * time.Second); time.Now().Before(end); {
		s := random()
		if p := s.pattern(); p.check() != nil {
			continue
		}
		n++
		for i, got := range run(t, s, true) {
			want := byRule(s, s.Inputs[i])
			if want != "" {
				matches += 1 + strings.Count(want, ",")
			}
			if got != want {
				b, _ := json.Marshal(s.Steps)
				t.Fatalf("line %d: %s absent=%q within=%d overlap=%d\ninput %s\nrules %s\nhere  %s", n, b, s.Absent, s.Within, s.Overlap, s.Inputs[i], want, got)
			}
		}
	}
	t.Logf("%d patterns, %d matches", n, matches)
}
