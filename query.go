package gokstreams

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// App is a program that can be asked about its state while it runs, from an
// HTTP handler, say.
//
// Every process answers for the keys it looks after. With Config.Endpoint set,
// the processes know of each other who has which, so that the one that was asked
// can pass the question on.
type App struct {
	cfg   Config
	id    string // of this process, among those of the group
	stats stats

	mu         sync.RWMutex
	tasks      map[int32]*task
	partitions int              // of the inputs, 0 until known
	elsewhere  map[int32]string // partition -> endpoint, as Kafka last told us
}

// New prepares a program. Nothing happens until its Run is called.
func New(cfg Config) *App {
	return &App{cfg: cfg, id: uuid(), tasks: map[int32]*task{}, elsewhere: map[int32]string{}}
}

// NotHere says that this process does not have the state that was asked for.
type NotHere struct {
	// Endpoint is the Config.Endpoint of the process that has it, or empty if
	// that is not known, as for a moment after a process has come or gone.
	Endpoint string
}

func (e *NotHere) Error() string {
	if e.Endpoint == "" {
		return "gokstreams: this state is on the move, try again in a moment"
	}
	return "gokstreams: this state is at " + e.Endpoint
}

// View is a look at the state of one partition, as it was at one moment.
type View struct {
	Partition int32
	stores    map[string]*store
	snap      *pebble.Snapshot
}

// View shows the state that goes with key, which must be the key that the input
// records had, or that was given to Regroup. If another process has it, the
// error is a *NotHere. An error of fn is returned as it is.
//
// fn sees only what has been committed, and all of it as of the same moment.
// The partition cannot move to another process until fn returns, so it must be
// quick. A process that is cut off from Kafka can answer with old state until it
// notices.
func (a *App) View(key []byte, fn func(*View) error) error {
	a.mu.RLock()
	n := a.partitions
	a.mu.RUnlock()
	if n == 0 {
		return &NotHere{}
	}
	p := int32(newPartitioner().ForTopic("").Partition(&kgo.Record{Key: key, Partition: byKey}, n))
	return a.view(p, fn)
}

// Each shows the state of every partition that this process has, one after the
// other.
func (a *App) Each(fn func(*View) error) error {
	a.mu.RLock()
	var ps []int32
	for p := range a.tasks {
		ps = append(ps, p)
	}
	a.mu.RUnlock()
	for _, p := range ps {
		var moved *NotHere
		if err := a.view(p, fn); err != nil && !errors.As(err, &moved) {
			return err
		}
	}
	return nil
}

// Endpoints returns the endpoints of all other processes that have state.
func (a *App) Endpoints() []string {
	a.mu.RLock()
	defer a.mu.RUnlock()
	seen := map[string]bool{a.cfg.Endpoint: true}
	var out []string
	for _, e := range a.elsewhere {
		if !seen[e] {
			seen[e] = true
			out = append(out, e)
		}
	}
	return out
}

func (a *App) view(p int32, fn func(*View) error) error {
	a.mu.RLock()
	t := a.tasks[p]
	if t == nil {
		e := &NotHere{}
		if other := a.elsewhere[p]; other != a.cfg.Endpoint {
			e.Endpoint = other
		}
		a.mu.RUnlock()
		return e
	}
	t.views.Add(1)
	t.applying.RLock()
	v := &View{Partition: p, stores: t.stores, snap: t.disk.db.NewSnapshot()}
	t.applying.RUnlock()
	a.mu.RUnlock()
	defer t.views.Done()
	defer v.snap.Close()
	return fn(v)
}

// show and hide say which tasks can be asked.
func (a *App) show(t *task) {
	a.mu.Lock()
	a.tasks[t.partition] = t
	a.mu.Unlock()
}

func (a *App) hide(t *task) {
	a.mu.Lock()
	if a.tasks[t.partition] == t {
		delete(a.tasks, t.partition)
	}
	a.mu.Unlock()
	t.views.Wait()
}

func (a *App) learn(partitions int) {
	a.mu.Lock()
	a.partitions = partitions
	a.mu.Unlock()
}

func (v *View) disk() *disk { return &disk{r: v.snap} }

func (v *View) store(name string) (*store, error) {
	s, ok := v.stores[name]
	if !ok {
		return nil, fmt.Errorf("gokstreams: store %s is not listed in Config.Stores", name)
	}
	return &store{d: v.disk(), prefix: s.prefix}, nil
}

// Get returns the value of key in the named store, or nil.
func (v *View) Get(store string, key []byte) ([]byte, error) {
	s, err := v.store(store)
	if err != nil {
		return nil, err
	}
	b := s.get(key)
	return b, s.d.err
}

// Range calls fn for the keys from <= key < to of the named store, in order.
func (v *View) Range(store string, from, to []byte, fn func(key, value []byte) error) error {
	s, err := v.store(store)
	if err != nil {
		return err
	}
	return s.scan(from, to, fn)
}

// Look returns a copy of the object for key as it was last committed, and false
// if there is none.
func (k *Object[T]) Look(v *View, key []byte) (T, bool, error) {
	var none T
	s, err := v.store(k.Store)
	if err != nil {
		return none, false, err
	}
	b, err := s.load(string(key))
	if b == nil || err != nil {
		return none, false, err
	}
	o, err := k.Decode(b)
	return o, err == nil, err
}

// Look calls fn with a copy of each open window of key, oldest first.
func (w *Windowed[T]) Look(v *View, key []byte, fn func(Window, T) error) error {
	s, err := v.store(w.Object.Store)
	if err != nil {
		return err
	}
	starts, err := s.windowStarts()
	if err != nil {
		return err
	}
	for _, start := range starts {
		o, ok, err := w.Object.Look(v, windowKey(start, key))
		if err != nil {
			return err
		}
		if ok {
			if err := fn(window(start, w.Size.Milliseconds()), o); err != nil {
				return err
			}
		}
	}
	return nil
}

// Look calls fn with a copy of each open session of key, oldest first.
func (w *Sessions[T]) Look(v *View, key []byte, fn func(Window, T) error) error {
	return v.Range(w.Object.Store, sessionKey('s', key, 0), sessionKey('s', key, 1<<62), func(k, end []byte) error {
		start := bigEndian(k[len(k)-8:])
		o, ok, err := w.Object.Look(v, sessionKey('o', key, start))
		if err != nil || !ok {
			return err
		}
		return fn(window(start, bigEndian(end)-start), o)
	})
}

// Ready waits until this process can answer for at least one partition.
func (a *App) Ready(ctx context.Context) error {
	for {
		a.mu.RLock()
		n := len(a.tasks)
		a.mu.RUnlock()
		if n > 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(50 * time.Millisecond):
		}
	}
}

// heard notes who has which partition.
func (a *App) heard(cfg *Config, resp *kmsg.StreamsGroupHeartbeatResponse) {
	where := map[int32]string{}
	for _, e := range resp.PartitionsByUserEndpoint {
		at := net.JoinHostPort(e.UserEndpoint.Host, strconv.Itoa(int(e.UserEndpoint.Port)))
		for _, t := range e.ActivePartitions {
			if t.Topic == cfg.inputs[0] {
				for _, p := range t.Partitions {
					where[p] = at
				}
			}
		}
	}
	a.mu.Lock()
	a.elsewhere = where
	a.mu.Unlock()
}
