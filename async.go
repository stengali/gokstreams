package gokstreams

import (
	"context"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Async makes a call that takes time, to a database or another service, without
// holding up the records behind this one: call runs on its own, and Process goes
// on. Once it returns, then gets what it returned and can use the state and send
// results as Process does. Within a partition then runs in the order of the
// records, though others may have been through Process in the meantime. At most
// Config.AsyncCalls calls per partition run at a time.
//
// The results and the position of r are committed together, after then. So a
// commit waits for all calls that are under way: give them a timeout well below
// Config.TxnTimeout. After a crash or an undone transaction the call is made
// again; the service may see it twice, the results count once.
//
// call must not use the Context of Process, only the one it is given. An error
// returned by then is like one of Process.
func Async[T any](c *Context, r *kgo.Record, call func(context.Context) (T, error), then func(c *Context, v T, err error) error) {
	t := c.t
	if t.calling == nil {
		t.calling, t.stopCalls = context.WithCancel(context.Background())
	}
	ctx, cancel := context.WithCancel(c.Context())
	unhook := context.AfterFunc(t.calling, cancel)
	a := &asyncCall{r: r, done: make(chan struct{})}
	var v T
	var err error
	a.then = func(c *Context, _ *kgo.Record) error { return then(c, v, err) }
	t.calls = append(t.calls, a)
	go func() {
		defer close(a.done)
		defer cancel()
		defer unhook()
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("panic: %v", p)
			}
		}()
		v, err = call(ctx)
	}()
}

type asyncCall struct {
	r    *kgo.Record
	done chan struct{}
	then Processor
}

// answers runs then for calls that are done, in order, and waits until no more
// than most of them are under way.
func (m *member) answers(ctx context.Context, t *task, most int) error {
	for len(t.calls) > 0 {
		a := t.calls[0]
		if len(t.calls) > most {
			select {
			case <-a.done:
			case <-ctx.Done():
				return fmt.Errorf("waiting for an Async call of %s/%d@%d: %w", a.r.Topic, a.r.Partition, a.r.Offset, ctx.Err())
			}
		} else {
			select {
			case <-a.done:
			default:
				return nil
			}
		}
		t.calls[0] = nil
		t.calls = t.calls[1:]
		if err := m.try(a.then, &Context{t, m, a.r.Timestamp, a.r.Context}, a.r); err == errUndo {
			return err
		} else if err != nil {
			return fmt.Errorf("process %s/%d@%d: %w", a.r.Topic, a.r.Partition, a.r.Offset, err)
		}
	}
	return nil
}

// hangUp gives up the calls under way.
func (t *task) hangUp() {
	if t.stopCalls != nil {
		t.stopCalls()
	}
	t.calls, t.calling, t.stopCalls = nil, nil, nil
}
