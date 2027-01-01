package gokstreams

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Codec turns values of a type into bytes and back. JSON is one; the module
// github.com/stengali/gokstreams/registry has Avro, Protobuf and JSON with
// schemas.
type Codec[T any] struct {
	Encode func(T) ([]byte, error)
	Decode func([]byte) (T, error)
}

// JSON is the Codec of encoding/json.
func JSON[T any]() Codec[T] {
	return Codec[T]{
		Encode: func(v T) ([]byte, error) { return json.Marshal(v) },
		Decode: func(b []byte) (v T, err error) { return v, json.Unmarshal(b, &v) },
	}
}

// ErrTryAgain, wrapped in an error of a Processor, says that the record is not to
// blame: it does not go to Config.DeadLetter, the worker starts over and meets
// it again.
var ErrTryAgain = errors.New("not the fault of the record")

// Typed is a Processor that gets the decoded value of each record. A record whose
// value cannot be decoded goes to Config.DeadLetter if there is one, without the
// cost of undoing anything.
func Typed[T any](codec Codec[T], fn func(c *Context, r *kgo.Record, v T) error) Processor {
	return func(c *Context, r *kgo.Record) error {
		v, err := codec.Decode(r.Value)
		if err != nil {
			err = fmt.Errorf("decode value: %w", err)
			if c.m.cfg.DeadLetter != "" && !errors.Is(err, ErrTryAgain) {
				c.DeadLetter(r, err)
				return nil
			}
			return err
		}
		return fn(c, r, v)
	}
}

// Emit is Context.Emit for a value that has to be encoded.
func (k Codec[T]) Emit(c *Context, topic string, key []byte, v T) error {
	b, err := k.Encode(v)
	if err != nil {
		return fmt.Errorf("encode value for %s: %w", topic, err)
	}
	c.Emit(topic, key, b)
	return nil
}

// Table is a store with values of one type. Unlike with Object, a change is made
// with Put, not in place. It suits small values.
type Table[T any] struct {
	Store string
	Codec Codec[T]
}

func (t *Table[T]) decode(key, b []byte) (v T, ok bool, err error) {
	if b == nil {
		return v, false, nil
	}
	if v, err = t.Codec.Decode(b); err != nil {
		return v, false, fmt.Errorf("store %s, key %q: %w", t.Store, key, err)
	}
	return v, true, nil
}

// Get returns the value of key, and false if there is none.
func (t *Table[T]) Get(c *Context, key []byte) (T, bool, error) {
	return t.decode(key, c.Get(t.Store, key))
}

// Put sets the value of key.
func (t *Table[T]) Put(c *Context, key []byte, v T) error {
	b, err := t.Codec.Encode(v)
	if err != nil {
		return fmt.Errorf("store %s, key %q: %w", t.Store, key, err)
	}
	if b == nil {
		b = []byte{}
	}
	c.Put(t.Store, key, b)
	return nil
}

// Delete removes key.
func (t *Table[T]) Delete(c *Context, key []byte) { c.Put(t.Store, key, nil) }

// Look is Get from outside, see App.View.
func (t *Table[T]) Look(v *View, key []byte) (T, bool, error) {
	b, err := v.Get(t.Store, key)
	if err != nil {
		var none T
		return none, false, err
	}
	return t.decode(key, b)
}
