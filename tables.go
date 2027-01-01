package gokstreams

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"

	"github.com/twmb/franz-go/pkg/kgo"
)

// JoinTables keeps the join of two tables up to date: of two topics whose records
// each replace the one before with the same key, and delete it if they have no
// value. Records with the same key must be in the same partition number of both.
type JoinTables struct {
	Left, Right string // topics
	Store       string // used for this only
	// KeepLeft and KeepRight have a result for rows that are in that table only,
	// too. SQL calls one of them a left or right join, and both a full outer join.
	KeepLeft, KeepRight bool
	// Changed is called with the two rows of a key each time one of them is
	// written. The one that is missing is nil. Both are nil if there is no result
	// for the key any more.
	Changed func(c *Context, key, left, right []byte) error
}

// Process is a Processor for the two topics.
func (j *JoinTables) Process(c *Context, r *kgo.Record) error {
	sides := [2]byte{'l', 'r'}
	side := 0
	switch r.Topic {
	case j.Left:
	case j.Right:
		side = 1
	default:
		return fmt.Errorf("topic %s is not part of this join", r.Topic)
	}
	var rows [2][]byte
	for i, letter := range sides {
		rows[i] = c.Get(j.Store, append([]byte{letter}, r.Key...))
	}
	shown := func() bool {
		l, r := rows[0] != nil, rows[1] != nil
		return l && r || l && j.KeepLeft || r && j.KeepRight
	}
	had := shown()
	if r.Value != nil || rows[side] != nil {
		c.Put(j.Store, append([]byte{sides[side]}, r.Key...), r.Value)
	}
	rows[side] = r.Value
	switch {
	case shown():
		return j.Changed(c, r.Key, rows[0], rows[1])
	case had:
		return j.Changed(c, r.Key, nil, nil)
	}
	return nil
}

// JoinForeign keeps the join of two tables up to date in which a row of the left
// one names a row of the right one: orders and their customers, say. A change of
// a customer changes the results of all their orders.
//
// The rows meet on the worker that has the customer, so this needs two steps of
// Config.Regroup. Results can come a moment after the change, but always in the
// right order for one left key: a result that a newer change has overtaken is
// dropped.
type JoinForeign struct {
	// Name tells the regroup steps of several joins apart.
	Name        string
	Left, Right string // topics
	Store       string // used for this only
	// Key gives the key of the right row that a left row names, nil if none.
	Key func(key, left []byte) ([]byte, error)
	// KeepLeft has a result for left rows without a right one, too.
	KeepLeft bool
	// Changed is called with a left key and the two rows when the result may have
	// changed. Right is nil if it is missing. Both are nil if there is no result
	// for the key any more.
	Changed func(c *Context, key, left, right []byte) error
}

// The store holds, where the left row is, 'l' and its key -> leftRow; and where
// the right row is, 'r' and its key -> the row, and 's', both keys -> the version
// of the left row, which asks to hear about changes.
//
// The version is what makes overtaken answers known: it changes with every
// change of the left row, and answers repeat the one they are for.
type leftRow struct {
	shown   bool // there is a result
	version uint64
	foreign []byte // nil if none
	value   []byte
}

func (l *leftRow) bytes() []byte {
	flags := byte(0)
	if l.shown {
		flags |= 1
	}
	if l.foreign != nil {
		flags |= 2
	}
	b := binary.BigEndian.AppendUint64([]byte{flags}, l.version)
	b = binary.BigEndian.AppendUint32(b, uint32(len(l.foreign)))
	return append(append(b, l.foreign...), l.value...)
}

var errJoinState = errors.New("the saved state is not that of this join")

func readLeftRow(b []byte) (*leftRow, error) {
	if b == nil {
		return nil, nil
	}
	if len(b) < 13 || uint64(len(b)) < 13+uint64(binary.BigEndian.Uint32(b[9:])) {
		return nil, errJoinState
	}
	end := 13 + binary.BigEndian.Uint32(b[9:])
	l := &leftRow{shown: b[0]&1 != 0, version: binary.BigEndian.Uint64(b[1:]), value: b[end:]}
	if b[0]&2 != 0 {
		l.foreign = b[13:end]
	}
	return l, nil
}

const (
	askMore = iota // tell me now, and whenever the row changes
	askNoMore
)

func (j *JoinForeign) ask(c *Context, foreign []byte, what byte, version uint64, key []byte) {
	c.Regroup(j.Name+"-ask", foreign, append(binary.BigEndian.AppendUint64([]byte{what}, version), key...))
}

// Steps are to be in Config.Regroup, which can have others as well.
func (j *JoinForeign) Steps() map[string]Processor {
	return map[string]Processor{j.Name + "-ask": j.asked, j.Name + "-answer": j.answered}
}

// Process is a Processor for the two topics.
func (j *JoinForeign) Process(c *Context, r *kgo.Record) error {
	switch r.Topic {
	case j.Left:
		return j.left(c, r)
	case j.Right:
		return j.right(c, r)
	}
	return fmt.Errorf("topic %s is not part of this join", r.Topic)
}

func (j *JoinForeign) left(c *Context, r *kgo.Record) error {
	place := append([]byte{'l'}, r.Key...)
	old, err := readLeftRow(c.Get(j.Store, place))
	if err != nil {
		return err
	}
	now := leftRow{version: uint64(r.Offset) + 1, value: r.Value}
	if r.Value != nil {
		if now.foreign, err = j.Key(r.Key, r.Value); err != nil {
			return err
		}
	}
	if old != nil {
		now.shown = old.shown
		if old.foreign != nil && (now.foreign == nil || !bytes.Equal(old.foreign, now.foreign)) {
			j.ask(c, old.foreign, askNoMore, now.version, r.Key)
		}
	}
	if now.foreign != nil {
		// The answer brings the result. Until then the old one stands.
		j.ask(c, now.foreign, askMore, now.version, r.Key)
		c.Put(j.Store, place, now.bytes())
		return nil
	}
	had := now.shown
	now.shown = r.Value != nil && j.KeepLeft
	if r.Value != nil {
		c.Put(j.Store, place, now.bytes())
	} else if old != nil {
		c.Put(j.Store, place, nil)
	}
	return j.changed(c, r.Key, had, &now, nil)
}

func (j *JoinForeign) changed(c *Context, key []byte, had bool, l *leftRow, right []byte) error {
	if l.shown {
		return j.Changed(c, key, l.value, right)
	} else if had {
		return j.Changed(c, key, nil, nil)
	}
	return nil
}

func (j *JoinForeign) right(c *Context, r *kgo.Record) error {
	c.Put(j.Store, append([]byte{'r'}, r.Key...), r.Value)
	from := withLength('s', r.Key)
	return c.Range(j.Store, from, after(from), func(k, version []byte) error {
		j.answer(c, k[len(from):], version, r.Value)
		return nil
	})
}

// after is the first key that does not begin with b, whose first byte is a letter.
func after(b []byte) []byte {
	b = bytes.Clone(b)
	for b[len(b)-1] == 0xff {
		b = b[:len(b)-1]
	}
	b[len(b)-1]++
	return b
}

func (j *JoinForeign) answer(c *Context, key, version, right []byte) {
	b := append([]byte{0}, version...)
	if right != nil {
		b[0] = 1
	}
	c.Regroup(j.Name+"-answer", key, append(b, right...))
}

func (j *JoinForeign) asked(c *Context, r *kgo.Record) error {
	if len(r.Value) < 9 {
		return errJoinState
	}
	place := append(withLength('s', r.Key), r.Value[9:]...)
	if r.Value[0] == askNoMore {
		c.Put(j.Store, place, nil)
		return nil
	}
	c.Put(j.Store, place, r.Value[1:9])
	j.answer(c, r.Value[9:], r.Value[1:9], c.Get(j.Store, append([]byte{'r'}, r.Key...)))
	return nil
}

func (j *JoinForeign) answered(c *Context, r *kgo.Record) error {
	if len(r.Value) < 9 {
		return errJoinState
	}
	place := append([]byte{'l'}, r.Key...)
	l, err := readLeftRow(c.Get(j.Store, place))
	if err != nil {
		return err
	}
	if l == nil || l.version != binary.BigEndian.Uint64(r.Value[1:]) {
		return nil // overtaken
	}
	var right []byte
	if r.Value[0] == 1 {
		right = r.Value[9:]
	}
	had := l.shown
	if l.shown = right != nil || j.KeepLeft; l.shown != had {
		c.Put(j.Store, place, l.bytes())
	}
	return j.changed(c, r.Key, had, l, right)
}
