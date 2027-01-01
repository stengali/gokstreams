package gokstreams

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/cockroachdb/pebble/v2"
	"github.com/cockroachdb/pebble/v2/bloom"
	"github.com/cockroachdb/pebble/v2/vfs"
	"github.com/twmb/franz-go/pkg/kgo"
)

type topicID = [16]byte

// disk holds the committed state of one task in a local Pebble database. It is
// a copy that saves reading the whole changelog again: together with the data
// it stores up to which changelog offset the data goes. It may be behind, or
// gone, without harm. It is therefore never synced and has no log of its own;
// the changelog is the log.
type disk struct {
	db  *pebble.DB
	r   pebble.Reader // db, or a snapshot of it
	err error         // the first failure; nothing may be committed after it
}

type silent struct{}

func (silent) Infof(string, ...any)  {}
func (silent) Errorf(string, ...any) {}
func (silent) Fatalf(f string, a ...any) {
	panic("gokstreams: local state: " + fmt.Sprintf(f, a...))
}

// writeBuffer is the size of a task's Pebble write buffer, of which it may have
// two or three. Pebble takes them out of the shared cache: with its usual fixed
// size a few partitions leave no cache at all, and every read goes to disk.
func writeBuffer(cfg *Config, tasks int) uint64 {
	n := cfg.CacheBytes / int64(8*max(tasks, 1)*max(cfg.Workers, 1))
	return uint64(min(max(n, 128<<10), 16<<20))
}

// openDisk opens the state of one of a member's tasks.
func openDisk(cfg *Config, partition int32, tasks int) (*disk, error) {
	o := &pebble.Options{
		Cache:        cfg.cache,
		DisableWAL:   true,
		MemTableSize: writeBuffer(cfg, tasks),
		Logger:       silent{},
	}
	for i := range o.Levels {
		o.Levels[i].FilterPolicy = bloom.FilterPolicy(10)
	}
	dir := "state"
	if cfg.StateDir == "" {
		o.FS = vfs.NewMem()
	} else {
		dir = filepath.Join(cfg.StateDir, cfg.App, strconv.Itoa(int(partition)))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, err
		}
	}
	db, err := pebble.Open(dir, o)
	if err != nil {
		return nil, fmt.Errorf("open local state in %s: %w", dir, err)
	}
	return &disk{db: db, r: db}, nil
}

func (d *disk) close() {
	d.db.Flush() // or the next start reads a bit more of the changelog
	d.db.Close()
}

func (d *disk) fail(err error) {
	if d.err == nil && err != nil {
		d.err = fmt.Errorf("local state: %w", err)
	}
}

func (d *disk) get(key string) []byte {
	v, c, err := d.r.Get([]byte(key))
	if err != nil {
		if !errors.Is(err, pebble.ErrNotFound) {
			d.fail(err)
		}
		return nil
	}
	out := append(make([]byte, 0, len(v)), v...)
	c.Close()
	return out
}

// scan passes the keys from <= key < to in order. k and v are valid only
// during the call.
func (d *disk) scan(from, to string, fn func(k, v []byte) error) error {
	it, err := d.r.NewIter(&pebble.IterOptions{LowerBound: []byte(from), UpperBound: []byte(to)})
	if err != nil {
		return err
	}
	defer it.Close()
	for ok := it.First(); ok; ok = it.Next() {
		v, err := it.ValueAndErr()
		if err != nil {
			return err
		}
		if err := fn(it.Key(), v); err != nil {
			return err
		}
	}
	return it.Error()
}

// apply writes changelog records, and the offset up to which the disk now
// matches the changelog, in one step.
func (d *disk) apply(s *store, topic topicID, rs []*kgo.Record, next int64) error {
	b := d.db.NewBatch()
	defer b.Close()
	for _, r := range rs {
		k := []byte(s.diskKey(r))
		if r.Value == nil {
			b.Delete(k, nil)
		} else {
			b.Set(k, r.Value, nil)
		}
	}
	m := append([]byte{}, topic[:]...)
	m = binary.BigEndian.AppendUint64(m, uint64(next))
	m = binary.BigEndian.AppendUint64(m, uint64(time.Now().UnixMilli()))
	b.Set([]byte("\x00"+s.prefix), m, nil)
	return b.Commit(pebble.NoSync)
}

// tooOld is when a local copy can no longer be brought up to date: Kafka forgets
// deleted keys after delete.retention.ms, a day by default, and a copy that
// missed a deletion would keep the key for ever.
const tooOld = 12 * time.Hour

// upTo returns the changelog offset from which to continue, having emptied the
// store if what it holds cannot be continued.
func (d *disk) upTo(s *store, topic topicID, end int64) (int64, error) {
	m := d.get("\x00" + s.prefix)
	if d.err != nil {
		return 0, d.err
	}
	if len(m) == 32 && topicID(m[:16]) == topic {
		next := int64(binary.BigEndian.Uint64(m[16:]))
		age := time.Since(time.UnixMilli(int64(binary.BigEndian.Uint64(m[24:]))))
		if next <= end && (age < tooOld || next == end) {
			return next, nil
		}
	}
	if err := d.db.DeleteRange([]byte(s.prefix), append([]byte(s.prefix), 0xff), pebble.NoSync); err != nil {
		return 0, err
	}
	return 0, d.db.Delete([]byte("\x00"+s.prefix), pebble.NoSync)
}
