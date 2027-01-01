package job

import (
	"encoding/binary"
	"time"

	"github.com/stengali/gokstreams"
)

// Pair is a count and a sum.
type Pair struct{ N, Sum int64 }

const (
	WindowSize  = 2 * time.Second
	WindowEvery = time.Second
	WindowGrace = 3 * time.Second
)

var Pairs = &gokstreams.Object[*Pair]{
	Store: "windows",
	New:   func() (*Pair, error) { return &Pair{}, nil },
	Encode: func(p *Pair) ([]byte, error) {
		return binary.AppendVarint(binary.AppendVarint(nil, p.N), p.Sum), nil
	},
	Decode: func(b []byte) (*Pair, error) {
		n, i := binary.Varint(b)
		sum, _ := binary.Varint(b[i:])
		return &Pair{n, sum}, nil
	},
}

const (
	SessionGap   = time.Second
	SessionGrace = 3 * time.Second
	SlidingSize  = 2 * time.Second
	SlidingGrace = 3 * time.Second
	QuietFor     = 1500 * time.Millisecond
)
