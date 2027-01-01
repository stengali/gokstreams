package job

import "time"

// The job "patterns": what the numbers mean, and how long things may take.
const (
	PatternWithin = 4 * time.Second
	PatternGrace  = 2 * time.Second
)

func Failed(v int64) bool   { return v < 300 }
func LoggedIn(v int64) bool { return v >= 300 && v < 400 }
func Transfer(v int64) bool { return v >= 400 && v < 600 }
func Order(v int64) bool    { return v >= 600 && v < 900 }
func Payment(v int64) bool  { return v >= 900 }
