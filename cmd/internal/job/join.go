package job

import "time"

const (
	JoinWithin = time.Second
	JoinGrace  = 15 * time.Second // more than the test ever shuffles records
)
