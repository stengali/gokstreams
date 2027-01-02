// soak is the long version of chaos: days instead of minutes, with Kafka and
// the workers on machines of their own, and a checker that checks as it goes.
//
//	soak feed    writes the input
//	soak check   follows input and results, and says at any time what was wrong
//	soak kafka   runs the broker of this machine, and hurts it
//	soak work    runs the workers of this machine, and hurts them
//
// The machines do not need to reach each other for anything but Kafka. What
// goes wrong, where and when, follows from the clock and the flag -start, so
// that never two Kafka machines are hurt at once. What each machine did and how
// much memory and disk it uses goes to the topic soak-events.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

var (
	broker   = flag.String("broker", "localhost:9092", "")
	start    = flag.Int64("start", 0, "when the test starts, in seconds since 1970; the same everywhere")
	hour     = flag.Duration("hour", time.Hour, "length of an hour of the plan; shorter for a rehearsal")
	hours    = flag.Int("hours", 7*24, "how many of those the test takes")
	machine  = flag.Int("machine", 0, "which one of its kind this machine is, from 0")
	machines = flag.Int("machines", 2, "how many worker machines there are")
	dir      = flag.String("dir", "/var/lib/soak", "for state, logs and reports")
	parts    = flag.Int("partitions", 6, "")
	copies   = flag.Int("replication", 3, "copies of each topic")
	rate     = flag.Int("rate", 2000, "records per second")
	keys     = flag.Int("keys", 2_000_000, "half of the records go to one of these, the others to one of 3000")
	each     = flag.Int("each", 2, "workers per job on a machine")
	crash    = flag.Float64("crash", 0.0005, "chance of a worker dying at each step of a commit")
	worker   = flag.String("worker", "worker", "the program of cmd/worker")
	kafka    = flag.String("kafka", "", "command that runs the broker in the foreground")
	back     = flag.Duration("back", 15*time.Second, "how long the broker stays away after it ended; see KAFKA-21349 in the README")
	data     = flag.String("data", "", "directory of the broker, to report its size")
	peers    = flag.String("peers", "", "addresses of the other Kafka machines, to cut them off")
	reboot   = flag.String("reboot", "", "command that restarts this machine at once; without it, soak just ends, for where that ends a container")
	cutFor   = flag.Duration("cut", 0, "how long the network is cut; default a thirtieth of an hour")
	recover_ = flag.Duration("recover", 0, "how soon work must go on after a fault; default a thirtieth of an hour")
)

const (
	left, right = "soak-orders", "soak-orders-right"
	events      = "soak-events"
	control     = "control" // totals with the safety off
)

var jobs = []string{"totals", "windows", "join", "patterns"}

func out(job string) string { return "soak-out-" + job }

// app is the name of a job's group. Every day brings a new version.
func app(job string, generation int) string {
	if job == control {
		return "soak-control"
	}
	return fmt.Sprintf("soak-%s-%d", job, generation)
}

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}

func main() {
	flag.Parse()
	log.SetFlags(log.Ldate | log.Ltime | log.LUTC)
	if *start == 0 {
		log.Fatal("-start is missing")
	}
	if *recover_ == 0 {
		*recover_ = *hour / 30
	}
	if *cutFor == 0 {
		*cutFor = *hour / 30
	}
	must(os.MkdirAll(*dir, 0o755))
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, os.Interrupt)
	defer stop()
	switch flag.Arg(0) {
	case "feed":
		feed(ctx)
	case "check":
		if !runCheck(ctx) {
			os.Exit(1)
		}
	case "kafka":
		hurtKafka(ctx)
	case "work":
		work(ctx)
	default:
		log.Fatal("say feed, check, kafka or work")
	}
}

func seeds(opts ...kgo.Opt) []kgo.Opt {
	// For the age, see Config.connect of the library.
	return append([]kgo.Opt{kgo.SeedBrokers(strings.Split(*broker, ",")...), kgo.MetadataMinAge(100 * time.Millisecond)}, opts...)
}

// The plan. Hours count from the start of the test; a day has 24.

func begin() time.Time           { return time.Unix(*start, 0) }
func end() time.Time             { return begin().Add(time.Duration(*hours) * *hour) }
func at(h int) time.Time         { return begin().Add(time.Duration(h) * *hour) }
func hourOf(t time.Time) int     { return int(t.Sub(begin()) / *hour) }
func quiet(h int) bool           { return h%24 >= 18 } // to see leaks
func running(t time.Time) bool   { return !t.Before(begin()) && t.Before(end()) }
func generation(t time.Time) int { return max(0, (hourOf(t)+12)/24) } // a new version at noon

// kafkaFault is what happens to which Kafka machine in an hour.
func kafkaFault(h int) (machine int, what string) {
	if quiet(h) {
		return -1, ""
	}
	return h % 3, []string{"kill", "cut", "restart", "alone", "kill", "cut", "reboot"}[(h+h/3)%7]
}

// workerFault is what happens to a whole worker machine in an hour, besides the
// kills that go on all the time.
func workerFault(h int) (machine int, what string) {
	day := h / 24
	switch h % 24 {
	case 3, 9, 15:
		return (day + h%24/6) % *machines, "reboot"
	case 6:
		return day % *machines, "wipe"
	}
	return -1, ""
}

// An event is what a machine tells the checker.
type event struct {
	Machine string
	What    string           `json:",omitempty"` // a fault
	From    time.Time        // the fault, or when the levels were taken
	To      time.Time        `json:",omitzero"`
	Levels  map[string]int64 `json:",omitempty"` // megabytes
}

// teller sends events. They wait while Kafka cannot be reached.
type teller struct {
	cl   *kgo.Client
	name string
}

func newTeller(kind string) *teller {
	cl, err := kgo.NewClient(seeds(kgo.DefaultProduceTopic(events))...)
	must(err)
	return &teller{cl, fmt.Sprintf("%s%d", kind, *machine+1)}
}

func (t *teller) tell(e event) {
	e.Machine = t.name
	b, err := json.Marshal(e)
	must(err)
	if e.What != "" {
		log.Printf("%s, %v", e.What, e.To.Sub(e.From).Round(time.Second))
	}
	t.cl.Produce(context.Background(), &kgo.Record{Value: b}, nil)
}

// tellBefore is for what this process does not survive. It waits a little, and
// gives the time at which the machine is expected back.
func (t *teller) tellBefore(what string, takes time.Duration) {
	t.tell(event{What: what, From: time.Now(), To: time.Now().Add(takes)})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	t.cl.Flush(ctx)
}
