package main

import (
	"context"
	"fmt"
	"io/fs"
	"log"
	"math/rand/v2"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

// A keeper keeps one process running, whatever ends it.
type keeper struct {
	name string
	cmd  func() *exec.Cmd // nil for none now
	rest time.Duration    // between two processes, besides a moment
	mu   sync.Mutex
	p    *os.Process
}

func (k *keeper) run(ctx context.Context) {
	for ctx.Err() == nil {
		c := k.cmd()
		if c == nil {
			pause(ctx, time.Second)
			continue
		}
		path := filepath.Join(*dir, k.name+".log")
		if i, err := os.Stat(path); err == nil && i.Size() > 50<<20 {
			os.Rename(path, path+".old")
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		must(err)
		c.Stdout, c.Stderr = f, f
		if err := c.Start(); err != nil {
			log.Printf("%s: %v", k.name, err)
		} else {
			k.mu.Lock()
			k.p = c.Process
			k.mu.Unlock()
			c.Wait()
			k.mu.Lock()
			k.p = nil
			k.mu.Unlock()
		}
		f.Close()
		pause(ctx, k.rest+time.Duration(500+rand.IntN(1500))*time.Millisecond)
	}
}

func (k *keeper) signal(s syscall.Signal) {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.p != nil {
		k.p.Signal(s)
	}
}

// memory is what the process uses now, in megabytes.
func (k *keeper) memory() int64 {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.p == nil {
		return 0
	}
	b, _ := os.ReadFile(fmt.Sprintf("/proc/%d/status", k.p.Pid))
	for line := range strings.Lines(string(b)) {
		if f := strings.Fields(line); len(f) == 3 && f[0] == "VmRSS:" {
			n, _ := strconv.ParseInt(f[1], 10, 64)
			return n >> 10
		}
	}
	return 0
}

// size is how much disk a directory takes, in megabytes.
func size(dir string) (mb int64) {
	filepath.WalkDir(dir, func(_ string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if i, err := d.Info(); err == nil {
				if s, ok := i.Sys().(*syscall.Stat_t); ok {
					mb += s.Blocks * 512 // Kafka's files are larger on paper
				}
			}
		}
		return nil
	})
	return mb >> 20
}

// pause waits, and reports whether the whole time has passed.
func pause(ctx context.Context, d time.Duration) bool {
	select {
	case <-ctx.Done():
		return false
	case <-time.After(d):
		return true
	}
}

// report tells how much memory and disk is used, sixty times an hour.
func report(ctx context.Context, t *teller, levels func() map[string]int64) {
	for pause(ctx, *hour/60) {
		t.tell(event{From: time.Now(), Levels: levels()})
	}
}

// hourly calls what once in every hour of the test, a tenth into it. An hour
// that has begun when this process starts is left out after that, so a machine
// does not restart again and again.
func hourly(ctx context.Context, what func(h int)) {
	for h := max(0, hourOf(time.Now())); h < *hours; h++ {
		if wait := time.Until(at(h).Add(*hour / 10)); wait > 0 {
			if !pause(ctx, wait) {
				return
			}
			what(h)
		}
	}
}

func restartMachine(t *teller) {
	t.tellBefore("machine restarted", *hour/60)
	if *reboot != "" {
		log.Print(exec.Command("sh", "-c", *reboot).Run())
		time.Sleep(time.Minute)
	}
	os.Exit(1)
}

func hurtKafka(ctx context.Context) {
	heal()
	t := newTeller("kafka")
	before := filepath.Join(*dir, "broker-was-here")
	if _, err := os.Stat(before); err == nil {
		pause(ctx, *back)
	}
	must(os.WriteFile(before, nil, 0o644))
	k := &keeper{name: "kafka", rest: *back, cmd: func() *exec.Cmd { return exec.Command("sh", "-c", "exec "+*kafka) }}
	go k.run(ctx)
	go report(ctx, t, func() map[string]int64 { return map[string]int64{"memory": k.memory(), "disk": size(*data)} })
	hourly(ctx, func(h int) {
		m, what := kafkaFault(h)
		if m != *machine {
			return
		}
		from := time.Now()
		switch what {
		case "kill":
			k.signal(syscall.SIGKILL)
			t.tell(event{What: "Kafka killed", From: from, To: time.Now()})
		case "restart":
			k.signal(syscall.SIGTERM)
			t.tell(event{What: "Kafka restarted", From: from, To: time.Now()})
		case "cut": // from one other Kafka machine; all others still reach both
			cut(strings.Split(*peers, ",")[h%2])
			pause(ctx, *cutFor)
			heal()
			t.tell(event{What: "network between two Kafka machines cut", From: from, To: time.Now()})
		case "alone":
			cut("0.0.0.0/0")
			pause(ctx, *cutFor)
			heal()
			t.tell(event{What: "Kafka machine cut off from everyone", From: from, To: time.Now()})
		case "reboot":
			restartMachine(t)
		}
	})
	<-ctx.Done()
	k.signal(syscall.SIGTERM)
	time.Sleep(3 * time.Second)
}

// cut drops all traffic with an address; heal ends that. What a machine says
// to itself is left alone.
func cut(address string) {
	for _, c := range []string{"-N SOAK", "-A SOAK -i lo -j RETURN", "-A SOAK -o lo -j RETURN", "-A SOAK -s " + address + " -j DROP", "-A SOAK -d " + address + " -j DROP", "-I INPUT -j SOAK", "-I OUTPUT -j SOAK"} {
		if b, err := exec.Command("iptables", append([]string{"-w"}, strings.Fields(c)...)...).CombinedOutput(); err != nil {
			log.Printf("iptables %s: %v %s", c, err, b)
		}
	}
}

func heal() {
	for _, c := range []string{"-D INPUT -j SOAK", "-D OUTPUT -j SOAK", "-F SOAK", "-X SOAK"} {
		exec.Command("iptables", append([]string{"-w"}, strings.Fields(c)...)...).Run() // nothing to end is fine
	}
}

func work(ctx context.Context) {
	t := newTeller("worker")
	var crew []*keeper
	state := func(job string, slot int) string {
		return filepath.Join(*dir, "state", fmt.Sprintf("%s-%d", job, slot))
	}
	add := func(job string, slot int) {
		crew = append(crew, &keeper{name: fmt.Sprintf("%s-%d", job, slot), cmd: func() *exec.Cmd {
			if time.Now().Before(begin()) {
				return nil
			}
			g, kind, args := generation(time.Now()), job, []string{}
			if job == control {
				kind, args = "totals", []string{"-unsafe"}
			} else if g > 0 {
				args = []string{"-take-over", app(job, g-1)}
				os.RemoveAll(filepath.Join(state(job, slot), app(job, g-1)))
			}
			c := exec.Command(*worker, append(args, "-broker", *broker, "-app", app(job, g), "-job", kind, "-in", left, "-out", out(job),
				"-crash", fmt.Sprint(*crash), "-wait", "20s")...)
			c.Env = append(os.Environ(), "STATE_DIR="+state(job, slot), "GOMEMLIMIT=400MiB")
			return c
		}})
	}
	for _, job := range jobs {
		for slot := range *each {
			add(job, slot)
		}
	}
	add(control, 0)
	for _, k := range crew {
		go k.run(ctx)
	}
	go report(ctx, t, func() map[string]int64 {
		l := map[string]int64{"disk": size(filepath.Join(*dir, "state"))}
		for _, k := range crew {
			job, _, _ := strings.Cut(k.name, "-")
			l["memory "+job] += k.memory()
		}
		return l
	})
	go func() { // the next version
		for g := generation(time.Now()); ctx.Err() == nil; pause(ctx, time.Second) {
			if now := generation(time.Now()); now != g && running(time.Now()) {
				g = now
				t.tell(event{What: "new version of the app", From: time.Now(), To: time.Now()})
				for _, k := range crew {
					k.signal(syscall.SIGKILL)
				}
			}
		}
	}()
	go func() { // one worker every few minutes
		for pause(ctx, time.Duration((0.5+rand.Float64())*float64(*hour/20))) {
			if now := time.Now(); !running(now) || quiet(hourOf(now)) {
				continue
			}
			k := crew[rand.IntN(len(crew))]
			from, what := time.Now(), "worker killed"
			switch x := rand.IntN(10); {
			case x < 5:
				k.signal(syscall.SIGKILL)
			case x < 8:
				what = "worker frozen"
				k.signal(syscall.SIGSTOP)
				time.Sleep(time.Duration(5+rand.IntN(25)) * time.Second)
				k.signal(syscall.SIGCONT)
			default:
				what = "worker stopped"
				k.signal(syscall.SIGTERM)
			}
			t.tell(event{What: what, From: from, To: time.Now()})
		}
	}()
	hourly(ctx, func(h int) {
		m, what := workerFault(h)
		if m != *machine {
			return
		}
		switch what {
		case "wipe":
			from := time.Now()
			for _, k := range crew {
				k.signal(syscall.SIGKILL)
			}
			os.RemoveAll(filepath.Join(*dir, "state"))
			t.tell(event{What: "disk of a worker machine wiped", From: from, To: time.Now()})
		case "reboot":
			restartMachine(t)
		}
	})
	<-ctx.Done()
	for _, k := range crew {
		k.signal(syscall.SIGTERM)
	}
	time.Sleep(3 * time.Second)
}
