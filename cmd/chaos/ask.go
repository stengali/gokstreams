package main

import (
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"sync"
	"sync/atomic"
	"time"
)

// asker keeps asking random workers for the totals of random keys.
type asker struct {
	g                                 *crew
	cl                                *http.Client
	answers, passedOn, none, backward atomic.Int64
}

func (a *asker) ask(slot int, key string) (string, bool) {
	resp, err := a.cl.Get(fmt.Sprintf("http://localhost:%d/total?key=%s", a.g.port(slot), key))
	if err != nil {
		return "", false
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil || resp.StatusCode != http.StatusOK {
		return "", false
	}
	if resp.Header.Get("Passed-On") != "" {
		a.passedOn.Add(1)
	}
	return string(b), true
}

// during checks that the count of a key never goes back from one answer to the
// next, whoever gives it.
func (a *asker) during(stop chan struct{}) {
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			seen := map[string]int64{}
			for {
				select {
				case <-stop:
					return
				case <-time.After(2 * time.Millisecond):
				}
				key := fmt.Sprintf("key-%d", rand.IntN(50))
				s, ok := a.ask(rand.IntN(*workers), key)
				if !ok {
					a.none.Add(1)
					continue
				}
				var n int64
				fmt.Sscanf(s, "%d,", &n)
				if n < seen[key] {
					a.backward.Add(1)
				}
				seen[key] = n
				a.answers.Add(1)
			}
		})
	}
	wg.Wait()
}

// after demands the right total for every key, from any worker.
func (a *asker) after(want *truth) bool {
	wrong, tries := 0, 0
	for k, w := range want.final {
		for {
			s, ok := a.ask(rand.IntN(*workers), k)
			if ok {
				if s != w.String() {
					wrong++
				}
				break
			}
			if tries++; tries > 2000 { // workers may still crash by themselves
				log.Printf("FAIL %s: no answers", a.g.app)
				return false
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	verdict := "PASS"
	if wrong+int(a.backward.Load()) > 0 {
		verdict = "FAIL"
	}
	log.Printf("%s %s, asked over HTTP: %d answers meanwhile (%d times nobody could tell), %d that went back; at the end %d keys, %d wrong; %d answers were passed on",
		verdict, a.g.app, a.answers.Load(), a.none.Load(), a.backward.Load(), len(want.final), wrong, a.passedOn.Load())
	return verdict == "PASS"
}
