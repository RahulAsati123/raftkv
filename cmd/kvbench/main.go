// Command kvbench load-tests a running cluster and reports throughput and
// latency percentiles. With -verify, every worker also appends unique,
// numbered tokens to its own keys and checks at the end that each
// acknowledged write is present exactly once and in order: run it while
// killing servers (scripts/chaos.sh) to show no acknowledged write is lost.
//
//	kvbench -config cluster.json -clients 64 -duration 30s -reads 0.5
package main

import (
	"flag"
	"fmt"
	"log"
	"math/rand"
	"os"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/RahulAsati123/raftkv/client"
	"github.com/RahulAsati123/raftkv/shard"
)

func main() {
	configPath := flag.String("config", "cluster.json", "cluster layout file")
	clients := flag.Int("clients", 32, "concurrent clients (one outstanding request each)")
	duration := flag.Duration("duration", 20*time.Second, "how long to run")
	reads := flag.Float64("reads", 0.5, "fraction of operations that are reads")
	keys := flag.Int("keys", 10000, "number of distinct keys")
	valueSize := flag.Int("value-size", 64, "bytes per value")
	verify := flag.Bool("verify", false, "check that no acknowledged write is lost or duplicated")
	flag.Parse()

	cfg, err := shard.LoadConfig(*configPath)
	if err != nil {
		log.Fatal(err)
	}
	value := strings.Repeat("x", *valueSize)

	type workerResult struct {
		lat      []time.Duration
		appended map[string]int // verify mode: key -> acknowledged appends
	}
	results := make([]workerResult, *clients)
	var ops atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	start := time.Now()

	for w := 0; w < *clients; w++ {
		wg.Add(1)
		go func(w int) {
			defer wg.Done()
			cl, err := client.New(cfg)
			if err != nil {
				log.Fatal(err)
			}
			defer cl.Close()
			rng := rand.New(rand.NewSource(int64(w) + time.Now().UnixNano()))
			res := workerResult{appended: map[string]int{}}
			for {
				select {
				case <-stop:
					results[w] = res
					return
				default:
				}
				t0 := time.Now()
				switch {
				case *verify && rng.Intn(4) == 0:
					// Each worker owns its verify keys, so it knows exactly
					// which tokens must be there and in what order.
					k := fmt.Sprintf("verify/%d/%d", w, rng.Intn(8))
					cl.Append(k, fmt.Sprintf("<%d>", res.appended[k]))
					res.appended[k]++
				case rng.Float64() < *reads:
					cl.Get(fmt.Sprintf("key-%d", rng.Intn(*keys)))
				default:
					cl.Put(fmt.Sprintf("key-%d", rng.Intn(*keys)), value)
				}
				res.lat = append(res.lat, time.Since(t0))
				ops.Add(1)
			}
		}(w)
	}

	// Progress line every 5 seconds.
	go func() {
		tick := time.NewTicker(5 * time.Second)
		defer tick.Stop()
		last := int64(0)
		for {
			select {
			case <-stop:
				return
			case <-tick.C:
				n := ops.Load()
				fmt.Printf("  %5.0fs  %8.0f ops/s\n", time.Since(start).Seconds(), float64(n-last)/5)
				last = n
			}
		}
	}()

	time.Sleep(*duration)
	close(stop)
	wg.Wait()
	elapsed := time.Since(start)

	var all []time.Duration
	for _, r := range results {
		all = append(all, r.lat...)
	}
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	pct := func(p float64) time.Duration {
		if len(all) == 0 {
			return 0
		}
		return all[int(p*float64(len(all)-1))]
	}
	fmt.Printf("\n%d groups, %d clients, %.0f%% reads, %d-byte values\n", len(cfg.Groups), *clients, *reads*100, *valueSize)
	fmt.Printf("operations: %d in %.1fs = %.0f ops/s\n", len(all), elapsed.Seconds(), float64(len(all))/elapsed.Seconds())
	fmt.Printf("latency:    p50 %v   p95 %v   p99 %v   max %v\n",
		pct(0.50).Round(10*time.Microsecond), pct(0.95).Round(10*time.Microsecond),
		pct(0.99).Round(10*time.Microsecond), pct(1).Round(10*time.Microsecond))

	if *verify {
		appended := map[string]int{} // keys are per-worker, so no overlap
		for _, r := range results {
			for k, n := range r.appended {
				appended[k] = n
			}
		}
		if !verifyAppends(cfg, appended) {
			os.Exit(1)
		}
	}
}

// verifyAppends reads back every verify key and checks it holds tokens
// <0><1>...<n-1> exactly, where n is the number of acknowledged appends.
// Workers finish their current request before stopping, so nothing is in
// flight: a missing token is a lost write, a repeated one a duplicate.
func verifyAppends(cfg *shard.Config, appended map[string]int) bool {
	cl, err := client.New(cfg)
	if err != nil {
		log.Fatal(err)
	}
	defer cl.Close()
	total, bad := 0, 0
	for k, n := range appended {
		got := cl.Get(k)
		var want strings.Builder
		for i := 0; i < n; i++ {
			fmt.Fprintf(&want, "<%d>", i)
		}
		total += n
		if got != want.String() {
			bad++
			fmt.Printf("MISMATCH %s: %d acknowledged appends, value %q\n", k, n, truncate(got, 200))
		}
	}
	if bad > 0 {
		fmt.Printf("verify: FAILED, %d of %d keys wrong\n", bad, len(appended))
		return false
	}
	fmt.Printf("verify: OK, all %d acknowledged appends present exactly once, in order (%d keys)\n", total, len(appended))
	return true
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "..."
}
