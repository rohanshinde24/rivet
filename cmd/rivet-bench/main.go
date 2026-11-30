// rivet-bench measures successful end-to-end operations through real gRPC.
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	mathrand "math/rand"
	"os"
	"os/exec"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/client"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	nodes := flag.String("nodes", "127.0.0.1:7101,127.0.0.1:7102,127.0.0.1:7103", "target addresses")
	ops := flag.Int("operations", 1000, "total measured operations")
	clients := flag.Int("clients", 4, "concurrent serial client sessions")
	writes := flag.Int("write-percent", 50, "PUT percentage; remaining operations are quorum-barrier GETs")
	valueSize := flag.Int("value-bytes", 256, "bytes per PUT value")
	seed := flag.Int64("seed", 1, "deterministic workload seed")
	warmup := flag.Int("warmup", 100, "unmeasured writes before the workload")
	flag.Parse()
	if *ops < 1 || *ops > 100_000 || *clients < 1 || *clients > 128 || *writes < 0 || *writes > 100 || *valueSize < 0 || *valueSize > 1<<20 || *warmup < 1 || *warmup > 1000 {
		return fmt.Errorf("invalid workload bounds")
	}
	c, err := client.New(strings.Split(*nodes, ","))
	if err != nil {
		return err
	}
	defer c.Close()
	var nonce [16]byte
	if _, err = rand.Read(nonce[:]); err != nil {
		return err
	}
	value := make([]byte, *valueSize)
	for i := range value {
		value[i] = byte(i)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Minute)
	defer cancel()
	for i := 0; i < *warmup; i++ {
		id := append([]byte(nil), nonce[:]...)
		id[15] ^= 255
		if _, err = c.Put(ctx, []byte(fmt.Sprintf("bench-%d", i%100)), value, &pb.RequestIdentity{ClientId: id, Sequence: uint64(i + 1)}); err != nil {
			return fmt.Errorf("warmup: %w", err)
		}
	}
	latencies := make([]int64, *ops)
	var completed, puts, gets, misses atomic.Uint64
	errs := make(chan error, *clients)
	var wg sync.WaitGroup
	start := time.Now()
	for worker := 0; worker < *clients; worker++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := append([]byte(nil), nonce[:]...)
			binary.LittleEndian.PutUint32(id[12:], uint32(worker+1))
			rng := mathrand.New(mathrand.NewSource(*seed + int64(worker)*7919))
			var seq uint64
			for i := worker; i < *ops; i += *clients {
				key := []byte(fmt.Sprintf("bench-%d", rng.Intn(100)))
				begin := time.Now()
				var e error
				if rng.Intn(100) < *writes {
					seq++
					_, e = c.Put(ctx, key, value, &pb.RequestIdentity{ClientId: id, Sequence: seq})
					puts.Add(1)
				} else {
					var r *pb.GetResponse
					r, e = c.Get(ctx, key)
					gets.Add(1)
					if e == nil && !r.Found {
						misses.Add(1)
					}
				}
				if e != nil {
					errs <- e
					cancel()
					return
				}
				latencies[i] = time.Since(begin).Nanoseconds()
				completed.Add(1)
			}
		}()
	}
	wg.Wait()
	duration := time.Since(start)
	close(errs)
	for err := range errs {
		return fmt.Errorf("benchmark incomplete (%d/%d): %w", completed.Load(), *ops, err)
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	percentile := func(p float64) float64 {
		i := int(math.Ceil(p*float64(len(latencies)))) - 1
		return float64(latencies[max(0, i)]) / 1e6
	}
	revision, _ := exec.Command("git", "rev-parse", "HEAD").Output()
	dirty, _ := exec.Command("git", "status", "--porcelain", "--untracked-files=all").Output()
	load, _ := exec.Command("uptime").Output()
	hostname, _ := os.Hostname()
	result := map[string]any{
		"scope":         "same-host TCP/gRPC benchmark when used with benchmark_local.py; no cross-AZ or AWS claim",
		"timestamp_utc": time.Now().UTC().Format(time.RFC3339), "revision": strings.TrimSpace(string(revision)), "dirty": len(dirty) > 0, "run_id": hex.EncodeToString(nonce[:]),
		"go": runtime.Version(), "os": runtime.GOOS, "arch": runtime.GOARCH, "host": hostname, "logical_cpus": runtime.NumCPU(), "gomaxprocs": runtime.GOMAXPROCS(0), "host_load": strings.TrimSpace(string(load)),
		"nodes": strings.Split(*nodes, ","), "operations": completed.Load(), "clients": *clients, "write_percent": *writes, "value_bytes": *valueSize, "seed": *seed, "warmup": *warmup,
		"puts": puts.Load(), "gets": gets.Load(), "read_misses": misses.Load(), "seconds": duration.Seconds(), "operations_per_second": float64(completed.Load()) / duration.Seconds(),
		"p50_ms": percentile(.50), "p95_ms": percentile(.95), "p99_ms": percentile(.99), "max_ms": float64(latencies[len(latencies)-1]) / 1e6,
		"durability":    "one synchronized Raft WAL transaction before dependent sends; three independent process directories",
		"read_protocol": "one committed current-term no-op barrier per GET",
	}
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(result)
}
