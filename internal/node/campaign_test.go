package node

import (
	"context"
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/internal/raft"
)

// These seeds reproduce the workload and fault plan. TCP scheduling, elections,
// and goroutine interleavings remain real, so the observed trace is saved too.
type campaignRecord struct {
	Call, Return     uint64
	Worker           int
	Sequence         uint64
	Kind, Key, Value string
	Found, Existed   bool
	Error            string
}
type campaignEvent struct {
	Order  uint64
	Action string
	Node   raft.NodeID
}
type campaignTrace struct {
	Seed    int64
	Rounds  int
	History []campaignRecord
	Events  []campaignEvent
	Status  []*pb.StatusResponse
}

func campaignSetting(t *testing.T, name string, fallback, min, max int64) int64 {
	t.Helper()
	value := os.Getenv(name)
	if value == "" {
		return fallback
	}
	n, err := strconv.ParseInt(value, 10, 64)
	if err != nil || n < min || n > max {
		t.Fatalf("%s must be in [%d,%d], got %q", name, min, max, value)
	}
	return n
}

func TestEndToEndFaultCampaign(t *testing.T) {
	seeds, rounds := int64(2), int64(6)
	if testing.Short() {
		seeds, rounds = 1, 3
	}
	seeds = campaignSetting(t, "RIVET_E2E_SEEDS", seeds, 1, 1000)
	rounds = campaignSetting(t, "RIVET_E2E_ROUNDS", rounds, 3, 300)
	base := campaignSetting(t, "RIVET_E2E_BASE_SEED", 1, 0, 1<<60)
	for i := int64(0); i < seeds; i++ {
		seed := base + i
		t.Run(fmt.Sprintf("seed-%d", seed), func(t *testing.T) { runFaultCampaign(t, seed, int(rounds)) })
	}
}

func runFaultCampaign(t *testing.T, seed int64, rounds int) {
	t.Helper()
	trace := campaignTrace{Seed: seed, Rounds: rounds}
	var c *testCluster
	// Register before starting the cluster: final statuses are captured while its
	// nodes still exist by the explicit defer below; cleanup only publishes JSON.
	t.Cleanup(func() {
		if !t.Failed() && os.Getenv("RIVET_E2E_ARTIFACT_DIR") == "" {
			return
		}
		data, err := json.MarshalIndent(trace, "", "  ")
		if err != nil {
			t.Error(err)
			return
		}
		if t.Failed() {
			t.Logf("campaign trace (including failed/unknown outcomes):\n%s", data)
		}
		if dir := os.Getenv("RIVET_E2E_ARTIFACT_DIR"); dir != "" {
			if err := os.MkdirAll(dir, 0755); err != nil {
				t.Error(err)
				return
			}
			// Repeated test runs must not overwrite an earlier failure's evidence.
			f, err := os.CreateTemp(dir, fmt.Sprintf("e2e-seed-%d-*.json", seed))
			if err != nil {
				t.Error(err)
				return
			}
			_, writeErr := f.Write(data)
			closeErr := f.Close()
			if writeErr != nil || closeErr != nil {
				t.Errorf("save %s: %v %v", filepath.Base(f.Name()), writeErr, closeErr)
			}
		}
	})
	c = newCluster(t)
	defer func() {
		for id := 1; id <= 3; id++ {
			if c.nodes[id] != nil {
				trace.Status = append(trace.Status, c.nodes[id].Status())
			}
		}
	}()
	var clock atomic.Uint64
	event := func(action string, id raft.NodeID) {
		trace.Events = append(trace.Events, campaignEvent{clock.Add(1), action, id})
	}
	rng := rand.New(rand.NewSource(seed))
	modes := rng.Perm(3)
	var seq [3]uint64 // one serial session per worker, retained through all restarts
	var maintenanceSeq uint64
	witnesses := map[string]modelValue{}

	for round := 0; round < rounds; round++ {
		key := fmt.Sprintf("round-%d", round)
		mode := modes[round%3]
		leader := c.leader(0)
		target := leader
		if mode == 1 {
			target = leader%3 + 1
		}
		var laggerLast uint64
		switch mode {
		case 0:
			event("partition leader", target)
			c.network.isolate(target, true)
		case 1:
			laggerLast = c.nodes[target].Status().LastLogIndex
			event("stop follower for snapshot catch-up", target)
			c.stop(target)
		case 2:
			event("stop leader", target)
			c.stop(target)
		}
		c.network.noisy.Store(true)
		event("start concurrent workload with loss, duplication and reordering", 0)
		// Generate plans before launching workers so the seed is independent of the
		// ordering in which goroutines consume random numbers.
		var plans [3][]operation
		var delays [3][]time.Duration
		for worker := range plans {
			for i := 0; i < 12; i++ {
				kind := []string{"put", "get", "delete", "get"}[rng.Intn(4)]
				if i == 0 {
					kind = "put"
				}
				plans[worker] = append(plans[worker], operation{kind: kind, key: key, value: fmt.Sprintf("%d/%d/%d/%d", seed, round, worker, i)})
				delays[worker] = append(delays[worker], time.Duration(rng.Intn(6))*time.Millisecond)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		var mu sync.Mutex
		var history []operation
		var errors []string
		var workers sync.WaitGroup
		for worker := 0; worker < 3; worker++ {
			workers.Add(1)
			go func() {
				defer workers.Done()
				for i, op := range plans[worker] {
					time.Sleep(delays[worker][i])
					op.call = clock.Add(1)
					var err error
					switch op.kind {
					case "put":
						seq[worker]++
						_, err = c.client.Put(ctx, []byte(op.key), []byte(op.value), identity(byte(worker+1), seq[worker]))
					case "delete":
						seq[worker]++
						var r *pb.WriteResponse
						r, err = c.client.Delete(ctx, []byte(op.key), identity(byte(worker+1), seq[worker]))
						if err == nil {
							op.existed = r.Existed
						}
					case "get":
						var r *pb.GetResponse
						r, err = c.client.Get(ctx, []byte(op.key))
						if err == nil {
							op.found, op.value = r.Found, string(r.Value)
						}
					}
					op.ret = clock.Add(1)
					record := campaignRecord{Call: op.call, Return: op.ret, Worker: worker, Sequence: seq[worker], Kind: op.kind, Key: op.key, Value: op.value, Found: op.found, Existed: op.existed}
					mu.Lock()
					if err != nil {
						record.Error = err.Error()
						errors = append(errors, err.Error())
					} else {
						history = append(history, op)
					}
					trace.History = append(trace.History, record)
					mu.Unlock()
					// An unknown outcome fails the campaign. Never discard it and claim the
					// remaining successful subset proves linearizability.
					if err != nil {
						return
					}
				}
			}()
		}
		// Join workers even if a restart fails and terminates this subtest.
		defer func(cancel context.CancelFunc, workers *sync.WaitGroup) { cancel(); workers.Wait() }(cancel, &workers)
		time.Sleep(350 * time.Millisecond)
		c.network.noisy.Store(false)
		event("disable packet noise", 0)
		if mode == 0 {
			c.network.isolate(target, false)
			event("heal partition", target)
		}
		if mode == 2 {
			c.restart(target)
			event("restart leader", target)
		}
		workers.Wait()
		cancel()
		if len(errors) != 0 {
			t.Fatalf("seed %d round %d incomplete history: %v", seed, round, errors)
		}
		if len(history) != 36 {
			t.Fatalf("seed %d round %d: got %d operations", seed, round, len(history))
		}

		// Record a quiescent read in the checked history. It becomes a recovery
		// witness only after the checker has established a legal preceding state.
		ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
		probe := operation{kind: "get", key: key, call: clock.Add(1)}
		result, err := c.client.Get(ctx, []byte(key))
		probe.ret = clock.Add(1)
		if err == nil {
			probe.found, probe.value = result.Found, string(result.Value)
		}
		record := campaignRecord{Call: probe.call, Return: probe.ret, Worker: -1, Kind: "get", Key: key, Value: probe.value, Found: probe.found}
		if err != nil {
			record.Error = err.Error()
		}
		trace.History = append(trace.History, record)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		history = append(history, probe)
		if !linearizable(history) {
			cancel()
			t.Fatalf("seed %d round %d: non-linearizable history", seed, round)
		}
		witnesses[key] = modelValue{probe.found, probe.value}

		if mode == 1 {
			// Advance beyond the stopped follower's entire suffix, rather than relying
			// on an election or the random workload to trigger snapshot transfer.
			current := c.leader(target)
			for i := 0; i < 512; i++ {
				if i >= 24 && c.nodes[current].Status().FirstLogIndex > laggerLast+1 {
					break
				}
				maintenanceSeq++
				if _, err := c.client.Put(ctx, []byte("maintenance"), []byte(strconv.FormatUint(maintenanceSeq, 10)), identity(200, maintenanceSeq)); err != nil {
					cancel()
					t.Fatal(err)
				}
			}
			if c.nodes[current].Status().FirstLogIndex <= laggerLast+1 {
				cancel()
				t.Fatal("campaign did not compact beyond stopped follower")
			}
			c.restart(target)
			event("restart compacted follower", target)
			deadline := time.Now().Add(8 * time.Second)
			for c.nodes[target].Status().SnapshotsInstalled == 0 && time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
			}
			if c.nodes[target].Status().SnapshotsInstalled == 0 {
				cancel()
				t.Fatal("snapshot was not installed")
			}
			event("confirmed snapshot installation", target)
		}
		cancel()
		if (round+1)%3 == 0 {
			event("stop all replicas", 0)
			for id := raft.NodeID(1); id <= 3; id++ {
				c.stop(id)
			}
			for id := raft.NodeID(1); id <= 3; id++ {
				c.restart(id)
			}
			event("restart all replicas", 0)
			ctx, cancel = context.WithTimeout(context.Background(), 15*time.Second)
			// Sort recovery probes for a stable workload, including keys last touched
			// before subsequent compaction and snapshot transfers.
			for previous := 0; previous <= round; previous++ {
				k := fmt.Sprintf("round-%d", previous)
				want := witnesses[k]
				r, err := c.client.Get(ctx, []byte(k))
				if err != nil || r.GetFound() != want.present || (want.present && string(r.GetValue()) != want.value) {
					cancel()
					t.Fatalf("recovery witness %s: %v %v, want %+v", k, r, err, want)
				}
			}
			if maintenanceSeq > 0 {
				r, err := c.client.Put(ctx, []byte("maintenance"), []byte(strconv.FormatUint(maintenanceSeq, 10)), identity(200, maintenanceSeq))
				if err != nil || !r.GetDuplicate() {
					cancel()
					t.Fatalf("lost session after recovery: %v %v", r, err)
				}
			}
			cancel()
			event("verified retained keys and retry identity after full restart", 0)
			barrier := c.nodes[c.leader(0)].Status().CommitIndex
			deadline := time.Now().Add(8 * time.Second)
			for {
				caughtUp := true
				for id := 1; id <= 3; id++ {
					s := c.nodes[id].Status()
					if s.Fault != "" {
						t.Fatalf("replica %d faulted: %s", id, s.Fault)
					}
					caughtUp = caughtUp && s.AppliedIndex >= barrier
				}
				if caughtUp {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("not all replicas applied the recovery barrier")
				}
				time.Sleep(10 * time.Millisecond)
			}
			event("confirmed all replicas applied recovery barrier", 0)
		}
	}
	t.Logf("seed=%d rounds=%d checked_operations=%d", seed, rounds, rounds*37)
}
