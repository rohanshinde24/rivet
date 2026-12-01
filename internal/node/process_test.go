package node

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"testing"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/client"
	"github.com/rohanshinde24/rivet/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

type processConfig struct {
	ID      raft.NodeID
	Peers   map[raft.NodeID]string
	Dir     string
	HookDir string
}

// The test binary serves as an actual independently killable node process.
func TestNodeProcessHelper(t *testing.T) {
	encoded := os.Getenv("RIVET_TEST_NODE")
	if encoded == "" {
		return
	}
	var cfg processConfig
	if err := json.Unmarshal([]byte(encoded), &cfg); err != nil {
		t.Fatal(err)
	}
	nodeCfg := Config{ID: cfg.ID, Peers: cfg.Peers, Dir: cfg.Dir, Cluster: "sigkill-test", Tick: 30 * time.Millisecond, CheckpointEvery: 2, Logger: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if cfg.HookDir != "" {
		configureSnapshotCrashHelper(t, &nodeCfg, cfg.HookDir)
	}
	n, err := Start(nodeCfg)
	if err != nil {
		t.Fatal(err)
	}
	defer n.Close()
	<-n.Done()
	t.Fatalf("child stopped: %s", n.Status().Fault)
}

func TestSIGKILLLeaderAndAllReplicasRecover(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()
	peers := map[raft.NodeID]string{}
	var configs [4]processConfig
	var commands [4]*exec.Cmd
	var listeners []net.Listener
	for id := raft.NodeID(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		peers[id] = l.Addr().String()
	}
	for _, l := range listeners {
		l.Close()
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		configs[id] = processConfig{ID: id, Peers: peers, Dir: t.TempDir()}
	}
	stop := func(id raft.NodeID) {
		if commands[id] != nil {
			commands[id].Process.Kill()
			commands[id].Wait()
			commands[id] = nil
		}
	}
	t.Cleanup(func() {
		for id := raft.NodeID(1); id <= 3; id++ {
			stop(id)
		}
	})
	start := func(id raft.NodeID) {
		b, _ := json.Marshal(configs[id])
		cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestNodeProcessHelper$", "-test.timeout=30s")
		cmd.Env = append(os.Environ(), "RIVET_TEST_NODE="+string(b))
		cmd.Stdout = io.Discard
		cmd.Stderr = io.Discard
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		commands[id] = cmd
	}
	var addresses []string
	var raw [4]pb.KVClient
	for id := raft.NodeID(1); id <= 3; id++ {
		start(id)
		addresses = append(addresses, peers[id])
		conn, err := grpc.NewClient(peers[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		raw[id] = pb.NewKVClient(conn)
	}
	c, err := client.New(addresses)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Put(ctx, []byte("acknowledged"), []byte("survives-sigkill"), identity(1, 1)); err != nil {
		t.Fatal(err)
	}
	var leader raft.NodeID
	for id := raft.NodeID(1); id <= 3; id++ {
		attempt, done := context.WithTimeout(ctx, 200*time.Millisecond)
		s, e := raw[id].Status(attempt, &pb.StatusRequest{})
		done()
		if e == nil && s.Role == "Leader" {
			leader = id
		}
	}
	if leader == 0 {
		t.Fatal("could not identify leader")
	}
	stop(leader)
	r, err := c.Get(ctx, []byte("acknowledged"))
	if err != nil || string(r.GetValue()) != "survives-sigkill" {
		t.Fatalf("leader SIGKILL lost acknowledged write: %v %v", r, err)
	}
	start(leader)
	if _, err := c.Put(ctx, []byte("second"), []byte("all-processes"), identity(1, 2)); err != nil {
		t.Fatal(err)
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		stop(id)
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		start(id)
	}
	for key, value := range map[string]string{"acknowledged": "survives-sigkill", "second": "all-processes"} {
		r, err := c.Get(ctx, []byte(key))
		if err != nil || !r.Found || string(r.Value) != value {
			t.Fatalf("cluster SIGKILL lost %s: %v %v", key, r, err)
		}
	}
	dup, err := c.Put(ctx, []byte("second"), []byte("all-processes"), identity(1, 2))
	if err != nil || !dup.Duplicate {
		t.Fatalf("SIGKILL lost session state: %v %v", dup, err)
	}
}
