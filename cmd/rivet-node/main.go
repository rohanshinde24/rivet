package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/rohanshinde24/rivet/internal/node"
	"github.com/rohanshinde24/rivet/internal/raft"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
func run() error {
	id := flag.Uint64("id", 0, "fixed member ID")
	dir := flag.String("data-dir", "", "exclusive node data directory")
	peers := flag.String("peers", "1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103", "three ID=address pairs")
	cluster := flag.String("cluster", "rivet-local", "cluster name shared by all members")
	tick := flag.Duration("tick", 100*time.Millisecond, "Raft logical tick interval")
	checkpoint := flag.Uint64("checkpoint-every", 128, "applied entries between atomic state checkpoints")
	flag.Parse()
	members := map[raft.NodeID]string{}
	for _, p := range strings.Split(*peers, ",") {
		parts := strings.SplitN(p, "=", 2)
		if len(parts) != 2 {
			return fmt.Errorf("invalid peer %q", p)
		}
		i, err := strconv.ParseUint(parts[0], 10, 64)
		if err != nil {
			return err
		}
		if _, ok := members[raft.NodeID(i)]; ok {
			return fmt.Errorf("duplicate peer ID %d", i)
		}
		members[raft.NodeID(i)] = parts[1]
	}
	logger := slog.New(slog.NewJSONHandler(os.Stderr, nil))
	n, err := node.Start(node.Config{ID: raft.NodeID(*id), Dir: *dir, Peers: members, Cluster: *cluster, Tick: *tick, CheckpointEvery: *checkpoint, Logger: logger})
	if err != nil {
		return err
	}
	defer n.Close()
	logger.Info("replica started", "node", *id, "address", members[raft.NodeID(*id)], "data_dir", *dir)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var previous string
	for {
		select {
		case <-ctx.Done():
			return n.Close()
		case <-n.Done():
			return fmt.Errorf("replica stopped: %s", n.Status().Fault)
		case <-ticker.C:
			s := n.Status()
			state := fmt.Sprintf("%d/%s/%d", s.Term, s.Role, s.LeaderId)
			if state != previous {
				logger.Info("leadership", "node", s.NodeId, "term", s.Term, "role", s.Role, "leader", s.LeaderId)
				previous = state
			}
		}
	}
}
