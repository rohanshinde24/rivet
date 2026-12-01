package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/client"
	"github.com/rohanshinde24/rivet/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

const partialSnapshotBytes = 64 << 10

type snapshotArm struct{ Stage, Peer string }
type snapshotHit struct {
	Stage      string
	PID, Bytes int
}

// Only the test executable configures these hooks. The parent arms one exact
// stage, waits for the marker, and kills the child while the callback is blocked.
func configureSnapshotCrashHelper(t *testing.T, cfg *Config, dir string) {
	t.Helper()
	armed := func(stage, peer string) bool {
		b, err := os.ReadFile(filepath.Join(dir, "arm.json"))
		if err != nil {
			return false
		}
		var arm snapshotArm
		return json.Unmarshal(b, &arm) == nil && arm.Stage == stage && (arm.Peer == "" || arm.Peer == peer)
	}
	hit := func(stage string, count int) {
		b, _ := json.Marshal(snapshotHit{stage, os.Getpid(), count})
		if err := os.WriteFile(filepath.Join(dir, "hit.json"), b, 0600); err != nil {
			panic(err)
		}
		select {} // SIGKILL must bypass Close, deferred cleanup, and acknowledgements.
	}
	cfg.snapshotHook = func(stage string) {
		if armed(stage, "") {
			hit(stage, 0)
		}
	}
	listener, err := net.Listen("tcp", cfg.Peers[cfg.ID])
	if err != nil {
		t.Fatal(err)
	}
	cfg.Listener = &snapshotGateListener{Listener: listener, armed: armed, hit: hit}
	cfg.dial = func(ctx context.Context, address string) (net.Conn, error) {
		c, err := (&net.Dialer{}).DialContext(ctx, "tcp", address)
		if err != nil {
			return nil, err
		}
		return &snapshotGateConn{Conn: c, peer: address, armed: armed, hit: hit}, nil
	}
}

type snapshotGateListener struct {
	net.Listener
	armed func(string, string) bool
	hit   func(string, int)
}

func (l *snapshotGateListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	return &snapshotGateConn{Conn: c, armed: l.armed, hit: l.hit}, nil
}

type snapshotGateConn struct {
	net.Conn
	peer                  string
	armed                 func(string, string) bool
	hit                   func(string, int)
	readMu, writeMu       sync.Mutex
	readBytes, writeBytes int
}

func (c *snapshotGateConn) Read(p []byte) (int, error) {
	c.readMu.Lock()
	defer c.readMu.Unlock()
	n, err := c.Conn.Read(p)
	if c.armed("transfer-receive-partial", c.peer) {
		c.readBytes += n
		if c.readBytes >= partialSnapshotBytes {
			c.hit("transfer-receive-partial", c.readBytes)
		}
	} else {
		c.readBytes = 0
	}
	return n, err
}
func (c *snapshotGateConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if !c.armed("transfer-send-partial", c.peer) {
		c.writeBytes = 0
		return c.Conn.Write(p)
	}
	// Split the underlying write so SIGKILL interrupts actual payload bytes even
	// if gRPC hands us a buffer containing the rest of the entire snapshot.
	remaining := partialSnapshotBytes - c.writeBytes
	if remaining > 0 && len(p) >= remaining {
		n, err := c.Conn.Write(p[:remaining])
		c.writeBytes += n
		if err != nil {
			return n, err
		}
		if n != remaining {
			return n, io.ErrShortWrite
		}
		c.hit("transfer-send-partial", c.writeBytes)
		m, err := c.Conn.Write(p[remaining:])
		return n + m, err
	}
	n, err := c.Conn.Write(p)
	c.writeBytes += n
	return n, err
}

type snapshotProcesses struct {
	t        *testing.T
	ctx      context.Context
	root     string
	cfg      [4]processConfig
	commands [4]*exec.Cmd
	raw      [4]pb.KVClient
	client   *client.Client
	events   []string
	logs     []string
}

func newSnapshotProcesses(t *testing.T) *snapshotProcesses {
	t.Helper()
	p := &snapshotProcesses{t: t, root: t.TempDir()}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	p.ctx = ctx
	peers := map[raft.NodeID]string{}
	var reservations []net.Listener
	for id := raft.NodeID(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		reservations = append(reservations, l)
		peers[id] = l.Addr().String()
	}
	t.Cleanup(func() {
		for _, l := range reservations {
			l.Close()
		}
		for id := raft.NodeID(1); id <= 3; id++ {
			p.kill(id, false)
		}
		cancel()
		p.saveEvidence()
	})
	for _, l := range reservations {
		l.Close()
	}
	var addresses []string
	for id := raft.NodeID(1); id <= 3; id++ {
		dir := filepath.Join(p.root, fmt.Sprintf("node-%d", id))
		if err := os.MkdirAll(filepath.Join(dir, "hooks"), 0700); err != nil {
			t.Fatal(err)
		}
		p.cfg[id] = processConfig{ID: id, Peers: peers, Dir: filepath.Join(dir, "data"), HookDir: filepath.Join(dir, "hooks")}
		p.start(id)
		conn, err := grpc.NewClient(peers[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { conn.Close() })
		p.raw[id] = pb.NewKVClient(conn)
		addresses = append(addresses, peers[id])
	}
	var err error
	p.client, err = client.New(addresses)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p.client.Close() })
	return p
}
func (p *snapshotProcesses) event(format string, args ...any) {
	message := fmt.Sprintf(format, args...)
	p.events = append(p.events, message)
	p.t.Log(message)
}
func (p *snapshotProcesses) start(id raft.NodeID) {
	p.t.Helper()
	b, err := json.Marshal(p.cfg[id])
	if err != nil {
		p.t.Fatal(err)
	}
	log, err := os.CreateTemp(p.root, fmt.Sprintf("node-%d-*.log", id))
	if err != nil {
		p.t.Fatal(err)
	}
	cmd := exec.CommandContext(p.ctx, os.Args[0], "-test.run=^TestNodeProcessHelper$", "-test.timeout=100s")
	cmd.Env = append(os.Environ(), "RIVET_TEST_NODE="+string(b))
	cmd.Stdout = log
	cmd.Stderr = log
	err = cmd.Start()
	log.Close()
	if err != nil {
		p.t.Fatal(err)
	}
	p.commands[id] = cmd
	p.logs = append(p.logs, log.Name())
	p.event("started node %d pid %d", id, cmd.Process.Pid)
}
func (p *snapshotProcesses) kill(id raft.NodeID, requireSIGKILL bool) {
	p.t.Helper()
	cmd := p.commands[id]
	if cmd == nil {
		return
	}
	killErr := cmd.Process.Kill()
	waitErr := cmd.Wait()
	p.commands[id] = nil
	p.event("killed node %d pid %d: %v", id, cmd.Process.Pid, waitErr)
	if requireSIGKILL {
		if cmd.ProcessState == nil {
			p.t.Fatalf("missing exit status for node %d: %v", id, waitErr)
		}
		state, ok := cmd.ProcessState.Sys().(syscall.WaitStatus)
		if killErr != nil || !ok || !state.Signaled() || state.Signal() != syscall.SIGKILL {
			p.t.Fatalf("node %d did not die by SIGKILL: kill=%v wait=%v", id, killErr, waitErr)
		}
	}
}
func (p *snapshotProcesses) status(id raft.NodeID) *pb.StatusResponse {
	ctx, cancel := context.WithTimeout(p.ctx, 250*time.Millisecond)
	defer cancel()
	s, err := p.raw[id].Status(ctx, &pb.StatusRequest{})
	if err != nil {
		return nil
	}
	return s
}
func (p *snapshotProcesses) leader() raft.NodeID {
	p.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		for id := raft.NodeID(1); id <= 3; id++ {
			if p.commands[id] != nil {
				if s := p.status(id); s != nil && s.Role == "Leader" && s.CommitIndex > 0 && s.AppliedIndex == s.CommitIndex {
					return id
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	p.t.Fatal("no ready leader")
	return 0
}
func (p *snapshotProcesses) waitApplied(index uint64) {
	p.t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		all := true
		for id := raft.NodeID(1); id <= 3; id++ {
			if p.commands[id] == nil {
				continue
			}
			s := p.status(id)
			if s != nil && s.Fault != "" {
				p.t.Fatalf("node %d fault: %s", id, s.Fault)
			}
			all = all && s != nil && s.AppliedIndex >= index
		}
		if all {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	p.t.Fatalf("replicas did not apply %d", index)
}
func (p *snapshotProcesses) arm(id raft.NodeID, stage string, peer raft.NodeID) {
	p.t.Helper()
	arm := snapshotArm{Stage: stage}
	if peer != 0 {
		arm.Peer = p.cfg[id].Peers[peer]
	}
	b, _ := json.Marshal(arm)
	if err := os.WriteFile(filepath.Join(p.cfg[id].HookDir, "arm.json"), b, 0600); err != nil {
		p.t.Fatal(err)
	}
	p.event("armed node %d stage %s peer %d", id, stage, peer)
}
func (p *snapshotProcesses) awaitHit(id raft.NodeID, stage string) {
	p.t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		b, err := os.ReadFile(filepath.Join(p.cfg[id].HookDir, "hit.json"))
		var hit snapshotHit
		if err == nil && json.Unmarshal(b, &hit) == nil {
			if hit.Stage != stage || hit.PID != p.commands[id].Process.Pid {
				p.t.Fatalf("unexpected hook marker: %+v", hit)
			}
			if strings.HasPrefix(stage, "transfer-") && (hit.Bytes < partialSnapshotBytes || hit.Bytes >= 128<<10) {
				p.t.Fatalf("payload was not partially transferred: %+v", hit)
			}
			p.event("reached node %d stage %s after %d wire bytes", id, stage, hit.Bytes)
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	p.t.Fatalf("node %d did not reach %s", id, stage)
}
func (p *snapshotProcesses) disarm(id raft.NodeID) {
	for _, name := range []string{"arm.json", "hit.json"} {
		if err := os.Remove(filepath.Join(p.cfg[id].HookDir, name)); err != nil && !os.IsNotExist(err) {
			p.t.Fatal(err)
		}
	}
}
func (p *snapshotProcesses) saveEvidence() {
	// Preserve every child's output on failure, and detect race reports even if
	// the parent subsequently killed the reporting process before it could exit.
	for _, path := range p.logs {
		b, err := os.ReadFile(path)
		if err != nil {
			p.t.Error(err)
			continue
		}
		if bytes.Contains(b, []byte("WARNING: DATA RACE")) {
			p.t.Errorf("race in %s:\n%s", filepath.Base(path), b)
		}
		if p.t.Failed() && len(b) > 0 {
			p.t.Logf("%s:\n%s", filepath.Base(path), b)
		}
	}
	dir := os.Getenv("RIVET_SNAPSHOT_ARTIFACT_DIR")
	if dir == "" {
		return
	}
	if err := os.MkdirAll(dir, 0755); err != nil {
		p.t.Error(err)
		return
	}
	out, err := os.MkdirTemp(dir, "snapshot-crash-")
	if err != nil {
		p.t.Error(err)
		return
	}
	trace := struct {
		Name   string
		Events []string
	}{p.t.Name(), p.events}
	b, _ := json.MarshalIndent(trace, "", "  ")
	if err := os.WriteFile(filepath.Join(out, "trace.json"), b, 0600); err != nil {
		p.t.Error(err)
	}
	for _, path := range p.logs {
		b, err := os.ReadFile(path)
		if err != nil {
			p.t.Error(err)
			continue
		}
		if err = os.WriteFile(filepath.Join(out, filepath.Base(path)), b, 0600); err != nil {
			p.t.Error(err)
		}
	}
}

func TestSnapshotProcessCrashes(t *testing.T) {
	// Bound live child processes while allowing independent cases to overlap.
	// Register release first so child cleanup finishes before another case starts.
	slots := make(chan struct{}, 2)
	run := func(t *testing.T, mode, stage string) {
		t.Parallel()
		slots <- struct{}{}
		t.Cleanup(func() { <-slots })
		runSnapshotProcessCrash(t, mode, stage)
	}
	stages := []string{"publish-partial", "publish-written", "publish-file-synced", "publish-renamed", "publish-dir-synced"}
	for _, stage := range stages {
		t.Run("local/"+stage, func(t *testing.T) { run(t, "local", stage) })
		t.Run("install/"+stage, func(t *testing.T) { run(t, "install", stage) })
	}
	for _, stage := range []string{"transfer-send-partial", "transfer-receive-partial", "install-before-ack"} {
		t.Run(stage, func(t *testing.T) { run(t, "transfer", stage) })
	}
}

func runSnapshotProcessCrash(t *testing.T, mode, stage string) {
	p := newSnapshotProcesses(t)
	put := func(key string, value []byte, id byte, seq uint64) *pb.WriteResponse {
		t.Helper()
		r, err := p.client.Put(p.ctx, []byte(key), value, identity(id, seq))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	put("anchor", []byte("acknowledged"), 10, 1)
	put("deleted", []byte("remove-me"), 10, 2)
	deleted, err := p.client.Delete(p.ctx, []byte("deleted"), identity(10, 3))
	if err != nil || !deleted.GetExisted() {
		t.Fatalf("seed deletion: %v %v", deleted, err)
	}
	p.waitApplied(deleted.AppliedIndex)
	leader := p.leader()
	target := leader
	expected := map[string][]byte{"anchor": []byte("acknowledged")}
	var done chan error
	var lagger raft.NodeID
	var laggerLast uint64
	if mode == "local" {
		p.arm(target, stage, 0)
		expected["trigger-a"] = []byte("first")
		expected["trigger-b"] = []byte("second")
		done = make(chan error, 1)
		ctx, cancel := context.WithTimeout(p.ctx, 25*time.Second)
		defer cancel()
		go func() {
			_, err := p.client.Put(ctx, []byte("trigger-a"), []byte("first"), identity(30, 1))
			if err == nil {
				_, err = p.client.Put(ctx, []byte("trigger-b"), []byte("second"), identity(30, 2))
			}
			done <- err
		}()
		// No client goroutine may outlive cluster cleanup, including failure paths.
		defer func() {
			cancel()
			if done != nil {
				<-done
			}
		}()
	} else {
		lagger = leader%3 + 1
		before := p.status(lagger)
		if before == nil {
			t.Fatal("missing follower status")
		}
		laggerLast = before.LastLogIndex
		p.kill(lagger, true)
		var last *pb.WriteResponse
		// A snapshot is over 1 MiB, well beyond the 64 KiB wire gate. No client
		// workload runs while the transfer gate is armed, so it cannot catch a Put.
		for i := 0; i < 8; i++ {
			key := fmt.Sprintf("bulk-%d", i)
			value := bytes.Repeat([]byte{byte(i + 1)}, 128<<10)
			expected[key] = value
			last = put(key, value, 20, uint64(i+1))
		}
		p.waitApplied(last.AppliedIndex)
		leader = p.leader()
		if p.status(leader).FirstLogIndex <= before.LastLogIndex+1 {
			t.Fatal("did not compact beyond offline follower")
		}
		target = lagger
		if stage == "transfer-send-partial" {
			target = leader
			p.arm(target, stage, lagger)
		} else {
			p.arm(target, stage, 0)
		}
		p.start(lagger)
	}
	p.awaitHit(target, stage)
	p.kill(target, true)
	p.disarm(target)
	p.start(target)
	if done != nil {
		err := <-done
		done = nil
		if err != nil {
			t.Fatalf("write across publication crash: %v", err)
		}
	}
	// A read barrier proves progress after the interrupted operation and lets all
	// three replicas catch up before another abrupt, full-cluster restart.
	barrier, err := p.client.Get(p.ctx, []byte("anchor"))
	if err != nil {
		t.Fatal(err)
	}
	p.waitApplied(barrier.AppliedIndex)
	if lagger != 0 {
		s := p.status(lagger)
		// A kill after rename may recover the already-published generation;
		// the in-memory installation counter intentionally resets on restart.
		if s == nil || s.CheckpointIndex <= laggerLast {
			t.Fatalf("lagging replica did not recover beyond its compacted prefix: %v", s)
		}
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		p.kill(id, true)
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		p.start(id)
	}
	keys := make([]string, 0, len(expected))
	for key := range expected {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		want := expected[key]
		r, err := p.client.Get(p.ctx, []byte(key))
		if err != nil || !r.GetFound() || !bytes.Equal(r.GetValue(), want) {
			t.Fatalf("lost acknowledged value %s after %s: found=%v bytes=%d err=%v", key, stage, r.GetFound(), len(r.GetValue()), err)
		}
	}
	r, err := p.client.Get(p.ctx, []byte("deleted"))
	if err != nil || r.GetFound() {
		t.Fatalf("deleted key resurrected: %v %v", r, err)
	}
	duplicate, err := p.client.Delete(p.ctx, []byte("deleted"), identity(10, 3))
	if err != nil || !duplicate.GetDuplicate() || !duplicate.GetExisted() || duplicate.GetMutationSequence() != deleted.MutationSequence {
		t.Fatalf("lost deletion retry identity: %v %v", duplicate, err)
	}
	if mode == "local" {
		duplicate, err = p.client.Put(p.ctx, []byte("trigger-b"), []byte("second"), identity(30, 2))
	} else {
		duplicate, err = p.client.Put(p.ctx, []byte("bulk-7"), expected["bulk-7"], identity(20, 8))
	}
	if err != nil || !duplicate.GetDuplicate() {
		t.Fatalf("lost write retry identity: %v %v", duplicate, err)
	}
	final, err := p.client.Get(p.ctx, []byte("anchor"))
	if err != nil || !bytes.Equal(final.GetValue(), expected["anchor"]) {
		t.Fatalf("final read barrier: %v %v", final, err)
	}
	p.waitApplied(final.AppliedIndex)
	p.event("verified values, deletion, retry identities and three-replica recovery after %s", stage)
}
