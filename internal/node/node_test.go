package node

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/client"
	"github.com/rohanshinde24/rivet/internal/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

type network struct {
	blocked [4][4]atomic.Bool
	noisy   atomic.Bool
	mu      sync.Mutex
	count   uint64
	held    map[[2]raft.NodeID]raft.Message
}

func (net *network) filter(m raft.Message) []raft.Message {
	if net.blocked[m.From][m.To].Load() {
		return nil
	}
	if !net.noisy.Load() {
		return []raft.Message{m}
	}
	net.mu.Lock()
	defer net.mu.Unlock()
	net.count++
	if net.count%7 == 0 {
		return nil
	}
	key := [2]raft.NodeID{m.From, m.To}
	if old, ok := net.held[key]; ok {
		delete(net.held, key)
		return []raft.Message{m, old}
	} // genuine reordering
	if net.count%4 == 0 {
		net.held[key] = m
		return nil
	}
	if net.count%5 == 0 {
		return []raft.Message{m, m}
	}
	return []raft.Message{m}
}
func (net *network) isolate(id raft.NodeID, on bool) {
	for p := raft.NodeID(1); p <= 3; p++ {
		if p != id {
			net.blocked[id][p].Store(on)
			net.blocked[p][id].Store(on)
		}
	}
}

type testCluster struct {
	t         *testing.T
	nodes     [4]*Node
	configs   [4]Config
	network   *network
	client    *client.Client
	addresses []string
}

func newCluster(t *testing.T) *testCluster {
	t.Helper()
	c := &testCluster{t: t, network: &network{held: map[[2]raft.NodeID]raft.Message{}}}
	var dirs [4]string
	for id := 1; id <= 3; id++ {
		dirs[id] = t.TempDir()
	}
	peers := map[raft.NodeID]string{}
	listeners := map[raft.NodeID]net.Listener{}
	for id := raft.NodeID(1); id <= 3; id++ {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners[id] = l
		peers[id] = l.Addr().String()
		c.addresses = append(c.addresses, l.Addr().String())
	}
	t.Cleanup(func() {
		if c.client != nil {
			c.client.Close()
		}
		for id := 1; id <= 3; id++ {
			if c.nodes[id] != nil {
				c.nodes[id].Close()
			} else {
				listeners[raft.NodeID(id)].Close()
			}
		}
	})
	for id := raft.NodeID(1); id <= 3; id++ {
		cfg := Config{ID: id, Dir: dirs[id], Cluster: t.Name(), Peers: peers, Tick: 20 * time.Millisecond, RPCTimeout: 100 * time.Millisecond, CheckpointEvery: 8, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), Listener: listeners[id], filter: c.network.filter}
		c.configs[id] = cfg
		n, err := Start(cfg)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id] = n
	}
	var err error
	c.client, err = client.New(c.addresses)
	if err != nil {
		t.Fatal(err)
	}
	c.leader(0)
	return c
}

func (c *testCluster) leader(exclude raft.NodeID) raft.NodeID {
	c.t.Helper()
	end := time.Now().Add(8 * time.Second)
	for time.Now().Before(end) {
		for id := raft.NodeID(1); id <= 3; id++ {
			if id != exclude && c.nodes[id] != nil {
				v := c.nodes[id].Status()
				if v.Role == "Leader" && v.CommitIndex > 0 && v.CommitIndex == v.AppliedIndex {
					return id
				}
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	for id := 1; id <= 3; id++ {
		if c.nodes[id] != nil {
			c.t.Log(c.nodes[id].Status())
		}
	}
	c.t.Fatal("no leader with a committed current-term entry")
	return 0
}
func (c *testCluster) stop(id raft.NodeID) {
	c.t.Helper()
	if err := c.nodes[id].Close(); err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = nil
}
func (c *testCluster) restart(id raft.NodeID) {
	c.t.Helper()
	cfg := c.configs[id]
	cfg.Listener = nil
	n, err := Start(cfg)
	if err != nil {
		c.t.Fatal(err)
	}
	c.nodes[id] = n
}
func (c *testCluster) raw(id raft.NodeID) pb.KVClient {
	c.t.Helper()
	conn, err := grpc.NewClient(c.configs[id].Peers[id], grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		c.t.Fatal(err)
	}
	c.t.Cleanup(func() { conn.Close() })
	return pb.NewKVClient(conn)
}
func identity(clientID byte, seq uint64) *pb.RequestIdentity {
	id := make([]byte, 16)
	id[0] = clientID
	return &pb.RequestIdentity{ClientId: id, Sequence: seq}
}
func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestThreeNodesFailoverRetriesCatchupAndFullRestart(t *testing.T) {
	c := newCluster(t)
	ctx := testContext(t)
	w, err := c.client.Put(ctx, []byte("key"), []byte("durable"), identity(1, 1))
	if err != nil {
		t.Fatal(err)
	}
	leader := c.leader(0)
	c.stop(leader)
	c.leader(leader)
	r, err := c.client.Get(ctx, []byte("key"))
	if err != nil || !r.Found || string(r.Value) != "durable" {
		t.Fatalf("lost acknowledged write: %v %v", r, err)
	}
	dup, err := c.client.Put(ctx, []byte("key"), []byte("durable"), identity(1, 1))
	if err != nil || !dup.Duplicate || dup.MutationSequence != w.MutationSequence {
		t.Fatalf("retry reapplied: %v %v", dup, err)
	}
	if _, err = c.client.Put(ctx, []byte("key"), []byte("different"), identity(1, 1)); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("identity reuse: %v", err)
	}
	d, err := c.client.Delete(ctx, []byte("key"), identity(1, 2))
	if err != nil || !d.Existed {
		t.Fatalf("delete: %v %v", d, err)
	}
	c.restart(leader)
	end := time.Now().Add(6 * time.Second)
	caught := false
	for time.Now().Before(end) {
		if c.nodes[leader].Status().AppliedIndex >= d.AppliedIndex {
			caught = true
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !caught {
		t.Fatal("restarted follower did not catch up")
	}
	if _, err = c.client.Put(ctx, []byte("survive"), []byte("restart"), identity(2, 1)); err != nil {
		t.Fatal(err)
	}
	// Shut down every replica, then reconstruct from separate durable directories.
	for id := raft.NodeID(1); id <= 3; id++ {
		c.stop(id)
	}
	for id := raft.NodeID(1); id <= 3; id++ {
		c.restart(id)
	}
	c.leader(0)
	r, err = c.client.Get(ctx, []byte("survive"))
	if err != nil || !r.Found || string(r.Value) != "restart" {
		t.Fatalf("full restart lost write: %v %v", r, err)
	}
	r, err = c.client.Get(ctx, []byte("key"))
	if err != nil || r.Found {
		t.Fatalf("full restart resurrected deletion: %v %v", r, err)
	}
}

func TestMinorityCannotReadOrWriteAndDivergentTailIsRepaired(t *testing.T) {
	c := newCluster(t)
	ctx := testContext(t)
	if _, err := c.client.Put(ctx, []byte("k"), []byte("before"), identity(1, 1)); err != nil {
		t.Fatal(err)
	}
	old := c.leader(0)
	raw := c.raw(old)
	c.network.isolate(old, true)
	majority := c.leader(old)
	direct := c.raw(majority)
	if _, err := direct.Put(ctx, &pb.PutRequest{Key: []byte("k"), Value: []byte("majority"), Identity: identity(2, 1)}); err != nil {
		t.Fatal(err)
	}
	short, cancel := context.WithTimeout(context.Background(), 150*time.Millisecond)
	_, err := raw.Get(short, &pb.GetRequest{Key: []byte("k")})
	cancel()
	if err == nil {
		t.Fatal("isolated old leader served a read")
	}
	short, cancel = context.WithTimeout(context.Background(), 150*time.Millisecond)
	_, err = raw.Put(short, &pb.PutRequest{Key: []byte("k"), Value: []byte("minority"), Identity: identity(3, 1)})
	cancel()
	if err == nil {
		t.Fatal("isolated old leader acknowledged write")
	}
	c.network.isolate(old, false)
	r, err := c.client.Get(ctx, []byte("k"))
	if err != nil || string(r.Value) != "majority" {
		t.Fatalf("minority tail overwrote committed state: %v %v", r, err)
	}
	end := time.Now().Add(5 * time.Second)
	for time.Now().Before(end) {
		n := c.nodes[old].Status()
		if n.AppliedIndex >= r.AppliedIndex {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("divergent old leader did not catch up")
}

func TestRetryAfterCommittedResponseIsLost(t *testing.T) {
	c := newCluster(t)
	ctx := testContext(t)
	old := c.leader(0)
	// Discard the first successful RPC result, then change leaders. This is the
	// client's response-loss case: it cannot know whether the command committed.
	_, err := c.raw(old).Delete(ctx, &pb.DeleteRequest{Key: []byte("absent"), Identity: identity(8, 1)})
	if err != nil {
		t.Fatal(err)
	}
	c.stop(old)
	c.leader(old)
	r, err := c.client.Delete(ctx, []byte("absent"), identity(8, 1))
	if err != nil || !r.Duplicate || r.Existed {
		t.Fatalf("lost response retry: %v %v", r, err)
	}
}

func TestOversizedValueAndMalformedPeerMessages(t *testing.T) {
	c := newCluster(t)
	ctx := testContext(t)
	value := bytes.Repeat([]byte{9}, 1<<20)
	if _, err := c.client.Put(ctx, []byte("large"), value, identity(3, 1)); err != nil {
		t.Fatal(err)
	}
	r, err := c.client.Get(ctx, []byte("large"))
	if err != nil || !bytes.Equal(value, r.Value) {
		t.Fatalf("large command not replicated: %v", err)
	}
	n := c.nodes[1]
	for _, w := range []*pb.RaftEnvelope{nil, {}, {ClusterId: n.cluster[:], From: 99, To: 1, Term: 1}, {ClusterId: n.cluster[:], From: 2, To: 1, Term: 1, Type: 99}, {ClusterId: n.cluster[:], From: 2, To: 1, Term: 1, Type: uint32(raft.MsgAppend), Entries: []*pb.Entry{{Index: 9, Term: 1}}}} {
		if _, err := n.fromWire(w); err == nil {
			t.Fatalf("accepted malformed envelope %+v", w)
		}
	}
}

// History checking below searches legal sequential executions, constrained by
// invocation/response order. It uses returned values, not Raft indices, as the
// oracle, so a consistent-looking but stale response is still a test failure.
type operation struct {
	call, ret        uint64
	kind, key, value string
	found, existed   bool
}
type modelValue struct {
	present bool
	value   string
}

func linearizable(history []operation) bool {
	byKey := map[string][]operation{}
	for _, op := range history {
		byKey[op.key] = append(byKey[op.key], op)
	}
	for _, ops := range byKey {
		if len(ops) > 63 {
			return false
		}
		pre := make([]uint64, len(ops))
		for i := range ops {
			for j := range ops {
				if ops[j].ret < ops[i].call {
					pre[i] |= uint64(1) << j
				}
			}
		}
		type state struct {
			done  uint64
			value modelValue
		}
		bad := map[state]bool{}
		var search func(uint64, modelValue) bool
		search = func(done uint64, value modelValue) bool {
			if done == (uint64(1)<<len(ops))-1 {
				return true
			}
			s := state{done, value}
			if bad[s] {
				return false
			}
			for i, op := range ops {
				bit := uint64(1) << i
				if done&bit != 0 || pre[i]&done != pre[i] {
					continue
				}
				next := value
				switch op.kind {
				case "put":
					next = modelValue{true, op.value}
				case "delete":
					if op.existed != value.present {
						continue
					}
					next = modelValue{}
				case "get":
					if op.found != value.present || (op.found && op.value != value.value) {
						continue
					}
				default:
					return false
				}
				if search(done|bit, next) {
					return true
				}
			}
			bad[s] = true
			return false
		}
		if !search(0, modelValue{}) {
			return false
		}
	}
	return true
}

func TestHistoryCheckerRejectsStaleReads(t *testing.T) {
	good := []operation{{call: 1, ret: 4, kind: "put", key: "k", value: "v"}, {call: 2, ret: 3, kind: "get", key: "k"}}
	if !linearizable(good) {
		t.Fatal("rejected overlapping legal history")
	}
	bad := []operation{{call: 1, ret: 2, kind: "put", key: "k", value: "v"}, {call: 3, ret: 4, kind: "get", key: "k"}}
	if linearizable(bad) {
		t.Fatal("accepted stale read after acknowledged write")
	}
}

func TestLinearizabilityWithPartitionsReorderingAndCrashes(t *testing.T) {
	c := newCluster(t)
	c.network.noisy.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var clock atomic.Uint64
	var mu sync.Mutex
	var history []operation
	errs := make(chan error, 3)
	var workers sync.WaitGroup
	for worker := 0; worker < 3; worker++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			var seq uint64
			for i := 0; i < 10; i++ {
				op := operation{kind: []string{"put", "get", "delete", "get"}[i%4], key: fmt.Sprintf("key-%d", (i/4)%2), value: fmt.Sprintf("worker-%d-%d", worker, i)}
				op.call = clock.Add(1)
				var err error
				switch op.kind {
				case "put":
					seq++
					_, err = c.client.Put(ctx, []byte(op.key), []byte(op.value), identity(byte(worker+1), seq))
				case "delete":
					seq++
					var r *pb.WriteResponse
					r, err = c.client.Delete(ctx, []byte(op.key), identity(byte(worker+1), seq))
					if err == nil {
						op.existed = r.Existed
					}
				case "get":
					var r *pb.GetResponse
					r, err = c.client.Get(ctx, []byte(op.key))
					if err == nil {
						op.value = string(r.Value)
						op.found = r.Found
					}
				}
				op.ret = clock.Add(1)
				if err != nil {
					errs <- err
					return
				}
				mu.Lock()
				history = append(history, op)
				mu.Unlock()
			}
		}()
	}
	old := c.leader(0)
	c.network.isolate(old, true)
	time.Sleep(350 * time.Millisecond)
	c.network.isolate(old, false)
	// Crash a follower while requests are in flight, and recover its real WAL.
	follower := old%3 + 1
	c.stop(follower)
	time.Sleep(100 * time.Millisecond)
	c.restart(follower)
	workers.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
	if len(history) != 30 {
		t.Fatalf("incomplete history: %d", len(history))
	}
	if !linearizable(history) {
		t.Fatalf("nonlinearizable history: %+v", history)
	}
}

func TestSnapshotCatchupBeyondCompactedPrefix(t *testing.T) {
	c := newCluster(t)
	ctx := testContext(t)
	lead := c.leader(0)
	lag := lead%3 + 1
	c.stop(lag)
	for i := uint64(1); i <= 40; i++ {
		if _, err := c.client.Put(ctx, []byte("snap-key"), []byte(fmt.Sprint(i)), identity(60, i)); err != nil {
			t.Fatal(err)
		}
	}
	lead = c.leader(0)
	if c.nodes[lead].Status().CheckpointIndex < 32 {
		t.Fatal("leader did not compact")
	}
	c.restart(lag)
	end := time.Now().Add(5 * time.Second)
	for time.Now().Before(end) {
		if c.nodes[lag].Status().AppliedIndex >= c.nodes[lead].Status().AppliedIndex {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if c.nodes[lag].Status().SnapshotsInstalled == 0 {
		t.Fatal("lagging replica did not install a snapshot")
	}
	c.stop(lead) // The installed replica must be usable in the surviving quorum.
	r, err := c.client.Get(ctx, []byte("snap-key"))
	if err != nil || string(r.GetValue()) != "40" {
		t.Fatalf("snapshot catchup lost data: %v %v", r, err)
	}
	dup, err := c.client.Put(ctx, []byte("snap-key"), []byte("40"), identity(60, 40))
	if err != nil || !dup.GetDuplicate() {
		t.Fatalf("snapshot lost session: %v %v", dup, err)
	}
}

func TestPreVoteAndQuorumStepDown(t *testing.T) {
	c := newCluster(t)
	lead := c.leader(0)
	follower := lead%3 + 1
	term := c.nodes[follower].Status().Term
	c.network.isolate(follower, true)
	time.Sleep(900 * time.Millisecond)
	if got := c.nodes[follower].Status().Term; got != term {
		t.Fatalf("isolated pre-voter inflated term: %d to %d", term, got)
	}
	c.network.isolate(follower, false)
	time.Sleep(100 * time.Millisecond)
	lead = c.leader(0)
	c.network.isolate(lead, true)
	time.Sleep(900 * time.Millisecond)
	if c.nodes[lead].Status().Role == "Leader" {
		t.Fatal("leader did not step down after quorum loss")
	}
}
