// Package node connects the deterministic Raft core to durable storage and gRPC.
package node

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	pb "github.com/rohanshinde24/rivet/api/rivet/v1"
	"github.com/rohanshinde24/rivet/internal/raft"
	"github.com/rohanshinde24/rivet/internal/raftdisk"
	"github.com/rohanshinde24/rivet/internal/storage"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

const MaxRPCBytes = 130 << 20

type Config struct {
	ID               raft.NodeID
	Peers            map[raft.NodeID]string
	Dir, Cluster     string
	Tick, RPCTimeout time.Duration
	CheckpointEvery  uint64
	Logger           *slog.Logger
	// Listener lets an embedding process reserve its configured address.
	Listener net.Listener
	// Tests inject dropped/duplicated/reordered traffic at the actual RPC edge.
	filter func(raft.Message) []raft.Message
	// Private instrumentation used by independently killable test processes.
	snapshotHook func(string)
	dial         func(context.Context, string) (net.Conn, error)
}

type work struct {
	ctx       context.Context
	data, key []byte
	read      bool
	reply     chan result
}
type result struct {
	read  *pb.GetResponse
	write *pb.WriteResponse
	err   error
}
type pending struct {
	term raft.Term
	work work
}

// Node owns one fixed group's replica. Only run touches core/store/state.
type Node struct {
	installed  uint64
	cfg        Config
	cluster    [32]byte
	core       *raft.Node
	store      *raftdisk.Store
	state      *storage.ReplicatedState
	checkpoint uint64
	ctx        context.Context
	cancel     context.CancelFunc
	requests   chan work
	incoming   chan raft.Message
	queues     map[raft.NodeID]chan raft.Message
	conns      []*grpc.ClientConn
	server     *grpc.Server
	listener   net.Listener
	done       chan struct{}
	wg         sync.WaitGroup
	closeOnce  sync.Once
	closeErr   error
	view       atomic.Pointer[pb.StatusResponse]
	dropped    atomic.Uint64
	pending    map[raft.Index]pending
}

func clusterIdentity(cfg Config) [32]byte {
	ids := make([]raft.NodeID, 0, len(cfg.Peers))
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	b := []byte("rivet.cluster.v1\x00" + cfg.Cluster)
	for _, id := range ids {
		address := cfg.Peers[raft.NodeID(id)]
		b = binary.LittleEndian.AppendUint64(b, uint64(id))
		b = binary.LittleEndian.AppendUint32(b, uint32(len(address)))
		b = append(b, address...)
	}
	return sha256.Sum256(b)
}

func Start(cfg Config) (*Node, error) {
	if cfg.ID == 0 || cfg.Dir == "" || len(cfg.Peers) != 3 || cfg.Peers[cfg.ID] == "" {
		return nil, errors.New("node requires an ID, data directory, and three fixed peers including itself")
	}
	peers := make(map[raft.NodeID]string, len(cfg.Peers))
	ids := make([]raft.NodeID, 0, 3)
	addresses := map[string]bool{}
	for id, addr := range cfg.Peers {
		if id == 0 || addr == "" || addresses[addr] {
			return nil, errors.New("peer IDs and addresses must be nonzero and unique")
		}
		if _, _, err := net.SplitHostPort(addr); err != nil {
			return nil, fmt.Errorf("invalid peer address: %w", err)
		}
		addresses[addr] = true
		peers[id] = addr
		ids = append(ids, id)
	}
	cfg.Peers = peers
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	if cfg.Cluster == "" {
		cfg.Cluster = "rivet-local"
	}
	if cfg.Tick == 0 {
		cfg.Tick = 100 * time.Millisecond
	}
	if cfg.RPCTimeout == 0 {
		cfg.RPCTimeout = 300 * time.Millisecond
	}
	if cfg.CheckpointEvery == 0 {
		cfg.CheckpointEvery = 128
	}
	if cfg.Logger == nil {
		cfg.Logger = slog.Default()
	}
	if cfg.Tick < time.Millisecond || cfg.RPCTimeout < time.Millisecond {
		return nil, errors.New("tick and RPC timeout must be at least 1ms")
	}
	n := &Node{cfg: cfg, state: storage.NewReplicatedState(), requests: make(chan work, 128), incoming: make(chan raft.Message, 128), queues: map[raft.NodeID]chan raft.Message{}, done: make(chan struct{}), pending: map[raft.Index]pending{}}
	n.cluster = clusterIdentity(cfg)
	idBytes := binary.LittleEndian.AppendUint64(append([]byte(nil), n.cluster[:]...), uint64(cfg.ID))
	diskID := sha256.Sum256(idBytes)
	var err error
	n.store, err = raftdisk.Open(cfg.Dir, diskID)
	if err != nil {
		return nil, err
	}
	if cfg.snapshotHook != nil {
		n.store.SetPublicationHook(cfg.snapshotHook)
	}
	fail := func(err error) (*Node, error) { n.store.Close(); return nil, err }
	b, e := os.ReadFile(filepath.Join(cfg.Dir, "state.snap"))
	if len(n.store.Snapshot()) > 0 {
		b = n.store.Snapshot()
		e = nil
	}
	if e == nil {
		var term uint64
		n.state, term, err = storage.RestoreReplicatedState(b)
		if err != nil {
			return fail(err)
		}
		logTerm, e := n.store.Term(raft.Index(n.state.Index()))
		if e != nil || uint64(logTerm) != term {
			return fail(errors.New("checkpoint does not match durable Raft log"))
		}
		n.checkpoint = n.state.Index()
	} else if !os.IsNotExist(e) {
		return fail(e)
	}
	n.core, err = raft.NewNode(raft.Config{ID: cfg.ID, Peers: ids, Seed: int64(cfg.ID) * 7919, PreVote: true, CheckQuorum: true, Applied: raft.Index(n.state.Index())}, n.store, n.store.HardState())
	if err != nil {
		return fail(err)
	}
	n.listener = cfg.Listener
	if n.listener == nil {
		n.listener, err = net.Listen("tcp", cfg.Peers[cfg.ID])
		if err != nil {
			return fail(err)
		}
	}
	n.ctx, n.cancel = context.WithCancel(context.Background())
	n.server = grpc.NewServer(grpc.MaxRecvMsgSize(MaxRPCBytes), grpc.MaxSendMsgSize(MaxRPCBytes), grpc.MaxConcurrentStreams(128))
	srv := &rpcServer{n: n}
	pb.RegisterKVServer(n.server, srv)
	pb.RegisterRaftTransportServer(n.server, srv)
	for _, id := range ids {
		if id == cfg.ID {
			continue
		}
		opts := []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(MaxRPCBytes), grpc.MaxCallSendMsgSize(MaxRPCBytes))}
		if cfg.dial != nil {
			opts = append(opts, grpc.WithContextDialer(cfg.dial))
		}
		conn, e := grpc.NewClient(cfg.Peers[id], opts...)
		if e != nil {
			n.cancel()
			for _, c := range n.conns {
				c.Close()
			}
			n.listener.Close()
			return fail(e)
		}
		n.conns = append(n.conns, conn)
		q := make(chan raft.Message, 32)
		n.queues[id] = q
		n.wg.Add(1)
		go n.sender(q, pb.NewRaftTransportClient(conn))
	}
	n.publish("")
	go n.run()
	go func() {
		if err := n.server.Serve(n.listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			cfg.Logger.Error("gRPC server stopped", "error", err)
			n.cancel()
		}
	}()
	return n, nil
}

func (n *Node) Done() <-chan struct{} { return n.done }
func (n *Node) Status() *pb.StatusResponse {
	v := n.view.Load()
	if v == nil {
		return &pb.StatusResponse{}
	}
	// Never return a mutable reference to the owner's published view.
	return &pb.StatusResponse{NodeId: v.NodeId, Term: v.Term, Role: v.Role, LeaderId: v.LeaderId, CommitIndex: v.CommitIndex, AppliedIndex: v.AppliedIndex, LastLogIndex: v.LastLogIndex, Keys: v.Keys, Sessions: v.Sessions, PendingRequests: v.PendingRequests, OutboundDropped: n.dropped.Load(), FirstLogIndex: v.FirstLogIndex, SnapshotsInstalled: v.SnapshotsInstalled, Fault: v.Fault, CheckpointIndex: v.CheckpointIndex}
}

func (n *Node) Close() error {
	n.closeOnce.Do(func() {
		n.cancel()
		n.server.Stop()
		<-n.done
		n.wg.Wait()
		for _, c := range n.conns {
			c.Close()
		}
		n.closeErr = n.store.Close()
	})
	return n.closeErr
}

func (n *Node) publish(fault string) {
	s := n.core.Status()
	keys, sessions := n.state.Counts()
	n.view.Store(&pb.StatusResponse{NodeId: uint64(s.ID), Term: uint64(s.Term), Role: s.Role.String(), LeaderId: uint64(s.Leader), CommitIndex: uint64(s.Commit), AppliedIndex: n.state.Index(), LastLogIndex: uint64(s.LastIndex), Keys: uint64(keys), Sessions: uint64(sessions), PendingRequests: uint64(len(n.pending)), FirstLogIndex: uint64(n.store.FirstIndex()), SnapshotsInstalled: n.installed, Fault: fault, CheckpointIndex: n.checkpoint})
}

func (n *Node) rpcError(code codes.Code, reason, outcome string) error {
	v := n.view.Load()
	leader := raft.NodeID(0)
	if v != nil {
		leader = raft.NodeID(v.LeaderId)
	}
	s := status.New(code, reason)
	with, err := s.WithDetails(&pb.ErrorDetail{Reason: reason, ExecutionStatus: outcome, LeaderId: uint64(leader), LeaderAddress: n.cfg.Peers[leader]})
	if err == nil {
		s = with
	}
	return s.Err()
}

func (n *Node) execute(w work) result {
	w.reply = make(chan result, 1)
	select {
	case <-w.ctx.Done():
		return result{err: status.FromContextError(w.ctx.Err()).Err()}
	default:
	}
	select {
	case <-n.done:
		return result{err: n.rpcError(codes.Unavailable, "NODE_STOPPED", "NOT_EXECUTED")}
	case n.requests <- w:
	default:
		return result{err: n.rpcError(codes.ResourceExhausted, "REQUEST_QUEUE_FULL", "NOT_EXECUTED")}
	}
	select {
	case r := <-w.reply:
		return r
	case <-w.ctx.Done():
		return result{err: n.rpcError(status.Code(status.FromContextError(w.ctx.Err()).Err()), "REQUEST_CANCELED", "UNKNOWN")}
	case <-n.done:
		return result{err: n.rpcError(codes.Unavailable, "NODE_STOPPED", "UNKNOWN")}
	}
}

func (n *Node) run() {
	ticker := time.NewTicker(n.cfg.Tick)
	defer ticker.Stop()
	defer close(n.done)
	defer func() {
		for _, p := range n.pending {
			p.work.reply <- result{err: n.rpcError(codes.Unavailable, "NODE_STOPPED", "UNKNOWN")}
		}
		n.cancel()
	}()
	for {
		var ev raft.Event
		select {
		case <-n.ctx.Done():
			return
		case <-ticker.C:
			ev = raft.Event{Type: raft.EventTick}
			for i, p := range n.pending {
				if p.work.ctx.Err() != nil {
					delete(n.pending, i)
				}
			}
		case m := <-n.incoming:
			// A remote response must not cause the core to index outside its log.
			if m.Type == raft.MsgAppendResp && !m.Reject && m.MatchIndex > n.core.Status().LastIndex {
				continue
			}
			ev = raft.Event{Type: raft.EventMessage, Message: m}
		case w := <-n.requests:
			if w.ctx.Err() != nil {
				w.reply <- result{err: status.FromContextError(w.ctx.Err()).Err()}
				continue
			}
			s := n.core.Status()
			if s.Role != raft.Leader {
				w.reply <- result{err: n.rpcError(codes.FailedPrecondition, "NOT_LEADER", "NOT_EXECUTED")}
				continue
			}
			if len(n.pending) >= 256 || s.LastIndex-s.Commit >= 256 {
				w.reply <- result{err: n.rpcError(codes.ResourceExhausted, "PROPOSAL_BACKLOG_FULL", "NOT_EXECUTED")}
				continue
			}
			n.pending[s.LastIndex+1] = pending{term: s.Term, work: w}
			ev = raft.Event{Type: raft.EventPropose, Data: w.data}
		}
		if err := n.core.Step(ev); err != nil {
			n.publish(err.Error())
			return
		}
		s := n.core.Status()
		for i, p := range n.pending {
			if p.term != s.Term || s.Role != raft.Leader {
				p.work.reply <- result{err: n.rpcError(codes.Unavailable, "LEADERSHIP_CHANGED", "UNKNOWN")}
				delete(n.pending, i)
			}
		}
		if err := n.drain(); err != nil {
			n.publish(err.Error())
			n.cfg.Logger.Error("replica faulted", "node", n.cfg.ID, "error", err)
			return
		}
		n.publish("")
	}
}

func (n *Node) drain() error {
	for {
		r := n.core.Ready()
		if r.IsEmpty() {
			return nil
		}
		if err := n.store.Save(r.HardState, r.Entries); err != nil {
			return err
		}
		if r.Snapshot != nil {
			restored, term, err := storage.RestoreReplicatedState(r.Snapshot.Data)
			if err != nil || restored.Index() != uint64(r.Snapshot.Index) || term != uint64(r.Snapshot.Term) {
				return errors.New("invalid installed snapshot")
			}
			if err = n.store.Compact(r.Snapshot.Index, r.Snapshot.Term, r.Snapshot.Data, true); err != nil {
				return err
			}
			n.installed++
			n.state = restored
			n.checkpoint = restored.Index()
			if n.cfg.snapshotHook != nil {
				n.cfg.snapshotHook("install-before-ack")
			}
		}
		for _, m := range r.Messages {
			if m.Type == raft.MsgSnapshot {
				m.Snapshot = &raft.Snapshot{Index: m.Snapshot.Index, Term: m.Snapshot.Term, Data: n.store.Snapshot()}
			}
			q := n.queues[m.To]
			select {
			case q <- m:
			default:
				n.dropped.Add(1)
			}
		}
		for _, e := range r.CommittedEntries {
			res, err := n.state.Apply(uint64(e.Index), e.Data)
			if err != nil {
				return err
			}
			if p, ok := n.pending[e.Index]; ok {
				delete(n.pending, e.Index)
				if p.term != e.Term {
					p.work.reply <- result{err: n.rpcError(codes.Unavailable, "PROPOSAL_REPLACED", "UNKNOWN")}
					continue
				}
				if p.work.read {
					value, found := n.state.Get(p.work.key)
					p.work.reply <- result{read: &pb.GetResponse{Value: value, Found: found, AppliedIndex: uint64(e.Index)}}
				} else if res.Code != storage.CodeUnknown {
					code := codes.FailedPrecondition
					if res.Code == storage.CodeResourceExhausted {
						code = codes.ResourceExhausted
					}
					p.work.reply <- result{err: n.rpcError(code, res.Code.String(), "NOT_EXECUTED")}
				} else {
					p.work.reply <- result{write: &pb.WriteResponse{AppliedIndex: res.Index, MutationSequence: res.WriteIndex, Existed: res.Existed, Duplicate: res.Duplicate}}
				}
			}
		}
		n.core.Advance(r)
		if n.state.Index()-n.checkpoint >= n.cfg.CheckpointEvery {
			term, err := n.store.Term(raft.Index(n.state.Index()))
			if err != nil {
				return err
			}
			if err = n.store.Compact(raft.Index(n.state.Index()), term, n.state.Checkpoint(uint64(term)), false); err != nil {
				return err
			}
			n.checkpoint = n.state.Index()
		}
	}
}

func (n *Node) sender(q <-chan raft.Message, client pb.RaftTransportClient) {
	defer n.wg.Done()
	for {
		select {
		case <-n.ctx.Done():
			return
		case m := <-q:
			messages := []raft.Message{m}
			if n.cfg.filter != nil {
				messages = n.cfg.filter(m)
			}
			for _, msg := range messages {
				ctx, cancel := context.WithTimeout(n.ctx, n.cfg.RPCTimeout)
				_, err := client.Deliver(ctx, toWire(n.cluster, msg))
				cancel()
				if err != nil {
					n.dropped.Add(1)
				}
			}
		}
	}
}

type rpcServer struct {
	pb.UnimplementedKVServer
	pb.UnimplementedRaftTransportServer
	n *Node
}

func deadline(ctx context.Context) (context.Context, context.CancelFunc) {
	if _, ok := ctx.Deadline(); ok {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, 5*time.Second)
}
func validKey(k []byte) bool { return len(k) > 0 && len(k) <= storage.HardMaxKeyBytes }

func (s *rpcServer) Get(ctx context.Context, r *pb.GetRequest) (*pb.GetResponse, error) {
	if !validKey(r.GetKey()) {
		return nil, s.n.rpcError(codes.InvalidArgument, "INVALID_KEY", "NOT_EXECUTED")
	}
	ctx, cancel := deadline(ctx)
	defer cancel()
	res := s.n.execute(work{ctx: ctx, read: true, key: bytes.Clone(r.Key)})
	return res.read, res.err
}
func (s *rpcServer) Put(ctx context.Context, r *pb.PutRequest) (*pb.WriteResponse, error) {
	return s.write(ctx, storage.OpPut, r.GetKey(), r.GetValue(), r.GetIdentity())
}
func (s *rpcServer) Delete(ctx context.Context, r *pb.DeleteRequest) (*pb.WriteResponse, error) {
	return s.write(ctx, storage.OpDelete, r.GetKey(), nil, r.GetIdentity())
}
func (s *rpcServer) write(ctx context.Context, kind storage.OpKind, key, value []byte, id *pb.RequestIdentity) (*pb.WriteResponse, error) {
	if len(id.GetClientId()) != 16 {
		return nil, s.n.rpcError(codes.InvalidArgument, "INVALID_IDENTITY", "NOT_EXECUTED")
	}
	var identity storage.RequestIdentity
	copy(identity.ClientID[:], id.ClientId)
	identity.RequestSequence = id.Sequence
	b, err := storage.EncodeWrite(kind, key, value, identity)
	if err != nil {
		return nil, s.n.rpcError(codes.InvalidArgument, "INVALID_COMMAND", "NOT_EXECUTED")
	}
	ctx, cancel := deadline(ctx)
	defer cancel()
	res := s.n.execute(work{ctx: ctx, data: b})
	return res.write, res.err
}
func (s *rpcServer) Status(context.Context, *pb.StatusRequest) (*pb.StatusResponse, error) {
	return s.n.Status(), nil
}
func (s *rpcServer) Deliver(ctx context.Context, w *pb.RaftEnvelope) (*pb.Delivered, error) {
	m, err := s.n.fromWire(w)
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	select {
	case <-s.n.done:
		return nil, status.Error(codes.Unavailable, "node stopped")
	case <-ctx.Done():
		return nil, status.FromContextError(ctx.Err()).Err()
	case s.n.incoming <- m:
		return &pb.Delivered{}, nil
	default:
		return nil, status.Error(codes.ResourceExhausted, "Raft inbox full")
	}
}

func toWire(cluster [32]byte, m raft.Message) *pb.RaftEnvelope {
	w := &pb.RaftEnvelope{ClusterId: cluster[:], PreVoteTerm: uint64(m.PreVoteTerm), Type: uint32(m.Type), From: uint64(m.From), To: uint64(m.To), Term: uint64(m.Term), LastLogIndex: uint64(m.LastLogIndex), LastLogTerm: uint64(m.LastLogTerm), PrevLogIndex: uint64(m.PrevLogIndex), PrevLogTerm: uint64(m.PrevLogTerm), LeaderCommit: uint64(m.LeaderCommit), Reject: m.Reject, MatchIndex: uint64(m.MatchIndex), RejectHint: uint64(m.RejectHint), RejectTerm: uint64(m.RejectTerm)}
	if m.Snapshot != nil {
		w.Snapshot = m.Snapshot.Data
		w.SnapshotIndex = uint64(m.Snapshot.Index)
		w.SnapshotTerm = uint64(m.Snapshot.Term)
	}
	for _, e := range m.Entries {
		w.Entries = append(w.Entries, &pb.Entry{Index: uint64(e.Index), Term: uint64(e.Term), Data: e.Data})
	}
	return w
}
func (n *Node) fromWire(w *pb.RaftEnvelope) (raft.Message, error) {
	bad := errors.New("invalid Raft envelope")
	if w == nil || !bytes.Equal(w.ClusterId, n.cluster[:]) || w.Type > uint32(raft.MsgPreVoteResp) || w.From == uint64(n.cfg.ID) || n.cfg.Peers[raft.NodeID(w.From)] == "" || w.To != uint64(n.cfg.ID) || (w.Term == 0 && w.Type != uint32(raft.MsgPreVoteResp)) || len(w.Entries) > raft.DefaultMaxEntriesPerMsg {
		return raft.Message{}, bad
	}
	m := raft.Message{PreVoteTerm: raft.Term(w.PreVoteTerm), Type: raft.MessageType(w.Type), From: raft.NodeID(w.From), To: raft.NodeID(w.To), Term: raft.Term(w.Term), LastLogIndex: raft.Index(w.LastLogIndex), LastLogTerm: raft.Term(w.LastLogTerm), PrevLogIndex: raft.Index(w.PrevLogIndex), PrevLogTerm: raft.Term(w.PrevLogTerm), LeaderCommit: raft.Index(w.LeaderCommit), Reject: w.Reject, MatchIndex: raft.Index(w.MatchIndex), RejectHint: raft.Index(w.RejectHint), RejectTerm: raft.Term(w.RejectTerm)}
	if m.Type == raft.MsgSnapshot {
		state, term, err := storage.RestoreReplicatedState(w.Snapshot)
		if err != nil || state.Index() != w.SnapshotIndex || term != w.SnapshotTerm || term > w.Term {
			return raft.Message{}, bad
		}
		m.Snapshot = &raft.Snapshot{Index: raft.Index(w.SnapshotIndex), Term: raft.Term(term), Data: bytes.Clone(w.Snapshot)}
	} else if len(w.Snapshot) > 0 {
		return raft.Message{}, bad
	}
	if m.Type != raft.MsgAppend && len(w.Entries) > 0 {
		return raft.Message{}, bad
	}
	if (w.PrevLogIndex == 0) != (w.PrevLogTerm == 0) || w.PrevLogTerm > w.Term || w.LastLogTerm > w.Term {
		return raft.Message{}, bad
	}
	var size int
	for i, e := range w.Entries {
		if e == nil || e.Index != w.PrevLogIndex+uint64(i)+1 || e.Term == 0 || e.Term > w.Term || e.Term < w.PrevLogTerm || len(e.Data) > storage.HardMaxFramePayloadBytes || (i > 0 && e.Term < w.Entries[i-1].Term) {
			return raft.Message{}, bad
		}
		size += 16 + len(e.Data)
		if size > raft.DefaultMaxBytesPerMsg && i > 0 {
			return raft.Message{}, bad
		}
		m.Entries = append(m.Entries, raft.Entry{Index: raft.Index(e.Index), Term: raft.Term(e.Term), Data: bytes.Clone(e.Data)})
	}
	return m, nil
}
