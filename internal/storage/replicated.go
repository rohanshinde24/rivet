package storage

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
)

// ReplicatedState reuses the KV/session rules without the standalone engine's
// WAL or goroutine. Its sole owner applies entries only after Raft commits them.
type ReplicatedState struct {
	s     *stateMachine
	index uint64
	cfg   Config
}

// ReplicatedResult distinguishes deterministic client rejections from damaged
// committed bytes. The latter are returned as Apply's error and fault the node.
type ReplicatedResult struct {
	Index              uint64
	WriteIndex         uint64
	Existed, Duplicate bool
	Code               Code
	Message            string
}

func NewReplicatedState() *ReplicatedState {
	return &ReplicatedState{s: newStateMachine(), cfg: (Config{}).withDefaults()}
}

// EncodeWrite validates before proposal, using the same durable command schema
// as the single-node engine. Session ordering is decided at committed apply.
func EncodeWrite(kind OpKind, key, value []byte, id RequestIdentity) ([]byte, error) {
	if kind != OpPut && kind != OpDelete {
		return nil, newError(CodeInvalidArgument, "encode", "unknown operation")
	}
	if len(key) < 1 || len(key) > HardMaxKeyBytes || len(value) > HardMaxValueBytes || id.ClientID.IsZero() || id.RequestSequence == 0 || (kind == OpDelete && len(value) != 0) {
		return nil, newError(CodeInvalidArgument, "encode", "invalid key, value or request identity")
	}
	c := command{Kind: kind, Key: key, Value: value, ClientID: id.ClientID, Sequence: id.RequestSequence}
	return c.encode(nil), nil
}

func (r *ReplicatedState) Index() uint64                 { return r.index }
func (r *ReplicatedState) Get(key []byte) ([]byte, bool) { return r.s.get(key) }
func (r *ReplicatedState) Counts() (int, int)            { return len(r.s.kv), len(r.s.sessions) }

func (r *ReplicatedState) Apply(index uint64, data []byte) (ReplicatedResult, error) {
	res := ReplicatedResult{Index: index}
	if index != r.index+1 {
		return res, errorf(CodeCorruption, "applyCommitted", "index %d does not follow %d", index, r.index)
	}
	if len(data) == 0 {
		r.index = index
		return res, nil
	} // election/read quorum barrier
	c, err := decodeCommand(data, r.cfg.MaxKeyBytes, r.cfg.MaxValueBytes)
	if err != nil {
		return res, err
	}
	a, wr, err := r.s.admit(c, r.cfg.MaxSessions)
	if err == nil && a == admitExecute && c.Kind == OpPut {
		if _, exists := r.s.kv[string(c.Key)]; !exists && len(r.s.kv) >= r.cfg.MaxKeys {
			err = newError(CodeResourceExhausted, "applyCommitted", "key capacity reached")
		}
	}
	if err != nil {
		res.Code = CodeOf(err)
		res.Message = err.Error()
		r.index = index
		return res, nil
	}
	if a == admitExecute {
		// Storage's command sequence counts mutations, while r.index counts
		// all Raft entries (including no-ops, duplicates and rejections).
		wr, err = r.s.apply(c, r.s.applied+1, r.cfg.MaxKeys)
		if err != nil {
			return res, err
		}
	}
	res.WriteIndex = wr.AppliedSequence
	res.Existed = wr.Existed
	res.Duplicate = wr.Duplicate
	r.index = index
	return res, nil
}

// Checkpoint couples the existing checksummed snapshot with its exact Raft
// index/term. The outer checksum covers this coupling, not just the KV bytes.
func (r *ReplicatedState) Checkpoint(term uint64) []byte {
	b := []byte("RVTRSNP1")
	b = binary.LittleEndian.AppendUint64(b, r.index)
	b = binary.LittleEndian.AppendUint64(b, term)
	b = append(b, encodeSnapshot(r.s)...)
	return binary.LittleEndian.AppendUint32(b, crc32.Checksum(b, crc32cTable))
}

func RestoreReplicatedState(b []byte) (*ReplicatedState, uint64, error) {
	if len(b) < 28 || !bytes.Equal(b[:8], []byte("RVTRSNP1")) || binary.LittleEndian.Uint32(b[len(b)-4:]) != crc32.Checksum(b[:len(b)-4], crc32cTable) {
		return nil, 0, newError(CodeCorruption, "checkpoint", "invalid checkpoint")
	}
	r := NewReplicatedState()
	s, err := decodeSnapshot(b[24:len(b)-4], r.cfg)
	if err != nil {
		return nil, 0, err
	}
	r.s = s
	r.index = binary.LittleEndian.Uint64(b[8:])
	term := binary.LittleEndian.Uint64(b[16:])
	if r.index == 0 || term == 0 || s.applied > r.index {
		return nil, 0, newError(CodeCorruption, "checkpoint", "invalid included index/term")
	}
	return r, term, nil
}
