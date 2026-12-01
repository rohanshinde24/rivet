// Package raftdisk persists a fixed group's Raft promises as atomic WAL batches.
package raftdisk

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sort"
	"syscall"

	"github.com/rohanshinde24/rivet/internal/raft"
)

const (
	headerSize    = 40
	frameHeader   = 20
	maxBatch      = 4 << 20
	MaxLogBytes   = 128 << 20
	MaxWALBytes   = 512 << 20
	MaxLogEntries = 100_000
)

var table = crc32.MakeTable(crc32.Castagnoli)

// Identity binds durable state and network traffic to a fixed group.
func Identity(id raft.NodeID, peers []raft.NodeID) [32]byte {
	p := append([]raft.NodeID(nil), peers...)
	sort.Slice(p, func(i, j int) bool { return p[i] < p[j] })
	b := []byte("rivet.group.v1\x00")
	b = binary.LittleEndian.AppendUint64(b, uint64(id))
	for _, peer := range p {
		b = binary.LittleEndian.AppendUint64(b, uint64(peer))
	}
	return sha256.Sum256(b)
}

// Store is owned exclusively by the node's event loop. No mutator other than
// Save is permitted: truncation and replacement must share one durable frame.
type Store struct {
	publish         func(string, string, []byte) error
	snapshot        []byte
	header          []byte
	dir             string
	f, lock         *os.File
	log             *raft.MemoryLog
	hard            raft.HardState
	sequence        uint64
	size, liveBytes int64
	fault           error
	write           func(*os.File, []byte) (int, error)
	sync            func(*os.File) error
}

func Open(dir string, identity [32]byte) (_ *Store, err error) {
	if err = os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	// Persist creation of this node's directory before publishing its WAL.
	if err = SyncDir(filepath.Dir(dir)); err != nil {
		return nil, err
	}
	s := &Store{publish: Publish, dir: dir, log: raft.NewMemoryLog(), write: func(f *os.File, b []byte) (int, error) { return f.Write(b) }, sync: func(f *os.File) error { return f.Sync() }}
	s.lock, err = os.OpenFile(filepath.Join(dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	if err = syscall.Flock(int(s.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		s.lock.Close()
		return nil, fmt.Errorf("raft directory already owned: %w", err)
	}
	defer func() {
		if err != nil {
			s.Close()
		}
	}()
	s.f, err = os.OpenFile(filepath.Join(dir, "raft.wal"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, err
	}
	info, err := s.f.Stat()
	if err != nil {
		return nil, err
	}
	h := make([]byte, headerSize)
	copy(h, "RVTRWAL1")
	copy(h[8:], identity[:])
	s.header = bytes.Clone(h)
	if info.Size() == 0 {
		if err = writeFull(s.f, h, s.write); err != nil {
			return nil, err
		}
		if err = s.f.Sync(); err != nil {
			return nil, err
		}
		if err = SyncDir(dir); err != nil {
			return nil, err
		}
	} else {
		got := make([]byte, headerSize)
		if _, err = io.ReadFull(s.f, got); err != nil {
			return nil, fmt.Errorf("corrupt WAL header: %w", err)
		}
		if !bytes.Equal(got, h) {
			return nil, errors.New("WAL identity or format mismatch")
		}
	}
	s.size = headerSize
	if _, err = s.f.Seek(headerSize, io.SeekStart); err != nil {
		return nil, err
	}
	for {
		fh := make([]byte, frameHeader)
		n, e := io.ReadFull(s.f, fh)
		if e == io.EOF && n == 0 {
			break
		}
		if e == io.EOF || e == io.ErrUnexpectedEOF {
			err = s.trimTail()
			if err != nil {
				return nil, err
			}
			break
		}
		if e != nil {
			return nil, e
		}
		length := binary.LittleEndian.Uint32(fh[4:8])
		if string(fh[:4]) == "RVTS" && s.sequence == 0 && s.size == headerSize {
			if length > MaxLogBytes+1024 || length < 32 {
				return nil, errors.New("invalid snapshot record size")
			}
			body := make([]byte, int(length))
			if _, err = io.ReadFull(s.f, body); err != nil {
				return nil, err
			}
			if crc32.Update(crc32.Checksum(fh[:16], table), table, body) != binary.LittleEndian.Uint32(fh[16:]) {
				return nil, errors.New("snapshot record checksum mismatch")
			}
			s.log = raft.NewMemoryLogAt(raft.Index(binary.LittleEndian.Uint64(body)), raft.Term(binary.LittleEndian.Uint64(body[8:])))
			s.hard = raft.HardState{Term: raft.Term(binary.LittleEndian.Uint64(body[16:])), Vote: raft.NodeID(binary.LittleEndian.Uint64(body[24:]))}
			s.snapshot = bytes.Clone(body[32:])
			s.size += int64(frameHeader + len(body))
			continue
		}
		if string(fh[:4]) != "RVTB" || length > maxBatch || length < 5 || binary.LittleEndian.Uint64(fh[8:16]) != s.sequence+1 {
			return nil, errors.New("corrupt WAL transaction header")
		}
		body := make([]byte, int(length))
		if _, e = io.ReadFull(s.f, body); e == io.EOF || e == io.ErrUnexpectedEOF {
			err = s.trimTail()
			if err != nil {
				return nil, err
			}
			break
		}
		if e != nil {
			return nil, e
		}
		crc := crc32.Update(crc32.Checksum(fh[:16], table), table, body)
		if crc != binary.LittleEndian.Uint32(fh[16:20]) {
			return nil, errors.New("WAL transaction checksum mismatch")
		}
		hs, ents, e := decode(body)
		if e != nil {
			return nil, e
		}
		next, hard, live, e := s.prepare(hs, ents)
		if e != nil {
			return nil, fmt.Errorf("invalid WAL transaction: %w", e)
		}
		s.log, s.hard, s.liveBytes = next, hard, live
		s.sequence++
		s.size += int64(frameHeader + len(body))
		if s.size > MaxWALBytes {
			return nil, errors.New("WAL exceeds size limit")
		}
	}
	_, err = s.f.Seek(s.size, io.SeekStart)
	return s, err
}

func (s *Store) trimTail() error {
	if err := s.f.Truncate(s.size); err != nil {
		return err
	}
	return s.f.Sync()
}

func (s *Store) prepare(hs *raft.HardState, ents []raft.Entry) (*raft.MemoryLog, raft.HardState, int64, error) {
	hard := s.hard
	if hs != nil {
		if hs.Term < hard.Term || (hs.Term == hard.Term && hard.Vote != 0 && hs.Vote != hard.Vote) {
			return nil, hard, 0, errors.New("term/vote regressed")
		}
		hard = *hs
	}
	all, _ := s.log.Entries(s.log.FirstIndex(), s.log.LastIndex()+1, ^uint64(0))
	// Validate on a candidate copy. Failed saves never mutate the core's view.
	base := s.log.FirstIndex() - 1
	term, _ := s.log.Term(base)
	next := raft.NewMemoryLogAt(base, term)
	if err := next.Append(all); err != nil {
		return nil, hard, 0, err
	}
	for i, e := range ents {
		if e.Index == 0 || e.Term == 0 || e.Term > hard.Term || len(e.Data) > 2<<20 || (i > 0 && (e.Index != ents[i-1].Index+1 || e.Term < ents[i-1].Term)) {
			return nil, hard, 0, errors.New("invalid log entry")
		}
	}
	if len(ents) > 0 {
		prev, err := next.Term(ents[0].Index - 1)
		if err != nil || prev > ents[0].Term {
			return nil, hard, 0, errors.New("entry does not continue log")
		}
	}
	if err := raft.ApplyEntries(next, ents); err != nil {
		return nil, hard, 0, err
	}
	all, _ = next.Entries(next.FirstIndex(), next.LastIndex()+1, ^uint64(0))
	var live int64
	for _, e := range all {
		live += int64(24 + len(e.Data))
	}
	if live > MaxLogBytes || next.LastIndex()-next.FirstIndex()+1 > MaxLogEntries {
		return nil, hard, 0, errors.New("retained log limit reached")
	}
	return next, hard, live, nil
}

// Save durably writes both promises and suffix replacement in one transaction.
// Any I/O error poisons this instance; no dependent message may then be sent.
func (s *Store) Save(hs *raft.HardState, ents []raft.Entry) error {
	if s.fault != nil {
		return s.fault
	}
	if hs == nil && len(ents) == 0 {
		return nil
	}
	next, hard, live, err := s.prepare(hs, ents)
	if err != nil {
		return err
	}
	body := encode(hs, ents)
	if len(body) > maxBatch || s.size+int64(frameHeader+len(body)) > MaxWALBytes {
		return errors.New("WAL size limit reached")
	}
	fh := make([]byte, frameHeader)
	copy(fh, "RVTB")
	binary.LittleEndian.PutUint32(fh[4:], uint32(len(body)))
	binary.LittleEndian.PutUint64(fh[8:], s.sequence+1)
	binary.LittleEndian.PutUint32(fh[16:], crc32.Update(crc32.Checksum(fh[:16], table), table, body))
	if err = writeFull(s.f, append(fh, body...), s.write); err == nil {
		err = s.sync(s.f)
	}
	if err != nil {
		s.fault = fmt.Errorf("raft durability failure: %w", err)
		return s.fault
	}
	s.log, s.hard, s.liveBytes = next, hard, live
	s.sequence++
	s.size += int64(frameHeader + len(body))
	return nil
}

func (s *Store) HardState() raft.HardState            { return s.hard }
func (s *Store) FirstIndex() raft.Index               { return s.log.FirstIndex() }
func (s *Store) LastIndex() raft.Index                { return s.log.LastIndex() }
func (s *Store) Term(i raft.Index) (raft.Term, error) { return s.log.Term(i) }
func (s *Store) Entries(lo, hi raft.Index, max uint64) ([]raft.Entry, error) {
	return s.log.Entries(lo, hi, max)
}
func (s *Store) Append([]raft.Entry) error       { return errors.New("use atomic Store.Save") }
func (s *Store) TruncateSuffix(raft.Index) error { return errors.New("use atomic Store.Save") }
func (s *Store) Close() error {
	var err error
	if s.f != nil {
		err = s.f.Close()
		s.f = nil
	}
	if s.lock != nil {
		e := s.lock.Close()
		s.lock = nil
		err = errors.Join(err, e)
	}
	return err
}

func encode(hs *raft.HardState, ents []raft.Entry) []byte {
	b := []byte{0}
	if hs != nil {
		b[0] = 1
		b = binary.LittleEndian.AppendUint64(b, uint64(hs.Term))
		b = binary.LittleEndian.AppendUint64(b, uint64(hs.Vote))
	}
	b = binary.LittleEndian.AppendUint32(b, uint32(len(ents)))
	for _, e := range ents {
		b = binary.LittleEndian.AppendUint64(b, uint64(e.Index))
		b = binary.LittleEndian.AppendUint64(b, uint64(e.Term))
		b = binary.LittleEndian.AppendUint32(b, uint32(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

func decode(b []byte) (*raft.HardState, []raft.Entry, error) {
	bad := errors.New("invalid WAL transaction encoding")
	if len(b) < 5 || b[0] > 1 {
		return nil, nil, bad
	}
	flag := b[0]
	b = b[1:]
	var hs *raft.HardState
	if flag == 1 {
		if len(b) < 20 {
			return nil, nil, bad
		}
		hs = &raft.HardState{Term: raft.Term(binary.LittleEndian.Uint64(b)), Vote: raft.NodeID(binary.LittleEndian.Uint64(b[8:]))}
		b = b[16:]
	}
	n := binary.LittleEndian.Uint32(b)
	b = b[4:]
	if uint64(n) > uint64(len(b)/20) {
		return nil, nil, bad
	}
	ents := make([]raft.Entry, 0, int(n))
	for range n {
		if len(b) < 20 {
			return nil, nil, bad
		}
		e := raft.Entry{Index: raft.Index(binary.LittleEndian.Uint64(b)), Term: raft.Term(binary.LittleEndian.Uint64(b[8:]))}
		l := binary.LittleEndian.Uint32(b[16:])
		b = b[20:]
		if uint64(l) > uint64(len(b)) {
			return nil, nil, bad
		}
		e.Data = bytes.Clone(b[:l])
		b = b[l:]
		ents = append(ents, e)
	}
	if len(b) != 0 {
		return nil, nil, bad
	}
	return hs, ents, nil
}

func writeFull(f *os.File, b []byte, write func(*os.File, []byte) (int, error)) error {
	for len(b) > 0 {
		n, err := write(f, b)
		if n < 0 || n > len(b) {
			return io.ErrShortWrite
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		b = b[n:]
	}
	return nil
}

func SyncDir(dir string) error {
	f, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(f.Sync(), f.Close())
}

// Publish atomically replaces a checkpoint, with a durable parent directory.
func Publish(dir, name string, data []byte) error {
	return publish(dir, name, data, nil)
}

// SetPublicationHook instruments checkpoint publication for process crash
// tests. Set it before starting the store's owner; nil restores normal I/O.
// The callback runs synchronously and may block at a named durability boundary.
func (s *Store) SetPublicationHook(hook func(string)) {
	s.publish = func(dir, name string, data []byte) error { return publish(dir, name, data, hook) }
}

func publish(dir, name string, data []byte, hook func(string)) error {
	observe := func(stage string) {
		if hook != nil {
			hook(stage)
		}
	}
	f, err := os.CreateTemp(dir, ".checkpoint-*")
	if err != nil {
		return err
	}
	tmp := f.Name()
	defer os.Remove(tmp)
	write := func(f *os.File, b []byte) (int, error) { return f.Write(b) }
	if hook != nil && len(data) > 1 {
		half := len(data) / 2
		if err = writeFull(f, data[:half], write); err == nil {
			observe("publish-partial")
		}
		data = data[half:]
	}
	if err == nil {
		err = writeFull(f, data, write)
	}
	if err == nil {
		observe("publish-written")
		err = f.Sync()
		if err == nil {
			observe("publish-file-synced")
		}
	}
	err = errors.Join(err, f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(tmp, filepath.Join(dir, name)); err != nil {
		return err
	}
	observe("publish-renamed")
	if err = SyncDir(dir); err != nil {
		return err
	}
	observe("publish-dir-synced")
	return nil
}

// Snapshot returns immutable-by-convention checkpoint bytes owned by the store.
func (s *Store) Snapshot() []byte { return s.snapshot }

// Compact atomically replaces the entire recovery path: snapshot, hard state,
// and retained suffix are one file, never a cross-file publication transaction.
func (s *Store) Compact(index raft.Index, term raft.Term, data []byte, install bool) error {
	if s.fault != nil {
		return s.fault
	}
	if index < s.log.FirstIndex()-1 || term == 0 || len(data) > MaxLogBytes {
		return errors.New("invalid snapshot boundary")
	}
	next := raft.NewMemoryLogAt(index, term)
	if t, e := s.log.Term(index); e == nil && t == term {
		ents, e := s.log.Entries(index+1, s.log.LastIndex()+1, ^uint64(0))
		if e != nil {
			return e
		}
		if e = next.Append(ents); e != nil {
			return e
		}
	} else if !install {
		return errors.New("snapshot does not match log")
	}
	body := binary.LittleEndian.AppendUint64(nil, uint64(index))
	body = binary.LittleEndian.AppendUint64(body, uint64(term))
	body = binary.LittleEndian.AppendUint64(body, uint64(s.hard.Term))
	body = binary.LittleEndian.AppendUint64(body, uint64(s.hard.Vote))
	body = append(body, data...)
	record := func(magic string, seq uint64, b []byte) []byte {
		h := make([]byte, frameHeader)
		copy(h, magic)
		binary.LittleEndian.PutUint32(h[4:], uint32(len(b)))
		binary.LittleEndian.PutUint64(h[8:], seq)
		binary.LittleEndian.PutUint32(h[16:], crc32.Update(crc32.Checksum(h[:16], table), table, b))
		return append(h, b...)
	}
	out := append(bytes.Clone(s.header), record("RVTS", 0, body)...)
	ents, _ := next.Entries(next.FirstIndex(), next.LastIndex()+1, ^uint64(0))
	seq := uint64(0)
	if len(ents) > 0 { // Bound each suffix transaction to the normal frame limit.
		for len(ents) > 0 {
			take := 1
			size := len(ents[0].Data) + 64
			for take < len(ents) && size+len(ents[take].Data)+20 < maxBatch {
				size += len(ents[take].Data) + 20
				take++
			}
			seq++
			out = append(out, record("RVTB", seq, encode(nil, ents[:take]))...)
			ents = ents[take:]
		}
	}
	if err := s.publish(s.dir, "raft.wal", out); err != nil {
		s.fault = err
		return err
	}
	f, err := os.OpenFile(filepath.Join(s.dir, "raft.wal"), os.O_RDWR, 0o600)
	if err != nil {
		s.fault = err
		return err
	}
	if _, err = f.Seek(0, io.SeekEnd); err != nil {
		f.Close()
		s.fault = err
		return err
	}
	s.f.Close()
	s.f = f
	s.log = next
	s.snapshot = bytes.Clone(data)
	s.sequence = seq
	s.size = int64(len(out))
	s.liveBytes = 0
	all, _ := next.Entries(next.FirstIndex(), next.LastIndex()+1, ^uint64(0))
	for _, e := range all {
		s.liveBytes += int64(24 + len(e.Data))
	}
	return nil
}
