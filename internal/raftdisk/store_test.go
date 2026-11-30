package raftdisk

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/rohanshinde24/rivet/internal/raft"
)

var testID = Identity(1, []raft.NodeID{1, 2, 3})

func openTest(t *testing.T, dir string) *Store {
	t.Helper()
	s, err := Open(dir, testID)
	if err != nil {
		t.Fatal(err)
	}
	return s
}
func saveTest(t *testing.T, s *Store, term uint64, ents ...raft.Entry) {
	t.Helper()
	if err := s.Save(&raft.HardState{Term: raft.Term(term), Vote: 1}, ents); err != nil {
		t.Fatal(err)
	}
}

func TestRestartAndAtomicSuffixReplacement(t *testing.T) {
	dir := t.TempDir()
	s := openTest(t, dir)
	saveTest(t, s, 1, raft.Entry{Index: 1, Term: 1, Data: []byte("committed")}, raft.Entry{Index: 2, Term: 1, Data: []byte("old")})
	saveTest(t, s, 2, raft.Entry{Index: 2, Term: 2, Data: []byte("replacement")})
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = openTest(t, dir)
	defer s.Close()
	ents, err := s.Entries(1, 3, 1<<20)
	if err != nil || string(ents[0].Data) != "committed" || string(ents[1].Data) != "replacement" || s.HardState().Term != 2 {
		t.Fatalf("bad recovery: %+v %v", ents, err)
	}
}

func TestTornTransactionNeverPartiallyReplacesSuffix(t *testing.T) {
	dir := t.TempDir()
	s := openTest(t, dir)
	saveTest(t, s, 1, raft.Entry{Index: 1, Term: 1, Data: []byte("retained")})
	boundary := s.size
	saveTest(t, s, 2, raft.Entry{Index: 1, Term: 2, Data: []byte("new")})
	s.Close()
	full, err := os.ReadFile(filepath.Join(dir, "raft.wal"))
	if err != nil {
		t.Fatal(err)
	}
	for cut := int(boundary); cut < len(full); cut++ {
		d := t.TempDir()
		if err := os.WriteFile(filepath.Join(d, "raft.wal"), full[:cut], 0o600); err != nil {
			t.Fatal(err)
		}
		r := openTest(t, d)
		ents, _ := r.Entries(1, 2, 1024)
		if r.HardState().Term != 1 || string(ents[0].Data) != "retained" {
			t.Fatalf("cut %d changed durable prefix", cut)
		}
		if r.size != boundary {
			t.Fatalf("cut %d not trimmed", cut)
		}
		r.Close()
	}
}

func TestCompleteCorruptionFailsClosed(t *testing.T) {
	d := t.TempDir()
	s := openTest(t, d)
	saveTest(t, s, 1, raft.Entry{Index: 1, Term: 1, Data: []byte("x")})
	s.Close()
	p := filepath.Join(d, "raft.wal")
	b, _ := os.ReadFile(p)
	b[len(b)-1] ^= 1
	os.WriteFile(p, b, 0o600)
	if s, err := Open(d, testID); err == nil {
		s.Close()
		t.Fatal("accepted corruption")
	}
}

func TestOwnershipIdentityAndVote(t *testing.T) {
	d := t.TempDir()
	s := openTest(t, d)
	if other, err := Open(d, testID); err == nil {
		other.Close()
		t.Fatal("two owners")
	}
	saveTest(t, s, 2)
	if err := s.Save(&raft.HardState{Term: 2, Vote: 3}, nil); err == nil {
		t.Fatal("contradictory vote accepted")
	}
	s.Close()
	if other, err := Open(d, Identity(2, []raft.NodeID{1, 2, 3})); err == nil {
		other.Close()
		t.Fatal("identity mismatch accepted")
	}
}

func TestAmbiguousIOFailurePoisonsStore(t *testing.T) {
	for _, phase := range []string{"write", "sync"} {
		t.Run(phase, func(t *testing.T) {
			d := t.TempDir()
			s := openTest(t, d)
			saveTest(t, s, 1)
			boom := errors.New("injected")
			if phase == "write" {
				s.write = func(f *os.File, b []byte) (int, error) { n, _ := f.Write(b[:len(b)/2]); return n, boom }
			} else {
				s.sync = func(*os.File) error { return boom }
			}
			err := s.Save(&raft.HardState{Term: 2, Vote: 2}, []raft.Entry{{Index: 1, Term: 2, Data: []byte("maybe")}})
			if !errors.Is(err, boom) || s.HardState().Term != 1 {
				t.Fatal("failed save changed visible state")
			}
			if err := s.Save(&raft.HardState{Term: 3}, nil); !errors.Is(err, boom) {
				t.Fatal("continued after fault")
			}
			s.Close()
			r := openTest(t, d)
			defer r.Close()
			if r.HardState().Term != 1 && r.HardState().Term != 2 {
				t.Fatal("invalid recovered state")
			}
		})
	}
}

func TestDecodeBounds(t *testing.T) {
	for _, b := range [][]byte{nil, {2, 0, 0, 0, 0}, {0, 255, 255, 255, 255}, {1, 0, 0, 0, 0}} {
		if _, _, err := decode(b); err == nil {
			t.Fatalf("accepted %x", b)
		}
	}
}

func TestCompactionAndInstallationRecoverAtomically(t *testing.T) {
	d := t.TempDir()
	s := openTest(t, d)
	saveTest(t, s, 2, raft.Entry{Index: 1, Term: 1}, raft.Entry{Index: 2, Term: 2}, raft.Entry{Index: 3, Term: 2, Data: []byte("suffix")})
	if err := s.Compact(2, 2, []byte("checkpoint"), false); err != nil {
		t.Fatal(err)
	}
	if s.FirstIndex() != 3 || s.LastIndex() != 3 {
		t.Fatal("prefix not removed")
	}
	s.Close()
	s = openTest(t, d)
	if string(s.Snapshot()) != "checkpoint" || s.FirstIndex() != 3 || s.LastIndex() != 3 {
		t.Fatal("compacted recovery failed")
	}
	saveTest(t, s, 3, raft.Entry{Index: 3, Term: 3, Data: []byte("replaced")})
	if err := s.Compact(10, 3, []byte("installed"), true); err != nil {
		t.Fatal(err)
	}
	s.Close()
	s = openTest(t, d)
	defer s.Close()
	if s.FirstIndex() != 11 || s.LastIndex() != 10 || s.HardState().Term != 3 {
		t.Fatal("install did not discard divergent suffix")
	}
	saveTest(t, s, 4, raft.Entry{Index: 11, Term: 4})
}

func TestCompactionPublicationFailureRecoversOldOrNewGeneration(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprint(after), func(t *testing.T) {
			d := t.TempDir()
			s := openTest(t, d)
			saveTest(t, s, 1, raft.Entry{Index: 1, Term: 1})
			boom := errors.New("publication failpoint")
			s.publish = func(dir, name string, b []byte) error {
				if after {
					if err := Publish(dir, name, b); err != nil {
						return err
					}
				}
				return boom
			}
			if err := s.Compact(1, 1, []byte("snapshot"), false); !errors.Is(err, boom) {
				t.Fatal(err)
			}
			if err := s.Save(&raft.HardState{Term: 2}, nil); !errors.Is(err, boom) {
				t.Fatal("continued after ambiguous publication")
			}
			s.Close()
			recovered := openTest(t, d)
			defer recovered.Close()
			if recovered.LastIndex() != 1 || recovered.HardState().Term != 1 {
				t.Fatal("lost durable history")
			}
			if after && string(recovered.Snapshot()) != "snapshot" {
				t.Fatal("new generation not recovered")
			}
		})
	}
}
