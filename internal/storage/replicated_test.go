package storage

import "testing"

func TestCommittedRetriesAndCheckpoint(t *testing.T) {
	r := NewReplicatedState()
	id := RequestIdentity{ClientID: ClientID{1}, RequestSequence: 1}
	put, err := EncodeWrite(OpPut, []byte("k"), []byte("v"), id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Apply(1, nil); err != nil {
		t.Fatal(err)
	}
	res, err := r.Apply(2, put)
	if err != nil || res.Code != CodeUnknown || res.Duplicate {
		t.Fatalf("%+v %v", res, err)
	}
	res, err = r.Apply(3, put)
	if err != nil || !res.Duplicate || res.WriteIndex != 1 {
		t.Fatalf("%+v %v", res, err)
	}
	conflict, _ := EncodeWrite(OpPut, []byte("k"), []byte("different"), id)
	res, err = r.Apply(4, conflict)
	if err != nil || res.Code != CodeRequestIDReuse {
		t.Fatalf("%+v %v", res, err)
	}
	id.RequestSequence = 3
	gap, _ := EncodeWrite(OpDelete, []byte("k"), nil, id)
	res, err = r.Apply(5, gap)
	if err != nil || res.Code != CodeSequenceGap {
		t.Fatalf("%+v %v", res, err)
	}
	b := r.Checkpoint(2)
	restored, term, err := RestoreReplicatedState(b)
	if err != nil || term != 2 || restored.Index() != 5 || restored.s.digest() != r.s.digest() {
		t.Fatalf("checkpoint mismatch: %v", err)
	}
	res, err = restored.Apply(6, put)
	if err != nil || !res.Duplicate {
		t.Fatalf("lost retry state: %+v %v", res, err)
	}
	b[len(b)-1] ^= 1
	if _, _, err := RestoreReplicatedState(b); err == nil {
		t.Fatal("accepted corrupt checkpoint")
	}
}

func TestCommittedApplyRejectsGapsAndMalformedBytes(t *testing.T) {
	r := NewReplicatedState()
	if _, err := r.Apply(2, nil); err == nil {
		t.Fatal("accepted gap")
	}
	if _, err := r.Apply(1, []byte("bad")); err == nil {
		t.Fatal("accepted malformed command")
	}
	if r.Index() != 0 {
		t.Fatal("corruption advanced state")
	}
}
