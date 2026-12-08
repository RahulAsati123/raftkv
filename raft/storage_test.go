package raft

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"
)

func ent(term, index int, cmd string) LogEntry {
	return LogEntry{Term: term, Index: index, Command: []byte(cmd)}
}

func entries(from, to, term int) []LogEntry {
	var es []LogEntry
	for i := from; i <= to; i++ {
		es = append(es, ent(term, i, fmt.Sprintf("cmd-%d", i)))
	}
	return es
}

func mustOpen(t *testing.T, dir string) *FileStorage {
	t.Helper()
	s, err := OpenFileStorage(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

func mustLoad(t *testing.T, s Storage) State {
	t.Helper()
	st, err := s.Load()
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func checkEntries(t *testing.T, got []LogEntry, want []LogEntry) {
	t.Helper()
	if len(got) != len(want) {
		t.Fatalf("got %d entries, want %d", len(got), len(want))
	}
	for i := range got {
		if got[i].Index != want[i].Index || got[i].Term != want[i].Term || !bytes.Equal(got[i].Command, want[i].Command) {
			t.Fatalf("entry %d: got %+v, want %+v", i, got[i], want[i])
		}
	}
}

// TestWALReplay writes appends, a truncation and a snapshot, then reopens
// the directory and checks the rebuilt state.
func TestWALReplay(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	must(s.Write([]Record{{Kind: RecordHardState, HardState: HardState{Term: 2, VotedFor: 1}}}))
	must(s.Write([]Record{{Kind: RecordEntries, Entries: entries(1, 10, 2)}}))
	// A new leader overwrites entries 8.. with its own.
	must(s.Write([]Record{
		{Kind: RecordHardState, HardState: HardState{Term: 3, VotedFor: -1}},
		{Kind: RecordEntries, Entries: entries(8, 12, 3)},
	}))
	must(s.SaveSnapshot(5, 2, []byte("snapshot-through-5")))
	must(s.Write([]Record{{Kind: RecordSnapshot, SnapIndex: 5, SnapTerm: 2}}))
	s.Close()

	st := mustLoad(t, mustOpen(t, dir))
	if st.HardState != (HardState{Term: 3, VotedFor: -1}) {
		t.Fatalf("hard state %+v", st.HardState)
	}
	if st.SnapIndex != 5 || st.SnapTerm != 2 || string(st.Snapshot) != "snapshot-through-5" {
		t.Fatalf("snapshot %d/%d %q", st.SnapIndex, st.SnapTerm, st.Snapshot)
	}
	checkEntries(t, st.Entries, append(entries(6, 7, 2), entries(8, 12, 3)...))
}

// TestWALTornTail simulates a crash in the middle of writing a record: the
// partial record is discarded and everything before it survives.
func TestWALTornTail(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	if err := s.Write([]Record{{Kind: RecordEntries, Entries: entries(1, 3, 1)}}); err != nil {
		t.Fatal(err)
	}
	s.Close()

	// Append half of a valid record, as if power failed mid-write.
	torn := appendRecord(nil, Record{Kind: RecordEntries, Entries: entries(4, 4, 1)})
	f, err := os.OpenFile(filepath.Join(dir, walName), os.O_WRONLY|os.O_APPEND, 0)
	if err != nil {
		t.Fatal(err)
	}
	f.Write(torn[:len(torn)/2])
	f.Close()

	s2 := mustOpen(t, dir)
	checkEntries(t, mustLoad(t, s2).Entries, entries(1, 3, 1))

	// The torn bytes were cut off, so new writes land cleanly.
	if err := s2.Write([]Record{{Kind: RecordEntries, Entries: entries(4, 5, 1)}}); err != nil {
		t.Fatal(err)
	}
	s2.Close()
	checkEntries(t, mustLoad(t, mustOpen(t, dir)).Entries, entries(1, 5, 1))
}

// TestWALCompaction checks that once most of the log is covered by a
// snapshot, the file is rewritten and stays small.
func TestWALCompaction(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	big := make([]byte, 1024)
	idx := 0
	for round := 0; round < 40; round++ {
		var es []LogEntry
		for i := 0; i < 100; i++ {
			idx++
			es = append(es, LogEntry{Term: 1, Index: idx, Command: big})
		}
		if err := s.Write([]Record{{Kind: RecordEntries, Entries: es}}); err != nil {
			t.Fatal(err)
		}
		if err := s.SaveSnapshot(idx-10, 1, []byte("snap")); err != nil {
			t.Fatal(err)
		}
		if err := s.Write([]Record{{Kind: RecordSnapshot, SnapIndex: idx - 10, SnapTerm: 1}}); err != nil {
			t.Fatal(err)
		}
	}
	fi, err := os.Stat(filepath.Join(dir, walName))
	if err != nil {
		t.Fatal(err)
	}
	// 4000 entries x 1KB were written; without compaction the file would be ~4MB.
	if fi.Size() > 2*compactMinBytes {
		t.Fatalf("wal.log is %d bytes; compaction did not run", fi.Size())
	}
	s.Close()
	st := mustLoad(t, mustOpen(t, dir))
	if st.SnapIndex != idx-10 || len(st.Entries) != 10 || st.Entries[9].Index != idx {
		t.Fatalf("after compaction: snap %d, %d entries", st.SnapIndex, len(st.Entries))
	}
	t.Logf("wal.log is %d bytes after writing %d entries", fi.Size(), idx)
}

// TestSnapshotWithoutRecord simulates a crash after the snapshot file was
// saved but before its RecordSnapshot reached the log.
func TestSnapshotWithoutRecord(t *testing.T) {
	dir := t.TempDir()
	s := mustOpen(t, dir)
	if err := s.Write([]Record{{Kind: RecordEntries, Entries: entries(1, 10, 1)}}); err != nil {
		t.Fatal(err)
	}
	if err := s.SaveSnapshot(6, 1, []byte("snap6")); err != nil {
		t.Fatal(err)
	}
	s.Close()

	st := mustLoad(t, mustOpen(t, dir))
	if st.SnapIndex != 6 || string(st.Snapshot) != "snap6" {
		t.Fatalf("snapshot %d %q", st.SnapIndex, st.Snapshot)
	}
	checkEntries(t, st.Entries, entries(7, 10, 1))
}

// TestRecordEncoding round-trips every record kind.
func TestRecordEncoding(t *testing.T) {
	recs := []Record{
		{Kind: RecordHardState, HardState: HardState{Term: 7, VotedFor: -1}},
		{Kind: RecordEntries, Entries: []LogEntry{ent(1, 1, ""), ent(2, 2, "hello")}},
		{Kind: RecordSnapshot, SnapIndex: 42, SnapTerm: 3},
	}
	var b []byte
	for _, r := range recs {
		b = appendRecord(b, r)
	}
	for i, want := range recs {
		got, n, err := readRecord(b)
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		b = b[n:]
		if got.Kind != want.Kind || got.HardState != want.HardState || got.SnapIndex != want.SnapIndex || got.SnapTerm != want.SnapTerm {
			t.Fatalf("record %d: got %+v, want %+v", i, got, want)
		}
		checkEntries(t, got.Entries, want.Entries)
	}
	// A flipped bit is detected.
	c := appendRecord(nil, recs[1])
	c[len(c)-1] ^= 1
	if _, _, err := readRecord(c); err == nil {
		t.Fatal("corruption not detected")
	}
}
