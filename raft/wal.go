package raft

import (
	"encoding/binary"
	"errors"
	"hash/crc32"
)

// Raft's durable state is a write-ahead log of records. Raft queues a record
// for every change, in the same order it changes its in-memory state, and a
// single writer goroutine appends them to storage, many per fsync (group
// commit). Replaying the records in order rebuilds the state after a crash.

type RecordKind byte

const (
	// RecordHardState sets the current term and vote.
	RecordHardState RecordKind = iota + 1
	// RecordEntries replaces the log from Entries[0].Index onward with Entries
	// (a plain append when that index is one past the end).
	RecordEntries
	// RecordSnapshot says a snapshot through SnapIndex/SnapTerm is saved,
	// so the log up to there can be dropped.
	RecordSnapshot
)

type HardState struct {
	Term     int
	VotedFor int
}

type Record struct {
	Kind      RecordKind
	HardState HardState
	Entries   []LogEntry
	SnapIndex int
	SnapTerm  int
}

// State is everything a restarting peer needs.
type State struct {
	HardState HardState
	SnapIndex int
	SnapTerm  int
	Snapshot  []byte
	Entries   []LogEntry // entries after SnapIndex
}

// liveState applies records to an in-memory copy of the state. Storage
// implementations keep one so they can report their size and rewrite a
// compact log. Its rules match what Raft does to its own log, so the two
// always agree.
type liveState struct {
	hs        HardState
	snapIndex int
	snapTerm  int
	entries   []LogEntry
	bytes     int // approximate size of entries
}

func newLiveState() *liveState { return &liveState{hs: HardState{VotedFor: -1}} }

func entrySize(e LogEntry) int { return 20 + len(e.Command) }

func (s *liveState) lastIndex() int { return s.snapIndex + len(s.entries) }

func (s *liveState) apply(r Record) {
	switch r.Kind {
	case RecordHardState:
		s.hs = r.HardState
	case RecordEntries:
		for _, e := range r.Entries {
			if e.Index <= s.snapIndex {
				continue // already covered by the snapshot
			}
			if e.Index <= s.lastIndex() {
				s.truncateFrom(e.Index)
			}
			if e.Index == s.lastIndex()+1 {
				s.entries = append(s.entries, e)
				s.bytes += entrySize(e)
			}
		}
	case RecordSnapshot:
		s.applySnapshot(r.SnapIndex, r.SnapTerm)
	}
}

func (s *liveState) truncateFrom(index int) {
	for _, e := range s.entries[index-s.snapIndex-1:] {
		s.bytes -= entrySize(e)
	}
	s.entries = s.entries[:index-s.snapIndex-1]
}

// applySnapshot keeps the entries after index if the log agrees with the
// snapshot there, and drops the whole log otherwise (as Raft does).
func (s *liveState) applySnapshot(index, term int) {
	if index <= s.snapIndex {
		return
	}
	var keep []LogEntry
	if index < s.lastIndex() && s.entries[index-s.snapIndex-1].Term == term {
		keep = append([]LogEntry(nil), s.entries[index-s.snapIndex:]...)
	}
	s.entries = keep
	s.bytes = 0
	for _, e := range keep {
		s.bytes += entrySize(e)
	}
	s.snapIndex, s.snapTerm = index, term
}

func (s *liveState) clone() *liveState {
	c := *s
	c.entries = append([]LogEntry(nil), s.entries...)
	return &c
}

// compactRecords is the shortest record sequence that rebuilds s.
func (s *liveState) compactRecords() []Record {
	recs := []Record{{Kind: RecordHardState, HardState: s.hs}}
	if s.snapIndex > 0 {
		recs = append(recs, Record{Kind: RecordSnapshot, SnapIndex: s.snapIndex, SnapTerm: s.snapTerm})
	}
	if len(s.entries) > 0 {
		recs = append(recs, Record{Kind: RecordEntries, Entries: s.entries})
	}
	return recs
}

// ---------------------------------------------------------------------------
// Binary encoding. On disk each record is framed as
//
//	[4 payload length][4 CRC32 of payload][payload]
//
// so a record torn by a crash mid-write is detected and discarded on replay.

func appendRecord(b []byte, r Record) []byte {
	start := len(b)
	b = append(b, 0, 0, 0, 0, 0, 0, 0, 0) // frame header, filled in below
	b = append(b, byte(r.Kind))
	switch r.Kind {
	case RecordHardState:
		b = binary.BigEndian.AppendUint64(b, uint64(r.HardState.Term))
		b = binary.BigEndian.AppendUint64(b, uint64(int64(r.HardState.VotedFor)))
	case RecordEntries:
		b = binary.BigEndian.AppendUint32(b, uint32(len(r.Entries)))
		for _, e := range r.Entries {
			b = binary.BigEndian.AppendUint64(b, uint64(e.Term))
			b = binary.BigEndian.AppendUint64(b, uint64(e.Index))
			b = binary.BigEndian.AppendUint32(b, uint32(len(e.Command)))
			b = append(b, e.Command...)
		}
	case RecordSnapshot:
		b = binary.BigEndian.AppendUint64(b, uint64(r.SnapIndex))
		b = binary.BigEndian.AppendUint64(b, uint64(r.SnapTerm))
	}
	payload := b[start+8:]
	binary.BigEndian.PutUint32(b[start:], uint32(len(payload)))
	binary.BigEndian.PutUint32(b[start+4:], crc32.ChecksumIEEE(payload))
	return b
}

var errTorn = errors.New("torn or corrupt record")

// readRecord decodes the record at the start of b and returns its framed
// length. errTorn means b holds no complete, valid record.
func readRecord(b []byte) (Record, int, error) {
	var r Record
	if len(b) < 8 {
		return r, 0, errTorn
	}
	n := int(binary.BigEndian.Uint32(b[0:4]))
	if n < 1 || len(b) < 8+n {
		return r, 0, errTorn
	}
	p := b[8 : 8+n]
	if crc32.ChecksumIEEE(p) != binary.BigEndian.Uint32(b[4:8]) {
		return r, 0, errTorn
	}
	r.Kind = RecordKind(p[0])
	p = p[1:]
	need := func(k int) bool { return len(p) >= k }
	u64 := func() int { v := int(binary.BigEndian.Uint64(p[:8])); p = p[8:]; return v }
	switch r.Kind {
	case RecordHardState:
		if !need(16) {
			return r, 0, errTorn
		}
		r.HardState.Term = u64()
		r.HardState.VotedFor = int(int64(binary.BigEndian.Uint64(p[:8])))
	case RecordEntries:
		if !need(4) {
			return r, 0, errTorn
		}
		count := int(binary.BigEndian.Uint32(p[:4]))
		p = p[4:]
		r.Entries = make([]LogEntry, 0, count)
		for i := 0; i < count; i++ {
			if !need(20) {
				return r, 0, errTorn
			}
			e := LogEntry{Term: u64(), Index: u64()}
			cl := int(binary.BigEndian.Uint32(p[:4]))
			p = p[4:]
			if !need(cl) {
				return r, 0, errTorn
			}
			e.Command = append([]byte(nil), p[:cl]...)
			p = p[cl:]
			r.Entries = append(r.Entries, e)
		}
	case RecordSnapshot:
		if !need(16) {
			return r, 0, errTorn
		}
		r.SnapIndex = u64()
		r.SnapTerm = u64()
	default:
		return r, 0, errTorn
	}
	return r, 8 + n, nil
}
