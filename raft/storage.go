package raft

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// Storage holds Raft's durable state as a log of records plus a snapshot.
type Storage interface {
	// Write durably appends records, in order. It returns only after they
	// are on stable storage.
	Write(recs []Record) error
	// SaveSnapshot durably stores a snapshot of the service's state through
	// index. Raft then writes a RecordSnapshot so the log can be trimmed.
	SaveSnapshot(index, term int, data []byte) error
	// Load returns the saved state.
	Load() (State, error)
	// Size is the approximate size of the live log, which the service uses
	// to decide when to snapshot.
	Size() int
}

// MemoryStorage keeps state in memory. Tests use Clone to simulate a crash:
// the restarted peer gets a copy of exactly what was written, and the old
// (killed) instance can no longer change it.
type MemoryStorage struct {
	mu        sync.Mutex
	live      *liveState
	snapIndex int
	snapTerm  int
	snapshot  []byte
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{live: newLiveState()} }

func (s *MemoryStorage) Write(recs []Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, r := range recs {
		s.live.apply(cloneRecord(r))
	}
	return nil
}

func (s *MemoryStorage) SaveSnapshot(index, term int, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index > s.snapIndex {
		s.snapIndex, s.snapTerm, s.snapshot = index, term, clone(data)
	}
	return nil
}

func (s *MemoryStorage) Load() (State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return buildState(s.live.clone(), s.snapIndex, s.snapTerm, clone(s.snapshot)), nil
}

func (s *MemoryStorage) Size() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.live.bytes
}

func (s *MemoryStorage) Clone() *MemoryStorage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &MemoryStorage{live: s.live.clone(), snapIndex: s.snapIndex, snapTerm: s.snapTerm, snapshot: clone(s.snapshot)}
}

// buildState reconciles the replayed log with the snapshot file. They can
// disagree only if the process crashed after saving a snapshot but before
// its RecordSnapshot was written; then the snapshot is applied here.
func buildState(live *liveState, snapIndex, snapTerm int, snapshot []byte) State {
	if snapIndex > live.snapIndex {
		live.applySnapshot(snapIndex, snapTerm)
	}
	st := State{HardState: live.hs, SnapIndex: live.snapIndex, SnapTerm: live.snapTerm, Entries: live.entries}
	if snapIndex == live.snapIndex {
		st.Snapshot = snapshot
	}
	return st
}

func cloneRecord(r Record) Record {
	if r.Entries != nil {
		r.Entries = append([]LogEntry(nil), r.Entries...)
	}
	return r
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

// ---------------------------------------------------------------------------

// FileStorage keeps the record log in dir/wal.log and the snapshot in
// dir/snapshot. Records are appended and fsynced; the snapshot is replaced
// atomically (write temp file, fsync, rename). When most of wal.log is dead
// (entries truncated or covered by a snapshot), it is rewritten compactly.
type FileStorage struct {
	mu        sync.Mutex
	size      atomic.Int64 // live.bytes, readable without waiting for an fsync
	dir       string
	wal       *os.File
	walSize   int64
	live      *liveState
	snapIndex int
	snapTerm  int
	snapshot  []byte
	buf       []byte
}

const (
	walName  = "wal.log"
	snapName = "snapshot"
	// Rewrite wal.log when it is this many times larger than the live state
	// (and at least compactMinBytes).
	compactRatio    = 4
	compactMinBytes = 1 << 20
)

func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	s := &FileStorage{dir: dir, live: newLiveState()}
	if err := s.readSnapshot(); err != nil {
		return nil, err
	}
	if err := s.replay(); err != nil {
		return nil, err
	}
	if s.snapIndex > s.live.snapIndex {
		// Crashed after saving the snapshot, before logging RecordSnapshot.
		s.live.applySnapshot(s.snapIndex, s.snapTerm)
	}
	s.size.Store(int64(s.live.bytes))
	return s, nil
}

// replay reads wal.log, applying every valid record. A torn record at the
// end (a write cut off by a crash, never acknowledged) is cut off.
func (s *FileStorage) replay() error {
	path := filepath.Join(s.dir, walName)
	f, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return err
	}
	data, err := io.ReadAll(f)
	if err != nil {
		f.Close()
		return err
	}
	off := 0
	for off < len(data) {
		r, n, err := readRecord(data[off:])
		if err != nil {
			break
		}
		s.live.apply(r)
		off += n
	}
	if off < len(data) {
		if err := f.Truncate(int64(off)); err != nil {
			f.Close()
			return fmt.Errorf("truncate torn wal tail: %w", err)
		}
	}
	if _, err := f.Seek(int64(off), io.SeekStart); err != nil {
		f.Close()
		return err
	}
	s.wal, s.walSize = f, int64(off)
	return nil
}

func (s *FileStorage) Write(recs []Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.buf = s.buf[:0]
	for _, r := range recs {
		s.buf = appendRecord(s.buf, r)
	}
	if _, err := s.wal.Write(s.buf); err != nil {
		return err
	}
	if err := s.wal.Sync(); err != nil {
		return err
	}
	s.walSize += int64(len(s.buf))
	for _, r := range recs {
		s.live.apply(cloneRecord(r))
	}
	s.size.Store(int64(s.live.bytes))
	if s.walSize > compactMinBytes && s.walSize > compactRatio*int64(s.live.bytes+1) {
		return s.compact()
	}
	return nil
}

// compact rewrites wal.log with only the records needed to rebuild the live
// state, atomically replacing the old file.
func (s *FileStorage) compact() error {
	var b []byte
	for _, r := range s.live.compactRecords() {
		b = appendRecord(b, r)
	}
	path := filepath.Join(s.dir, walName)
	if err := writeFileAtomic(path, b); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return err
	}
	s.wal.Close()
	s.wal, s.walSize = f, int64(len(b))
	return nil
}

// Snapshot file layout: [4 magic][4 CRC32 of rest][8 index][8 term][data]
const snapMagic = 0x534e4150 // "SNAP"

func (s *FileStorage) SaveSnapshot(index, term int, data []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if index <= s.snapIndex {
		return nil
	}
	b := make([]byte, 24, 24+len(data))
	binary.BigEndian.PutUint32(b[0:4], snapMagic)
	binary.BigEndian.PutUint64(b[8:16], uint64(index))
	binary.BigEndian.PutUint64(b[16:24], uint64(term))
	b = append(b, data...)
	binary.BigEndian.PutUint32(b[4:8], crc32.ChecksumIEEE(b[8:]))
	if err := writeFileAtomic(filepath.Join(s.dir, snapName), b); err != nil {
		return err
	}
	s.snapIndex, s.snapTerm, s.snapshot = index, term, clone(data)
	return nil
}

func (s *FileStorage) readSnapshot() error {
	b, err := os.ReadFile(filepath.Join(s.dir, snapName))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if len(b) < 24 || binary.BigEndian.Uint32(b[0:4]) != snapMagic ||
		crc32.ChecksumIEEE(b[8:]) != binary.BigEndian.Uint32(b[4:8]) {
		return fmt.Errorf("snapshot file in %s is corrupt", s.dir)
	}
	s.snapIndex = int(binary.BigEndian.Uint64(b[8:16]))
	s.snapTerm = int(binary.BigEndian.Uint64(b[16:24]))
	s.snapshot = clone(b[24:])
	return nil
}

func (s *FileStorage) Load() (State, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return buildState(s.live.clone(), s.snapIndex, s.snapTerm, clone(s.snapshot)), nil
}

func (s *FileStorage) Size() int { return int(s.size.Load()) }

func (s *FileStorage) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.wal.Close()
}

// writeFileAtomic writes path so that after a crash it holds either the old
// or the new contents: temp file, fsync, rename, fsync the directory.
func writeFileAtomic(path string, data []byte) error {
	tmp := path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		f.Close()
		return err
	}
	if err := f.Sync(); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	d, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
