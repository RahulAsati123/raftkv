package raft

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sync"
)

// MemoryStorage keeps state in memory. Tests use Clone to simulate a crash:
// the restarted peer gets a copy of exactly what was saved, and the old
// (killed) instance can no longer change it.
type MemoryStorage struct {
	mu       sync.Mutex
	state    []byte
	snapshot []byte
}

func NewMemoryStorage() *MemoryStorage { return &MemoryStorage{} }

func (s *MemoryStorage) SaveState(state, snapshot []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.state = clone(state)
	if snapshot != nil {
		s.snapshot = clone(snapshot)
	}
	return nil
}

func (s *MemoryStorage) ReadState() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return clone(s.state), nil
}

func (s *MemoryStorage) ReadSnapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return clone(s.snapshot), nil
}

func (s *MemoryStorage) StateSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.state)
}

func (s *MemoryStorage) Clone() *MemoryStorage {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &MemoryStorage{state: clone(s.state), snapshot: clone(s.snapshot)}
}

func clone(b []byte) []byte {
	if b == nil {
		return nil
	}
	return append([]byte(nil), b...)
}

// FileStorage writes state and snapshot together into one file. Each save
// writes a temporary file, fsyncs it and renames it over the old one, so a
// crash mid-write leaves the previous version intact. A CRC32 checksum
// detects torn or corrupted files.
//
// File layout: [4 magic][4 crc][8 len(state)][8 len(snapshot)][state][snapshot]
type FileStorage struct {
	mu       sync.Mutex
	path     string
	state    []byte
	snapshot []byte
}

const fileMagic = 0x52414654 // "RAFT"

func OpenFileStorage(dir string) (*FileStorage, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	fs := &FileStorage{path: filepath.Join(dir, "raft.state")}
	data, err := os.ReadFile(fs.path)
	if errors.Is(err, os.ErrNotExist) {
		return fs, nil
	}
	if err != nil {
		return nil, err
	}
	if fs.state, fs.snapshot, err = decodeFile(data); err != nil {
		return nil, fmt.Errorf("raft storage %s: %w", fs.path, err)
	}
	return fs, nil
}

func (s *FileStorage) SaveState(state, snapshot []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	snap := s.snapshot
	if snapshot != nil {
		snap = snapshot
	}
	tmp := s.path + ".tmp"
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o644)
	if err != nil {
		return err
	}
	if _, err := f.Write(encodeFile(state, snap)); err != nil {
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
	if err := os.Rename(tmp, s.path); err != nil {
		return err
	}
	s.state = clone(state)
	s.snapshot = clone(snap)
	return nil
}

func (s *FileStorage) ReadState() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return clone(s.state), nil
}

func (s *FileStorage) ReadSnapshot() ([]byte, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return clone(s.snapshot), nil
}

func (s *FileStorage) StateSize() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.state)
}

func encodeFile(state, snapshot []byte) []byte {
	var body bytes.Buffer
	var n [8]byte
	binary.BigEndian.PutUint64(n[:], uint64(len(state)))
	body.Write(n[:])
	binary.BigEndian.PutUint64(n[:], uint64(len(snapshot)))
	body.Write(n[:])
	body.Write(state)
	body.Write(snapshot)

	out := make([]byte, 8, 8+body.Len())
	binary.BigEndian.PutUint32(out[0:4], fileMagic)
	binary.BigEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(body.Bytes()))
	return append(out, body.Bytes()...)
}

func decodeFile(data []byte) (state, snapshot []byte, err error) {
	if len(data) < 24 || binary.BigEndian.Uint32(data[0:4]) != fileMagic {
		return nil, nil, errors.New("bad header")
	}
	body := data[8:]
	if crc32.ChecksumIEEE(body) != binary.BigEndian.Uint32(data[4:8]) {
		return nil, nil, errors.New("checksum mismatch")
	}
	ls := binary.BigEndian.Uint64(body[0:8])
	lp := binary.BigEndian.Uint64(body[8:16])
	if uint64(len(body)-16) != ls+lp {
		return nil, nil, errors.New("bad length")
	}
	state = clone(body[16 : 16+ls])
	snapshot = clone(body[16+ls:])
	if len(snapshot) == 0 {
		snapshot = nil
	}
	return state, snapshot, nil
}
