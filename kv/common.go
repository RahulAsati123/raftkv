// Package kv is a linearizable, fault-tolerant key-value store replicated
// with Raft. Every operation, reads included, goes through the Raft log, and
// each client tags its requests with (ClientID, Seq) so a retried write is
// applied exactly once.
package kv

import (
	"context"
	"encoding/binary"
	"errors"
)

type Err string

const (
	OK             Err = "OK"
	ErrNoKey       Err = "ErrNoKey"
	ErrWrongLeader Err = "ErrWrongLeader"
	ErrTimeout     Err = "ErrTimeout"
	ErrWrongGroup  Err = "ErrWrongGroup" // key belongs to another shard group
)

type GetArgs struct {
	Key      string
	ClientID int64
	Seq      int64
}

type GetReply struct {
	Err        Err
	Value      string
	LeaderHint int // -1 if unknown
}

type PutAppendArgs struct {
	Key      string
	Value    string
	Append   bool // false = Put
	ClientID int64
	Seq      int64
}

type PutAppendReply struct {
	Err        Err
	LeaderHint int
}

// Conn lets a client reach server number `server` of a replica group. The
// tests implement it over a simulated network; the real client uses gRPC.
type Conn interface {
	Get(ctx context.Context, server int, args *GetArgs) (*GetReply, error)
	PutAppend(ctx context.Context, server int, args *PutAppendArgs) (*PutAppendReply, error)
}

// ---------------------------------------------------------------------------
// Log command encoding. A compact binary format (rather than gob) keeps log
// entries small, which matters for replication throughput:
//
//	[1 kind][8 clientID][8 seq][4 len(key)][key][4 len(value)][value]

type opKind byte

const (
	opGet opKind = iota + 1
	opPut
	opAppend
)

type op struct {
	Kind     opKind
	Key      string
	Value    string
	ClientID int64
	Seq      int64
}

func (o op) encode() []byte {
	b := make([]byte, 0, 25+len(o.Key)+len(o.Value)+4)
	b = append(b, byte(o.Kind))
	b = binary.BigEndian.AppendUint64(b, uint64(o.ClientID))
	b = binary.BigEndian.AppendUint64(b, uint64(o.Seq))
	b = binary.BigEndian.AppendUint32(b, uint32(len(o.Key)))
	b = append(b, o.Key...)
	b = binary.BigEndian.AppendUint32(b, uint32(len(o.Value)))
	b = append(b, o.Value...)
	return b
}

var errBadOp = errors.New("kv: malformed command")

func decodeOp(b []byte) (op, error) {
	var o op
	if len(b) < 21 {
		return o, errBadOp
	}
	o.Kind = opKind(b[0])
	o.ClientID = int64(binary.BigEndian.Uint64(b[1:9]))
	o.Seq = int64(binary.BigEndian.Uint64(b[9:17]))
	b = b[17:]
	readStr := func() (string, bool) {
		if len(b) < 4 {
			return "", false
		}
		n := int(binary.BigEndian.Uint32(b[:4]))
		if len(b) < 4+n {
			return "", false
		}
		s := string(b[4 : 4+n])
		b = b[4+n:]
		return s, true
	}
	var ok1, ok2 bool
	o.Key, ok1 = readStr()
	o.Value, ok2 = readStr()
	if !ok1 || !ok2 || o.Kind < opGet || o.Kind > opAppend {
		return o, errBadOp
	}
	return o, nil
}

// DescribeCommand renders a log command for display, e.g. `put(x, 1)`.
func DescribeCommand(b []byte) string {
	o, err := decodeOp(b)
	if err != nil {
		return "?"
	}
	switch o.Kind {
	case opGet:
		return "get(" + o.Key + ")"
	case opPut:
		return "put(" + o.Key + ", " + o.Value + ")"
	default:
		return "append(" + o.Key + ", " + o.Value + ")"
	}
}
