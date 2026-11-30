package kvstore

import (
	"encoding/binary"
	"fmt"
	"maps"
	"slices"

	"github.com/sAchin-680/raftkv/raft"
)

// Commands and snapshots use a small explicit binary encoding rather than a
// general-purpose one.
//
// The reason is determinism. Everything here is fed to a replicated state
// machine, and a snapshot taken on two nodes with the same contents must produce
// the same bytes — otherwise identical replicas look different to anything that
// compares them. Encoders that range over a Go map, or that emit struct fields
// in reflection order, do not guarantee that. Sorting the keys and writing them
// by hand does.

const (
	maxKeyLen   = 1 << 20  // 1 MiB
	maxValueLen = 16 << 20 // 16 MiB
)

// EncodeCommand renders a command for the log.
func EncodeCommand(cmd Command) ([]byte, error) {
	if len(cmd.Key) == 0 {
		return nil, fmt.Errorf("kvstore: key must not be empty")
	}
	if len(cmd.Key) > maxKeyLen {
		return nil, fmt.Errorf("kvstore: key is %d bytes, limit is %d", len(cmd.Key), maxKeyLen)
	}
	if len(cmd.Value) > maxValueLen {
		return nil, fmt.Errorf("kvstore: value is %d bytes, limit is %d", len(cmd.Value), maxValueLen)
	}

	buf := make([]byte, 0, 1+binary.MaxVarintLen64*4+len(cmd.Key)+len(cmd.Value))
	buf = append(buf, byte(cmd.Op))
	buf = binary.AppendUvarint(buf, cmd.ClientID)
	buf = binary.AppendUvarint(buf, cmd.Sequence)
	buf = appendBytes(buf, cmd.Key)
	if cmd.Op == OpSet {
		buf = appendBytes(buf, cmd.Value)
	}
	return buf, nil
}

// DecodeCommand parses a command from a log entry.
func DecodeCommand(b []byte) (Command, error) {
	if len(b) == 0 {
		return Command{}, fmt.Errorf("kvstore: empty command")
	}

	cmd := Command{Op: Op(b[0])}
	rest := b[1:]

	clientID, n := binary.Uvarint(rest)
	if n <= 0 {
		return Command{}, fmt.Errorf("kvstore: truncated client id")
	}
	cmd.ClientID = clientID
	rest = rest[n:]

	seq, n := binary.Uvarint(rest)
	if n <= 0 {
		return Command{}, fmt.Errorf("kvstore: truncated sequence number")
	}
	cmd.Sequence = seq
	rest = rest[n:]

	key, rest, err := readBytes(rest, "key")
	if err != nil {
		return Command{}, err
	}
	cmd.Key = key

	if cmd.Op == OpSet {
		value, _, err := readBytes(rest, "value")
		if err != nil {
			return Command{}, err
		}
		cmd.Value = value
	}
	return cmd, nil
}

// SetCommand is shorthand for a write with no session attached.
func SetCommand(key, value []byte) ([]byte, error) {
	return EncodeCommand(Command{Op: OpSet, Key: key, Value: value})
}

// DeleteCommand is shorthand for the other one.
func DeleteCommand(key []byte) ([]byte, error) {
	return EncodeCommand(Command{Op: OpDelete, Key: key})
}

// SessionSetCommand is a write a retry can be recognized by.
func SessionSetCommand(clientID, seq uint64, key, value []byte) ([]byte, error) {
	return EncodeCommand(Command{
		Op: OpSet, Key: key, Value: value, ClientID: clientID, Sequence: seq,
	})
}

// SessionDeleteCommand is the delete equivalent.
func SessionDeleteCommand(clientID, seq uint64, key []byte) ([]byte, error) {
	return EncodeCommand(Command{
		Op: OpDelete, Key: key, ClientID: clientID, Sequence: seq,
	})
}

// ---------------------------------------------------------------------------
// Snapshots
// ---------------------------------------------------------------------------

// encodeMap writes the map with its keys in sorted order, so that two nodes
// holding the same data produce byte-identical snapshots.
func encodeMap(m map[string][]byte) []byte {
	keys := slices.Sorted(maps.Keys(m))

	buf := make([]byte, 0, 8)
	buf = binary.AppendUvarint(buf, uint64(len(keys)))
	for _, k := range keys {
		buf = appendBytes(buf, []byte(k))
		buf = appendBytes(buf, m[k])
	}
	return buf
}

// decodeMap reads the map section and returns whatever follows it.
func decodeMap(b []byte) (map[string][]byte, []byte, error) {
	count, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, nil, fmt.Errorf("kvstore: truncated snapshot header")
	}
	rest := b[n:]

	m := make(map[string][]byte, count)
	for i := uint64(0); i < count; i++ {
		key, r, err := readBytes(rest, "snapshot key")
		if err != nil {
			return nil, nil, err
		}
		value, r2, err := readBytes(r, "snapshot value")
		if err != nil {
			return nil, nil, err
		}
		m[string(key)] = value
		rest = r2
	}
	return m, rest, nil
}

// encodeSessions appends the session table, ordered by client id so that two
// nodes holding the same sessions produce the same bytes.
//
// The section follows the map rather than preceding it so that a snapshot
// written before sessions were captured — the map and nothing else — still
// decodes: it simply has no session section.
func encodeSessions(dst []byte, sessions map[uint64]session) []byte {
	ids := slices.Sorted(maps.Keys(sessions))
	dst = binary.AppendUvarint(dst, uint64(len(ids)))
	for _, id := range ids {
		sess := sessions[id]
		dst = binary.AppendUvarint(dst, id)
		dst = binary.AppendUvarint(dst, sess.lastSeq)
		dst = binary.AppendUvarint(dst, uint64(sess.lastIndex))
		var existed byte
		if sess.result.Existed {
			existed = 1
		}
		dst = append(dst, existed)
	}
	return dst
}

// decodeSessions reads the session section. An empty input is a snapshot from
// before sessions were captured, and restores with no sessions at all.
func decodeSessions(b []byte) (map[uint64]session, error) {
	sessions := make(map[uint64]session)
	if len(b) == 0 {
		return sessions, nil
	}

	count, n := binary.Uvarint(b)
	if n <= 0 {
		return nil, fmt.Errorf("kvstore: truncated session count")
	}
	b = b[n:]

	for i := uint64(0); i < count; i++ {
		var fields [3]uint64
		for f := range fields {
			v, n := binary.Uvarint(b)
			if n <= 0 {
				return nil, fmt.Errorf("kvstore: truncated session %d", i)
			}
			fields[f] = v
			b = b[n:]
		}
		if len(b) == 0 {
			return nil, fmt.Errorf("kvstore: truncated session %d", i)
		}
		existed := b[0]
		b = b[1:]
		if existed > 1 {
			return nil, fmt.Errorf("kvstore: session %d has invalid result byte %d", i, existed)
		}
		sessions[fields[0]] = session{
			lastSeq:   fields[1],
			lastIndex: raft.Index(fields[2]),
			result:    Result{Existed: existed == 1},
		}
	}
	if len(b) != 0 {
		return nil, fmt.Errorf("kvstore: %d unexpected bytes after the session table", len(b))
	}
	return sessions, nil
}

// ---------------------------------------------------------------------------

func appendBytes(dst, b []byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(b)))
	return append(dst, b...)
}

func readBytes(b []byte, what string) (value, rest []byte, err error) {
	n, read := binary.Uvarint(b)
	if read <= 0 {
		return nil, nil, fmt.Errorf("kvstore: truncated length reading %s", what)
	}
	b = b[read:]
	if uint64(len(b)) < n {
		return nil, nil, fmt.Errorf("kvstore: %s claims %d bytes, %d remain", what, n, len(b))
	}
	return b[:n], b[n:], nil
}
