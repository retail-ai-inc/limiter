package protocol

import (
	"encoding/binary"
	"errors"
	"io"
	"math"
)

// Every frame is magic "LM", version, operation, uint32 payload length, payload.
// Integer fields are big endian. The payload length excludes the eight-byte header.
const (
	Version           byte = 1
	HeaderBytes            = 8
	OpCheck           byte = 1
	OpPing            byte = 2
	OpCheckReply      byte = 0x81
	OpPingReply       byte = 0x82
	StatusOK          byte = 0
	StatusInvalid     byte = 1
	StatusUnavailable byte = 2

	maxRequestBytes = 2 + MaxBatchItems*(2+MaxClientIDBytes)
	maxReplyBytes   = 3 + MaxBatchItems*(2+MaxClientIDBytes+1+8+8)
)

var (
	ErrFrame   = errors.New("invalid limiter binary frame")
	ErrVersion = errors.New("unsupported limiter protocol version")
)
var order = binary.BigEndian

type Frame struct {
	Operation byte
	Payload   []byte
}

// ReadFrame uses exact reads: TCP packet boundaries have no protocol meaning.
// It validates the header before allocating the bounded payload.
func ReadFrame(r io.Reader) (Frame, error) {
	var h [HeaderBytes]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return Frame{}, err
	}
	if h[0] != 'L' || h[1] != 'M' {
		return Frame{}, ErrFrame
	}
	if h[2] != Version {
		return Frame{}, ErrVersion
	}
	switch h[3] {
	case OpCheck, OpPing, OpCheckReply, OpPingReply:
	default:
		return Frame{}, ErrFrame
	}
	n := order.Uint32(h[4:])
	// No valid v1 check needs a megabyte allocation. Apply schema bounds before
	// reading the payload, including for peers that never send the body.
	if (h[3] == OpCheck && n > maxRequestBytes) || (h[3] == OpCheckReply && n > maxReplyBytes) {
		return Frame{}, ErrFrame
	}
	if n > MaxBodyBytes || (h[3] == OpPing && n != 0) || (h[3] == OpPingReply && n != 1) {
		return Frame{}, ErrFrame
	}
	b := make([]byte, int(n))
	_, err := io.ReadFull(r, b)
	return Frame{Operation: h[3], Payload: b}, err
}

func WriteFrame(w io.Writer, op byte, payload []byte) error {
	if len(payload) > MaxBodyBytes {
		return ErrFrame
	}
	b := make([]byte, HeaderBytes, HeaderBytes+len(payload))
	b[0], b[1], b[2], b[3] = 'L', 'M', Version, op
	order.PutUint32(b[4:], uint32(len(payload)))
	b = append(b, payload...)
	for len(b) > 0 {
		n, err := w.Write(b)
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

func appendID(b []byte, id string) []byte {
	return append(order.AppendUint16(b, uint16(len(id))), id...)
}
func readID(b []byte) (string, []byte, error) {
	if len(b) < 2 {
		return "", nil, ErrFrame
	}
	n := int(order.Uint16(b))
	if n > MaxClientIDBytes || len(b) < 2+n {
		return "", nil, ErrFrame
	}
	id := string(b[2 : 2+n])
	if !ValidClientID(id) {
		return "", nil, ErrFrame
	}
	return id, b[2+n:], nil
}
func count(b []byte) (int, error) {
	if len(b) < 2 {
		return 0, ErrFrame
	}
	n := int(order.Uint16(b))
	if n < 1 || n > MaxBatchItems {
		return 0, ErrFrame
	}
	return n, nil
}
func EncodeChecks(req Request) ([]byte, error) {
	if len(req.Checks) < 1 || len(req.Checks) > MaxBatchItems {
		return nil, ErrFrame
	}
	b := order.AppendUint16(make([]byte, 0, 2+24*len(req.Checks)), uint16(len(req.Checks)))
	for _, c := range req.Checks {
		if !ValidClientID(c.ClientID) {
			return nil, ErrFrame
		}
		b = appendID(b, c.ClientID)
	}
	return b, nil
}

// DecodeChecks validates the entire batch before the caller consumes tokens.
func DecodeChecks(b []byte) (Request, error) {
	n, err := count(b)
	if err != nil {
		return Request{}, err
	}
	b = b[2:]
	req := Request{Checks: make([]Check, n)}
	for i := range req.Checks {
		req.Checks[i].ClientID, b, err = readID(b)
		if err != nil {
			return Request{}, err
		}
	}
	if len(b) != 0 {
		return Request{}, ErrFrame
	}
	return req, nil
}
func EncodeDecisions(ds []Decision) ([]byte, error) {
	if len(ds) < 1 || len(ds) > MaxBatchItems {
		return nil, ErrFrame
	}
	b := order.AppendUint16(make([]byte, 1, 3+40*len(ds)), uint16(len(ds)))
	for _, d := range ds {
		if !ValidClientID(d.ClientID) || d.Remaining < 0 || d.RetryAfterMs < 0 || d.Allowed != (d.RetryAfterMs == 0) {
			return nil, ErrFrame
		}
		b = appendID(b, d.ClientID)
		flag := byte(0)
		if d.Allowed {
			flag = 1
		}
		b = append(b, flag)
		b = order.AppendUint64(b, uint64(d.Remaining))
		b = order.AppendUint64(b, uint64(d.RetryAfterMs))
	}
	return b, nil
}

// DecodeDecisions verifies ordered echoed identities and all decision invariants.
// Nonzero statuses are handled by the transport before calling this function.
func DecodeDecisions(b []byte, checks []Check) ([]Decision, error) {
	if len(b) < 3 || b[0] != StatusOK {
		return nil, ErrFrame
	}
	n, err := count(b[1:])
	if err != nil || n != len(checks) {
		return nil, ErrFrame
	}
	b = b[3:]
	ds := make([]Decision, n)
	for i, c := range checks {
		id, rest, err := readID(b)
		if err != nil || id != c.ClientID || len(rest) < 17 {
			return nil, ErrFrame
		}
		rem, retry := order.Uint64(rest[1:9]), order.Uint64(rest[9:17])
		if rest[0] > 1 || rem > uint64(math.MaxInt) || retry > math.MaxInt64 || (rest[0] == 1) != (retry == 0) {
			return nil, ErrFrame
		}
		ds[i] = Decision{ClientID: id, Allowed: rest[0] == 1, Remaining: int(rem), RetryAfterMs: int64(retry)}
		b = rest[17:]
	}
	if len(b) != 0 {
		return nil, ErrFrame
	}
	return ds, nil
}
