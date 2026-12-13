package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestBinaryGoldenFrame(t *testing.T) {
	b, err := EncodeChecks(Request{Checks: []Check{{ClientID: "acme"}}})
	if err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := WriteFrame(&out, OpCheck, b); err != nil {
		t.Fatal(err)
	}
	want := []byte{'L', 'M', 1, 1, 0, 0, 0, 8, 0, 1, 0, 4, 'a', 'c', 'm', 'e'}
	if !bytes.Equal(out.Bytes(), want) {
		t.Fatalf("%x", out.Bytes())
	}
	f, err := ReadFrame(&out)
	if err != nil || f.Operation != OpCheck {
		t.Fatal(f, err)
	}
	req, err := DecodeChecks(f.Payload)
	if err != nil || req.Checks[0].ClientID != "acme" {
		t.Fatal(req, err)
	}
	ds := []Decision{{ClientID: "acme", Allowed: true, Remaining: 99}, {ClientID: "acme", RetryAfterMs: 50}}
	reply, err := EncodeDecisions(ds)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeDecisions(reply, []Check{{"acme"}, {"acme"}})
	if err != nil || len(got) != 2 || got[0] != ds[0] || got[1] != ds[1] {
		t.Fatal(got, err)
	}
	for i := range len(reply) {
		if _, err := DecodeDecisions(reply[:i], []Check{{"acme"}, {"acme"}}); err == nil {
			t.Fatalf("accepted truncated payload %d", i)
		}
	}
	if _, err := DecodeDecisions(reply, []Check{{"wrong"}, {"acme"}}); err == nil {
		t.Fatal("accepted reordered identities")
	}
	if _, err := DecodeDecisions(append(reply, 0), []Check{{"acme"}, {"acme"}}); err == nil {
		t.Fatal("accepted trailing bytes")
	}
}
func TestFrameHeaderValidationBeforeAllocation(t *testing.T) {
	for _, tc := range []struct {
		name   string
		header []byte
		want   error
	}{
		{"version", []byte{'L', 'M', 2, 1, 255, 255, 255, 255}, ErrVersion},
		{"magic", []byte{'H', 'T', 1, 1, 0, 0, 0, 0}, ErrFrame},
		{"oversized", []byte{'L', 'M', 1, 1, 255, 255, 255, 255}, ErrFrame},
		{"opcode", []byte{'L', 'M', 1, 3, 0, 0, 0, 0}, ErrFrame},
		{"ping-payload", []byte{'L', 'M', 1, 2, 0, 0, 0, 1}, ErrFrame},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ReadFrame(bytes.NewReader(tc.header)); !errors.Is(err, tc.want) {
				t.Fatal(err)
			}
		})
	}
}
func TestFrameFragmentationAndCoalescing(t *testing.T) {
	var out bytes.Buffer
	_ = WriteFrame(&out, OpPing, nil)
	_ = WriteFrame(&out, OpPingReply, []byte{0})
	reader := oneByteReader{&out}
	for _, op := range []byte{OpPing, OpPingReply} {
		f, err := ReadFrame(reader)
		if err != nil || f.Operation != op {
			t.Fatal(f, err)
		}
	}
	if _, err := ReadFrame(reader); !errors.Is(err, io.EOF) {
		t.Fatal(err)
	}
}

type oneByteReader struct{ io.Reader }

func (r oneByteReader) Read(b []byte) (int, error) { return r.Reader.Read(b[:min(1, len(b))]) }

type shortWriter struct{ bytes.Buffer }

func (w *shortWriter) Write(b []byte) (int, error) { return w.Buffer.Write(b[:min(2, len(b))]) }
func TestShortWrites(t *testing.T) {
	var w shortWriter
	if err := WriteFrame(&w, OpPing, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := ReadFrame(&w); err != nil {
		t.Fatal(err)
	}
}
func TestInvalidChecksAndDecisionFields(t *testing.T) {
	for _, b := range [][]byte{nil, {0, 0}, {0, 129}, {0, 1, 0, 1, 255}, {0, 1, 0, 0}, {0, 1, 0, 1, 'a', 0}} {
		if _, err := DecodeChecks(b); err == nil {
			t.Fatalf("accepted %x", b)
		}
	}
	ds := []Decision{{ClientID: "a", Allowed: true, Remaining: 1}}
	body, _ := EncodeDecisions(ds)
	for _, mutate := range []func([]byte){
		func(b []byte) { b[6] = 2 },
		func(b []byte) { binary.BigEndian.PutUint64(b[7:15], ^uint64(0)) },
		func(b []byte) { binary.BigEndian.PutUint64(b[15:23], ^uint64(0)) },
		func(b []byte) { b[22] = 1 },
	} {
		b := bytes.Clone(body)
		mutate(b)
		if _, err := DecodeDecisions(b, []Check{{"a"}}); err == nil {
			t.Fatalf("accepted %x", b)
		}
	}
}
func FuzzBinaryDecoders(f *testing.F) {
	f.Add([]byte{0, 1, 0, 1, 'a'})
	f.Add([]byte{'L', 'M', 1, 2, 0, 0, 0, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = DecodeChecks(b)
		_, _ = DecodeDecisions(b, []Check{{"a"}})
		_, _ = ReadFrame(bytes.NewReader(b))
	})
}

func TestFrameSchemaBoundsBeforeAllocation(t *testing.T) {
	for _, tc := range []struct {
		op byte
		n  uint32
	}{{OpCheck, uint32(2 + MaxBatchItems*(2+MaxClientIDBytes) + 1)}, {OpCheckReply, uint32(3 + MaxBatchItems*(2+MaxClientIDBytes+17) + 1)}} {
		h := []byte{'L', 'M', Version, tc.op, 0, 0, 0, 0}
		binary.BigEndian.PutUint32(h[4:], tc.n)
		if _, err := ReadFrame(bytes.NewReader(h)); !errors.Is(err, ErrFrame) {
			t.Fatalf("accepted oversized v1 frame: %v", err)
		}
	}
	req := Request{Checks: make([]Check, MaxBatchItems)}
	ds := make([]Decision, MaxBatchItems)
	for i := range req.Checks {
		req.Checks[i].ClientID = strings.Repeat("x", MaxClientIDBytes)
		ds[i] = Decision{ClientID: req.Checks[i].ClientID, Allowed: true}
	}
	body, err := EncodeChecks(req)
	if err != nil {
		t.Fatal(err)
	}
	var wire bytes.Buffer
	if err := WriteFrame(&wire, OpCheck, body); err != nil {
		t.Fatal(err)
	}
	frame, err := ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeChecks(frame.Payload); err != nil || len(got.Checks) != MaxBatchItems {
		t.Fatal(err)
	}
	body, err = EncodeDecisions(ds)
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteFrame(&wire, OpCheckReply, body); err != nil {
		t.Fatal(err)
	}
	frame, err = ReadFrame(&wire)
	if err != nil {
		t.Fatal(err)
	}
	if got, err := DecodeDecisions(frame.Payload, req.Checks); err != nil || len(got) != MaxBatchItems {
		t.Fatal(err)
	}
}
