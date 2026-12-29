package main

import (
	"encoding/binary"
	"testing"

	codec "github.com/uhppoted/uhppote-core/encoding/UTO311-L0x"
	"github.com/uhppoted/uhppote-core/messages"
)

// This fixture constructs a status response from the documented 64-byte
// message envelope and fields, then exercises the pinned upstream decoder.
func TestConstructedUT0311StatusFrameAndMalformedFrames(t *testing.T) {
	var frame [64]byte
	frame[0], frame[1] = 0x17, 0x20
	binary.LittleEndian.PutUint32(frame[4:8], 405419896)
	frame[28], frame[29], frame[30], frame[31] = 1, 0, 1, 0
	frame[32], frame[33], frame[34], frame[35] = 0, 1, 0, 1
	frame[36], frame[49], frame[50] = 3, 5, 2
	binary.LittleEndian.PutUint32(frame[40:44], 42)
	var decoded messages.GetStatusResponse
	if err := codec.Unmarshal(frame[:], &decoded); err != nil {
		t.Fatalf("decode constructed status frame: %v", err)
	}
	if uint32(decoded.SerialNumber) != 405419896 || !decoded.Door1State || decoded.Door2State || decoded.SystemError != 3 || decoded.SequenceId != 42 {
		t.Fatalf("unexpected decoded status %#v", decoded)
	}
	if err := codec.Unmarshal(frame[:63], &decoded); err == nil {
		t.Fatal("accepted truncated response frame")
	}
	frame[0] = 0x00
	if err := codec.Unmarshal(frame[:], &decoded); err == nil {
		t.Fatal("accepted invalid start marker")
	}
}
