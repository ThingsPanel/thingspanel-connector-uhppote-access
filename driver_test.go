package main

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/uhppoted/uhppote-core/types"
)

func TestParseConfigRejectsMalformedAddressesAndTimeout(t *testing.T) {
	for _, cfg := range []map[string]any{{"source_id": "lab", "bind_address": "localhost"}, {"source_id": "lab", "broadcast_address": "10.0.0.255:0"}, {"source_id": "lab", "timeout_ms": 99.0}} {
		if _, err := parseConfig(cfg); err == nil {
			t.Fatalf("expected invalid config error for %#v", cfg)
		}
	}
	got, err := parseConfig(map[string]any{"source_id": "test-bus", "timeout_ms": "700", "start_from_current": false})
	if err != nil {
		t.Fatal(err)
	}
	if got.timeout.Milliseconds() != 700 || got.startCurrent {
		t.Fatalf("unexpected parsed config %#v", got)
	}
}

func TestParseConfigAcceptsResolvableBroadcastHostname(t *testing.T) {
	got, err := parseConfig(map[string]any{"source_id": "campus-test", "broadcast_address": "localhost:60000"})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got.broadcast, "127.0.0.1:") {
		t.Fatalf("broadcast hostname did not resolve to IPv4: %s", got.broadcast)
	}
}

func TestRemoteControlAuthorizationDefaultsOff(t *testing.T) {
	_, err := parseConfig(map[string]any{"source_id": "test"})
	if err != nil {
		t.Fatal(err)
	}
	if boolConfig(nil) || boolConfig(false) {
		t.Fatal("remote control must remain disabled without explicit boolean authorization")
	}
	if !boolConfig(true) {
		t.Fatal("explicit boolean authorization was not recognized")
	}
}

func TestMessageIDValidation(t *testing.T) {
	for _, id := range []string{"m-1", "E2E_99"} {
		if !validMessageID(id) {
			t.Fatalf("valid message id rejected: %s", id)
		}
	}
	for _, id := range []string{"", "a/b", "x y", strings.Repeat("x", 129)} {
		if validMessageID(id) {
			t.Fatalf("invalid message id accepted: %q", id)
		}
	}
}

func TestReadEventsIsOrderedBoundedAndRetrySafe(t *testing.T) {
	var fetched []uint32
	events, next, err := readEvents(context.Background(), 4, 510, "lab-A", func(i uint32) (*types.Event, error) {
		fetched = append(fetched, i)
		return &types.Event{Index: i, CardNumber: 123456}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if next != 504 || len(events) != 500 || len(fetched) != 500 || fetched[0] != 5 || fetched[499] != 504 {
		t.Fatalf("bad bounded read next=%d count=%d first/last=%v", next, len(events), fetched)
	}
	if _, ok := events[0]["card_number"]; ok {
		t.Fatal("raw card number leaked")
	}
	if events[0]["card_identifier"] != "[已脱敏]" {
		t.Fatalf("missing masking marker: %#v", events[0])
	}
	_, again, err := readEvents(context.Background(), next, 510, "lab-A", func(i uint32) (*types.Event, error) { return &types.Event{Index: i}, nil })
	if err != nil || again != 510 {
		t.Fatalf("second pass did not resume correctly next=%d err=%v", again, err)
	}
}

func TestReadEventsPreservesCursorOnFailureAndCancellation(t *testing.T) {
	want := errors.New("overwritten event")
	_, next, err := readEvents(context.Background(), 7, 9, "lab-A", func(i uint32) (*types.Event, error) {
		if i == 9 {
			return nil, want
		}
		return &types.Event{Index: i}, nil
	})
	if err == nil || next != 7 {
		t.Fatalf("failed read advanced cursor next=%d err=%v", next, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, next, err = readEvents(ctx, 3, 4, "lab-A", func(uint32) (*types.Event, error) { t.Fatal("fetch called after cancellation"); return nil, nil })
	if err == nil || next != 3 {
		t.Fatalf("cancel did not preserve cursor next=%d err=%v", next, err)
	}
}

func TestEventMapDoesNotExposeCardNumberAndStableIdentity(t *testing.T) {
	a := eventMap("lab-A", types.Event{SerialNumber: 405419896, Index: 12, CardNumber: 987654321, Granted: true})
	b := eventMap("lab-A", types.Event{SerialNumber: 405419896, Index: 12, CardNumber: 111111111, Granted: true})
	if !strings.HasSuffix(a["event_id"].(string), ":12") || strings.Contains(a["event_id"].(string), "405419896") || a["card_identifier"] != "[已脱敏]" {
		t.Fatalf("unexpected event map %#v", a)
	}
	if _, ok := a["card_number"]; ok {
		t.Fatal("card number exposed")
	}
	if !reflect.DeepEqual(a["event_id"], b["event_id"]) {
		t.Fatal("event dedup identity depends on card data")
	}
}

func TestDeviceNumberStableAndScoped(t *testing.T) {
	a := deviceNumber("lane-a", "405419896")
	if a != deviceNumber("lane-a", "405419896") {
		t.Fatal("device number is not deterministic")
	}
	if a == deviceNumber("lane-b", "405419896") {
		t.Fatal("different access points collided")
	}
}

func TestStatusTelemetryFromDeterministicControllerFixture(t *testing.T) {
	status := &types.Status{SystemError: 2, InputState: 0x02, RelayState: 0x05, SequenceId: 42, DoorState: map[uint8]bool{1: true, 2: false, 3: true, 4: false}, DoorButton: map[uint8]bool{1: false, 2: true, 3: false, 4: true}}
	got := statusMetrics(status)
	if _, ok := got["controller_serial"]; ok {
		t.Fatal("raw controller serial leaked")
	}
	if got["door_1_state_raw"] != true || got["door_2_state_raw"] != false || got["door_2_button_raw"] != true || got["input_state_raw"] != uint8(2) {
		t.Fatalf("unexpected deterministic telemetry fixture %#v", got)
	}
}
