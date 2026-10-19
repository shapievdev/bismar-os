package schemaregistry

import (
	"bytes"
	"testing"

	"google.golang.org/protobuf/proto"

	commonv1 "pro.bismar/aios/services/gen/bismar/common/v1"
	eventsv1 "pro.bismar/aios/services/gen/bismar/events/v1"
)

func TestFrameHeader(t *testing.T) {
	msg := &eventsv1.OrderCreated{
		OrderId:    "ORD-1",
		CustomerId: "CUST-1",
		Total:      &commonv1.Money{AmountMinor: 123456, CurrencyCode: "RUB"},
	}

	framed, err := Frame(42, msg)
	if err != nil {
		t.Fatalf("Frame: %v", err)
	}

	if framed[0] != MagicByte {
		t.Fatalf("magic byte = 0x%02x, want 0x00", framed[0])
	}

	id, indexes, payload, err := Unframe(framed)
	if err != nil {
		t.Fatalf("Unframe: %v", err)
	}
	if id != 42 {
		t.Errorf("schema id = %d, want 42", id)
	}

	// OrderCreated is the third top-level message in events.proto
	// (EventMeta, OrderEventItem, OrderCreated), so its index path is [2].
	// Hardcoding the expectation here is on purpose: if someone reorders the
	// messages in events.proto, consumers break and this test says so.
	if len(indexes) != 1 || indexes[0] != 2 {
		t.Errorf("message indexes = %v, want [2]", indexes)
	}

	var back eventsv1.OrderCreated
	if err := proto.Unmarshal(payload, &back); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if back.OrderId != "ORD-1" {
		t.Errorf("order_id = %q, want ORD-1", back.OrderId)
	}
	if back.Total.GetAmountMinor() != 123456 {
		t.Errorf("total = %d, want 123456", back.Total.GetAmountMinor())
	}
}

func TestFrameFirstMessageUsesShorthand(t *testing.T) {
	// EventMeta is the first message in events.proto, so the index path is [0]
	// and must be encoded as a single zero byte, not as the pair [1, 0].
	framed, err := Frame(7, &eventsv1.EventMeta{EventId: "e-1"})
	if err != nil {
		t.Fatalf("Frame: %v", err)
	}

	header := framed[:6]
	want := []byte{0x00, 0x00, 0x00, 0x00, 0x07, 0x00}
	if !bytes.Equal(header, want) {
		t.Errorf("header = % x, want % x", header, want)
	}

	_, indexes, _, err := Unframe(framed)
	if err != nil {
		t.Fatalf("Unframe: %v", err)
	}
	if len(indexes) != 1 || indexes[0] != 0 {
		t.Errorf("message indexes = %v, want [0]", indexes)
	}
}

func TestUnframeRejectsGarbage(t *testing.T) {
	cases := map[string][]byte{
		"too short":   {0x00, 0x01},
		"bad magic":   {0x01, 0x00, 0x00, 0x00, 0x05, 0x00},
		"empty input": {},
	}
	for name, input := range cases {
		t.Run(name, func(t *testing.T) {
			if _, _, _, err := Unframe(input); err == nil {
				t.Fatalf("Unframe(% x) = nil error, want error", input)
			}
		})
	}
}

func TestSubject(t *testing.T) {
	if got := Subject("bismar.orders.events"); got != "bismar.orders.events-value" {
		t.Errorf("Subject = %q", got)
	}
}
