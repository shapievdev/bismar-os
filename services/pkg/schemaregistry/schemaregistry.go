// Package schemaregistry resolves schema IDs and frames protobuf messages in
// the Confluent wire format.
//
// Services do not register schemas — that is done once per deploy by
// deploy/compose/scripts/register-schemas.sh (and by CI in the k8s path).
// A service that registers its own schema can quietly push an incompatible
// version to production; here the registry rejects it before anything runs.
//
// Wire format produced by Frame:
//
//	byte  0      magic 0x00
//	bytes 1..4   schema id, big endian int32
//	varints      message index path inside the .proto file
//	             (the single byte 0x00 is the shorthand for the path [0])
//	remainder    serialized protobuf message
//
// This is exactly what KafkaProtobufDeserializer expects, which is why the
// Debezium outbox connector can pass the bytes through unchanged with
// ByteArrayConverter — see deploy/compose/conf/connect/README.md.
package schemaregistry

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

// MagicByte prefixes every Confluent-framed payload.
const MagicByte byte = 0x00

// Client looks up schema IDs by subject and caches them.
type Client struct {
	baseURL string
	http    *http.Client

	mu    sync.RWMutex
	cache map[string]int32
}

// New creates a client. baseURL is e.g. http://schema-registry:8081.
func New(baseURL string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		http:    &http.Client{Timeout: 5 * time.Second},
		cache:   make(map[string]int32),
	}
}

type latestVersionResponse struct {
	Subject string `json:"subject"`
	Version int    `json:"version"`
	ID      int32  `json:"id"`
}

// SchemaID returns the registry ID of the latest version of a subject.
//
// The result is cached for the process lifetime. That is deliberate: with
// BACKWARD compatibility a newly registered version is still readable by
// existing consumers, so there is no correctness reason to re-resolve, and a
// per-message lookup would put the registry on the hot path of every order.
// A deploy restarts the service, which refreshes the cache.
func (c *Client) SchemaID(ctx context.Context, subject string) (int32, error) {
	c.mu.RLock()
	id, ok := c.cache[subject]
	c.mu.RUnlock()
	if ok {
		return id, nil
	}

	url := fmt.Sprintf("%s/subjects/%s/versions/latest", c.baseURL, subject)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return 0, fmt.Errorf("schemaregistry: build request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.schemaregistry.v1+json")

	resp, err := c.http.Do(req)
	if err != nil {
		return 0, fmt.Errorf("schemaregistry: get %s: %w", subject, err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNotFound {
		return 0, fmt.Errorf(
			"schemaregistry: subject %q is not registered; "+
				"run deploy/compose/scripts/register-schemas.sh", subject)
	}
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("schemaregistry: get %s: unexpected status %s",
			subject, resp.Status)
	}

	var out latestVersionResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return 0, fmt.Errorf("schemaregistry: decode response for %s: %w", subject, err)
	}

	c.mu.Lock()
	c.cache[subject] = out.ID
	c.mu.Unlock()
	return out.ID, nil
}

// Frame serialises msg and prefixes it with the Confluent header.
//
// The message index path is derived from the protobuf descriptor rather than
// hardcoded, so adding a message to events.proto cannot silently shift the
// index of an existing one.
func Frame(schemaID int32, msg proto.Message) ([]byte, error) {
	indexes, err := messageIndexes(msg.ProtoReflect().Descriptor())
	if err != nil {
		return nil, err
	}

	payload, err := proto.Marshal(msg)
	if err != nil {
		return nil, fmt.Errorf("schemaregistry: marshal %s: %w",
			msg.ProtoReflect().Descriptor().FullName(), err)
	}

	out := make([]byte, 0, 1+4+len(indexes)*2+1+len(payload))
	out = append(out, MagicByte)
	out = binary.BigEndian.AppendUint32(out, uint32(schemaID))
	out = appendMessageIndexes(out, indexes)
	out = append(out, payload...)
	return out, nil
}

// Unframe strips the Confluent header and returns the schema ID, the message
// index path and the protobuf payload. Used by tests and by smoke checks that
// read a message straight off the topic.
func Unframe(data []byte) (schemaID int32, indexes []int32, payload []byte, err error) {
	if len(data) < 5 {
		return 0, nil, nil, fmt.Errorf("schemaregistry: payload is %d bytes, need at least 5", len(data))
	}
	if data[0] != MagicByte {
		return 0, nil, nil, fmt.Errorf("schemaregistry: magic byte is 0x%02x, expected 0x00", data[0])
	}
	schemaID = int32(binary.BigEndian.Uint32(data[1:5]))

	rest := data[5:]
	count, n := binary.Varint(rest)
	if n <= 0 {
		return 0, nil, nil, fmt.Errorf("schemaregistry: cannot read message index count")
	}
	rest = rest[n:]

	if count == 0 {
		// Shorthand for the index path [0].
		return schemaID, []int32{0}, rest, nil
	}

	indexes = make([]int32, 0, count)
	for range count {
		v, n := binary.Varint(rest)
		if n <= 0 {
			return 0, nil, nil, fmt.Errorf("schemaregistry: cannot read message index")
		}
		indexes = append(indexes, int32(v))
		rest = rest[n:]
	}
	return schemaID, indexes, rest, nil
}

// appendMessageIndexes writes the index path using the Confluent encoding.
func appendMessageIndexes(dst []byte, indexes []int32) []byte {
	if len(indexes) == 1 && indexes[0] == 0 {
		// The spec defines a single zero byte as the optimised form of [0].
		return append(dst, 0x00)
	}
	dst = binary.AppendVarint(dst, int64(len(indexes)))
	for _, idx := range indexes {
		dst = binary.AppendVarint(dst, int64(idx))
	}
	return dst
}

// messageIndexes computes the path from the top of the .proto file down to the
// given message: its position among top-level messages, then among nested
// messages at each level.
func messageIndexes(md protoreflect.MessageDescriptor) ([]int32, error) {
	var reversed []int32

	current := md
	for {
		parent := current.Parent()
		switch p := parent.(type) {
		case protoreflect.FileDescriptor:
			idx := indexOfMessage(p.Messages(), current)
			if idx < 0 {
				return nil, fmt.Errorf(
					"schemaregistry: message %s not found among top-level messages of %s",
					current.FullName(), p.Path())
			}
			reversed = append(reversed, idx)
			// Reverse into file-to-message order.
			out := make([]int32, len(reversed))
			for i, v := range reversed {
				out[len(reversed)-1-i] = v
			}
			return out, nil

		case protoreflect.MessageDescriptor:
			idx := indexOfMessage(p.Messages(), current)
			if idx < 0 {
				return nil, fmt.Errorf(
					"schemaregistry: message %s not found among nested messages of %s",
					current.FullName(), p.FullName())
			}
			reversed = append(reversed, idx)
			current = p

		default:
			return nil, fmt.Errorf("schemaregistry: unexpected parent %T for %s",
				parent, current.FullName())
		}
	}
}

func indexOfMessage(list protoreflect.MessageDescriptors, target protoreflect.MessageDescriptor) int32 {
	for i := range list.Len() {
		if list.Get(i).FullName() == target.FullName() {
			return int32(i)
		}
	}
	return -1
}

// Subject returns the default value-subject name for a topic
// (TopicNameStrategy, which is what the Confluent deserializers assume).
func Subject(topic string) string { return topic + "-value" }
