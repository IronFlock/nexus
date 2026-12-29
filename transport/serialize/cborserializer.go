package serialize

import (
	"errors"
	"reflect"

	"github.com/ugorji/go/codec"

	"github.com/ironflock/nexus/v3/wamp"
)

var ch *codec.CborHandle //nolint:gochecknoglobals

func init() {
	ch = &codec.CborHandle{}
	ch.MapType = reflect.TypeFor[map[string]any]()
	// If a key occurs twice in a map, decode the second value like any other,
	// not into the type of the first. See checkCbor.
	ch.MapValueReset = true
}

// CBORSerializer is an implementation of Serializer that handles
// serializing and deserializing cbor encoded payloads.
type CBORSerializer struct{}

// ID returns the CBOR Serialization constant.
func (s *CBORSerializer) ID() Serialization { return CBOR }

// Serialize encodes a Message into a cbor payload. Recognizes
// *wamp.SharedMessage's per-serializer cache; see jsonserializer.go.
func (s *CBORSerializer) Serialize(msg wamp.Message) ([]byte, error) {
	if shared, ok := msg.(*wamp.SharedMessage); ok {
		if b, hit := shared.Cached(int(CBOR)); hit {
			return b, nil
		}
		var b []byte
		err := codec.NewEncoderBytes(&b, ch).Encode(msgToList(shared.Inner))
		return b, err
	}
	var b []byte
	err := codec.NewEncoderBytes(&b, ch).Encode(msgToList(msg))
	return b, err
}

// Deserialize decodes a cbor payload into a Message.
func (s *CBORSerializer) Deserialize(data []byte) (wamp.Message, error) {
	return s.DeserializeLimit(data, 0)
}

// DeserializeLimit is Deserialize with a limit on the number of values. See
// LimitedDeserializer.
func (s *CBORSerializer) DeserializeLimit(data []byte, maxValues int) (wamp.Message, error) {
	if _, err := checkCbor(data, maxValues); err != nil {
		return nil, err
	}
	var v []any
	err := codec.NewDecoderBytes(data, ch).Decode(&v)
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, errors.New("invalid message")
	}

	// cbor deserializer gives us a uint64 instead of an int64, whyever it
	// doesn't matter here, because valid values are only within an 8bit range.
	utyp, ok := v[0].(uint64)
	if !ok {
		return nil, errors.New("unsupported message format")
	}
	typ := int(utyp) //nolint:gosec
	return listToMsg(wamp.MessageType(typ), v)
}

// SerializeDataItem encodes any object/structure into a cbor payload.
func (s *CBORSerializer) SerializeDataItem(item any) ([]byte, error) {
	var b []byte
	err := codec.NewEncoderBytes(&b, ch).Encode(item)
	return b, err
}

// DeserializeDataItem decodes a json payload into an object/structure.
func (s *CBORSerializer) DeserializeDataItem(data []byte, v any) error {
	if _, err := checkCbor(data, 0); err != nil {
		return err
	}
	return codec.NewDecoderBytes(data, ch).Decode(&v)
}
