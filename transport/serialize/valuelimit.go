package serialize

import (
	"errors"

	"github.com/ironflock/nexus/v3/wamp"
)

// ErrTooManyValues is returned for a message that has more values than allowed.
// See LimitedDeserializer.
var ErrTooManyValues = errors.New("message has too many values")

// LimitedDeserializer is an optional interface that a Serializer may satisfy to
// refuse a message by the number of its values, before it decodes any of them.
//
// The number of values says more about the memory a decoded message needs than
// its size does: a short string and an empty map are one byte each, but a map
// takes many times that once it is decoded.
//
// Everything that is decoded counts as a value: numbers, strings, true, false
// and null, each array and map in addition to what is in it, each key of a map,
// and each CBOR tag in addition to what it tags. The message itself is an array
// and so counts too.
type LimitedDeserializer interface {
	// DeserializeLimit does the same as Deserialize, but returns
	// ErrTooManyValues if the message has more than maxValues values. If
	// maxValues is <= 0 there is no limit.
	DeserializeLimit(data []byte, maxValues int) (wamp.Message, error)
}
