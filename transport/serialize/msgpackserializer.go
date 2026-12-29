package serialize

import (
	"errors"
	"math"
	"reflect"

	"github.com/ugorji/go/codec"

	"github.com/ironflock/nexus/v3/wamp"
)

var mh *codec.MsgpackHandle //nolint:gochecknoglobals

func init() {
	InitMsgpackHandle()
}

// InitMsgpackHandle creates a new global MsgpackHandle.
//
// Calling InitMsgpackHandle discards existing extensions, and cannot be called
// concurrently with other serialization functions.
func InitMsgpackHandle() {
	mh = new(codec.MsgpackHandle)
	mh.WriteExt = true
	mh.MapType = reflect.TypeFor[map[string]any]()
}

// MsgpackRegisterExtension registers a custom type for special serialization.
//
// MsgpackRegisterExtension cannot be called after the MsgpackHandle is already
// initialized. If it is necessary to register extensions after MsgpackHandle
// initialization, call InitMsgpackHandle to reinitialize the MsgpackHandle.
// After calling InitMsgpackHandle, call MsgpackRegisterExtension to
// re-register any extensions, since InitMsgpackHandle discards all previously
// registered extensions.
//
// To deregister an Extension, call MsgpackRegisterExtension with nil encode
// and/or nil decode.
func MsgpackRegisterExtension(rt reflect.Type, tag byte, encode func(reflect.Value) ([]byte, error), decode func(reflect.Value, []byte) error) error { //nolint:lll
	if encode == nil || decode == nil {
		return mh.SetBytesExt(rt, uint64(tag), nil)
	}
	return mh.SetBytesExt(rt, uint64(tag), bytesExtWrapper{encode, decode})
}

// MessagePackSerializer is an implementation of Serializer that handles
// serializing and deserializing msgpack encoded payloads.
type MessagePackSerializer struct{}

// ID returns the MSGPACK Serialization constant.
func (s *MessagePackSerializer) ID() Serialization { return MSGPACK }

// Serialize encodes a Message into a msgpack payload. Recognizes
// *wamp.SharedMessage's per-serializer cache; see jsonserializer.go.
func (s *MessagePackSerializer) Serialize(msg wamp.Message) ([]byte, error) {
	if shared, ok := msg.(*wamp.SharedMessage); ok {
		if b, hit := shared.Cached(int(MSGPACK)); hit {
			return b, nil
		}
		var b []byte
		err := codec.NewEncoderBytes(&b, mh).Encode(msgToList(shared.Inner))
		return b, err
	}
	var b []byte
	err := codec.NewEncoderBytes(&b, mh).Encode(msgToList(msg))
	return b, err
}

// Deserialize decodes a msgpack payload into a Message.
func (s *MessagePackSerializer) Deserialize(data []byte) (wamp.Message, error) {
	return s.DeserializeLimit(data, 0)
}

// DeserializeLimit is Deserialize with a limit on the number of values. See
// LimitedDeserializer.
func (s *MessagePackSerializer) DeserializeLimit(data []byte, maxValues int) (wamp.Message, error) {
	// A short message is checked too. The decoder makes room for the number of
	// values that an array or map says it has, before it finds them missing.
	if maxValues > 0 {
		if _, err := checkMsgpack(data, maxValues); err != nil {
			return nil, err
		}
	}
	var v []any
	err := codec.NewDecoderBytes(data, mh).Decode(&v)
	if err != nil {
		return nil, err
	}
	if len(v) == 0 {
		return nil, errors.New("invalid message")
	}

	typ, ok := v[0].(int64)
	if !ok {
		utyp, ok := v[0].(uint64)
		if !ok || utyp > math.MaxInt {
			return nil, errors.New("unsupported message format")
		}
		typ = int64(utyp)
	}
	return listToMsg(wamp.MessageType(typ), v)
}

// SerializeDataItem encodes any object/structure into a msgpack payload.
func (s *MessagePackSerializer) SerializeDataItem(item any) ([]byte, error) {
	var b []byte
	err := codec.NewEncoderBytes(&b, mh).Encode(item)
	return b, err
}

// DeserializeDataItem decodes a json payload into an object/structure.
func (s *MessagePackSerializer) DeserializeDataItem(data []byte, v any) error {
	return codec.NewDecoderBytes(data, mh).Decode(&v)
}

type bytesExtWrapper struct {
	encFn func(reflect.Value) ([]byte, error)
	decFn func(reflect.Value, []byte) error
}

func (x bytesExtWrapper) WriteExt(v any) []byte {
	bs, err := x.encFn(reflect.ValueOf(v))
	if err != nil {
		// Panic is recovered by codec package and returned as an error.
		panic(err)
	}
	return bs
}

func (x bytesExtWrapper) ReadExt(v any, bs []byte) {
	err := x.decFn(reflect.ValueOf(v), bs)
	if err != nil {
		// Panic is recovered by codec package and returned as an error.
		panic(err)
	}
}
