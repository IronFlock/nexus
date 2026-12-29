package client //nolint:testpackage

import (
	"bytes"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ironflock/nexus/v3/transport/serialize"
	"github.com/ironflock/nexus/v3/wamp"
)

// TestUnpackReceivedPayload verifies that a payload that another client did not
// pack as expected is an error.
func TestUnpackReceivedPayload(t *testing.T) {
	// A field that the payload does not have, with a value nested deeper than
	// the decoders allow.
	deepCbor := append([]byte{0xa1, 0x61, 'x'}, append(bytes.Repeat([]byte{0x81}, 2000), 0x01)...)
	deepMsgpack := append([]byte{0x81, 0xa1, 'x'}, append(bytes.Repeat([]byte{0x91}, 2000), 0x01)...)
	pack := func(payload wamp.Dict) []byte {
		bin, err := (&serialize.CBORSerializer{}).SerializeDataItem(payload)
		require.NoError(t, err)
		return bin
	}

	for name, args := range map[string]wamp.List{
		"no payload":      nil,
		"number":          {7},
		"text":            {"not base64!"},
		"dictionary":      {wamp.Dict{"args": wamp.List{1}}},
		"null":            {nil},
		"deep field":      {deepCbor},
		"args dictionary": {pack(wamp.Dict{"args": wamp.Dict{"a": 1}, "kwargs": wamp.Dict{}})},
		"args text":       {pack(wamp.Dict{"args": "a"})},
		"kwargs list":     {pack(wamp.Dict{"args": wamp.List{}, "kwargs": wamp.List{1}})},
		"kwargs number":   {pack(wamp.Dict{"kwargs": 7})},
	} {
		t.Run(name, func(t *testing.T) {
			details := wamp.Dict{wamp.OptPPTSerializer: "cbor"}
			_, _, err := unpackE2EEPayload(details, args)
			require.ErrorIs(t, err, ErrSerialization)
			_, _, err = unpackPPTPayload(details, args, nil)
			require.ErrorIs(t, err, ErrSerialization)
		})
	}
	_, _, err := unpackPPTPayload(wamp.Dict{wamp.OptPPTSerializer: "msgpack"}, wamp.List{deepMsgpack}, nil)
	require.ErrorIs(t, err, ErrSerialization)

	for name, serializer := range map[string]any{"missing": nil, "number": 7, "list": wamp.List{"cbor"}} {
		t.Run("serializer "+name, func(t *testing.T) {
			_, _, err := unpackE2EEPayload(wamp.Dict{wamp.OptPPTSerializer: serializer}, wamp.List{[]byte{0xa0}})
			require.ErrorIs(t, err, ErrPPTSerializerInvalid)
		})
	}
}

// TestUnpackPayloadTypes verifies that nested values arrive as plain lists and
// dictionaries, and that args and kwargs can be missing.
func TestUnpackPayloadTypes(t *testing.T) {
	for _, name := range []string{"cbor", "msgpack", "json"} {
		details := wamp.Dict{wamp.OptPPTSerializer: name}
		packed, _, err := packPPTPayload(details,
			wamp.List{wamp.List{"a"}, wamp.Dict{"b": "c"}}, wamp.Dict{"d": wamp.Dict{"e": wamp.List{}}})
		require.NoError(t, err)
		args, kwargs, err := unpackPPTPayload(details, packed, nil)
		require.NoError(t, err)
		require.Equal(t, wamp.List{[]any{"a"}, map[string]any{"b": "c"}}, args)
		require.Equal(t, wamp.Dict{"d": map[string]any{"e": []any{}}}, kwargs)

		packed, _, err = packPPTPayload(details, nil, nil)
		require.NoError(t, err)
		args, kwargs, err = unpackPPTPayload(details, packed, nil)
		require.NoError(t, err)
		require.Nil(t, args)
		require.Nil(t, kwargs)
	}
}
