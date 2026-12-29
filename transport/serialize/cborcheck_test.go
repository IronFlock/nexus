package serialize_test

import (
	"bytes"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ugorji/go/codec"

	"github.com/ironflock/nexus/v3/transport/serialize"
	"github.com/ironflock/nexus/v3/wamp"
)

// cborEvent returns an EVENT message in CBOR whose only argument is item.
func cborEvent(item ...byte) []byte {
	return append([]byte{0x85, 0x18, byte(wamp.EVENT), 1, 2, 0xa0, 0x81}, item...)
}

// decodeCborArgument decodes an EVENT with item as its argument, and item alone.
func decodeCborArgument(t *testing.T, item ...byte) (any, error) {
	t.Helper()
	s := &serialize.CBORSerializer{}
	var alone any
	itemErr := s.DeserializeDataItem(item, &alone)
	msg, err := s.Deserialize(cborEvent(item...))
	require.Equal(t, err == nil, itemErr == nil, "%v, %v", err, itemErr)
	if err != nil {
		return nil, err
	}
	arg := msg.(*wamp.Event).Arguments[0]
	require.Equal(t, arg, alone)
	return arg, nil
}

// TestCBORTags verifies that a tagged value is decoded, and that a value with
// more tags than any known use needs is refused.
func TestCBORTags(t *testing.T) {
	// Two items with the most tags allowed, each around a list with a value
	// that has a tag too.
	item := append(bytes.Repeat([]byte{0xc6}, 16), 0x81, 0xc7, 0x05)
	arg, err := decodeCborArgument(t, append([]byte{0x82}, append(item, item...)...)...)
	require.NoError(t, err)
	list := arg.([]any)
	require.Len(t, list, 2)
	for _, v := range list {
		for range 16 {
			ext, ok := v.(codec.RawExt)
			require.True(t, ok, "got %T", v)
			require.Equal(t, uint64(6), ext.Tag)
			v = ext.Value
		}
		require.Equal(t, []any{codec.RawExt{Tag: 7, Value: uint64(5)}}, v)
	}

	for name, tag := range map[string][]byte{
		"1 byte":        {0xc6},
		"2 bytes":       {0xd8, 0x64},
		"3 bytes":       {0xd9, 0x01, 0x00},
		"5 bytes":       {0xda, 0x01, 0x00, 0x00, 0x00},
		"9 bytes":       {0xdb, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00},
		"self-describe": {0xd9, 0xd9, 0xf7},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeCborArgument(t, append(bytes.Repeat(tag, 16), 0x05)...)
			require.NoError(t, err)
			_, err = decodeCborArgument(t, append(bytes.Repeat(tag, 17), 0x05)...)
			require.ErrorContains(t, err, "too many nested tags")
		})
	}
}

// TestCBORDepth verifies the limit for nested arrays and maps, also with tags
// between them, and that the deepest value allowed can be sent on.
func TestCBORDepth(t *testing.T) {
	level := append(bytes.Repeat([]byte{0xc6}, 16), 0x81)
	// The message and its list of arguments are two levels.
	arg, err := decodeCborArgument(t, append(bytes.Repeat(level, 1000), 0x05)...)
	require.NoError(t, err)
	for _, s := range []serialize.Serializer{
		&serialize.CBORSerializer{}, &serialize.JSONSerializer{}, &serialize.MessagePackSerializer{},
	} {
		_, err = s.Serialize(&wamp.Event{Arguments: wamp.List{arg}})
		require.NoError(t, err)
	}
	for _, level := range [][]byte{{0x81}, {0x9f}, {0xa1, 0x61, 'a'}, {0xbf, 0x61, 'a'}, level} {
		_, err = decodeCborArgument(t, append(bytes.Repeat(level, 1100), 0x05)...)
		require.Error(t, err)
	}
}

// TestCBORValues verifies that the check before decoding lets every kind of
// value pass.
func TestCBORValues(t *testing.T) {
	for name, tc := range map[string]struct {
		item []byte
		want any
	}{
		"integer":             {[]byte{0x1a, 0x00, 0x01, 0x00, 0x00}, uint64(65536)},
		"negative integer":    {[]byte{0x38, 0x63}, int64(-100)},
		"float16":             {[]byte{0xf9, 0x3c, 0x00}, 1.0},
		"float32":             {[]byte{0xfa, 0x3f, 0x80, 0x00, 0x00}, 1.0},
		"float64":             {[]byte{0xfb, 0x3f, 0xf0, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}, 1.0},
		"true":                {[]byte{0xf5}, true},
		"null":                {[]byte{0xf6}, nil},
		"undefined":           {[]byte{0xf7}, nil},
		"text":                {[]byte{0x63, 0xd8, 0xa7, 'b'}, "\u0627b"},
		"bytes like tags":     {append([]byte{0x58, 0x64}, bytes.Repeat([]byte{0xc6}, 100)...), bytes.Repeat([]byte{0xc6}, 100)},
		"text in parts":       {[]byte{0x7f, 0x61, 'a', 0x60, 0x62, 'b', 'c', 0xff}, "abc"},
		"bytes in parts":      {[]byte{0x5f, 0x41, 1, 0x42, 2, 3, 0xff}, []byte{1, 2, 3}},
		"empty list":          {[]byte{0x80}, []any{}},
		"list without length": {[]byte{0x9f, 0x01, 0x82, 0x02, 0x03, 0x9f, 0xff, 0xff}, []any{uint64(1), []any{uint64(2), uint64(3)}, []any{}}},
		"map":                 {[]byte{0xa2, 0x61, 'a', 0xa0, 0x41, 'b', 0x80}, map[string]any{"a": map[string]any{}, "b": []any{}}},
		"map without length":  {[]byte{0xbf, 0x61, 'a', 0x01, 0x7f, 0x61, 'b', 0xff, 0x02, 0xff}, map[string]any{"a": uint64(1), "b": uint64(2)}},
		"time as text":        {append([]byte{0xc0, 0x74}, "2026-12-29T12:00:00Z"...), time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)},
		"time as number":      {[]byte{0xc1, 0x18, 0x3c}, time.Unix(60, 0).UTC()},
		"big integer":         {[]byte{0xc2, 0x42, 0x01, 0x00}, 256.0},
		"tagged map":          {[]byte{0xd8, 0x64, 0xa1, 0x61, 'a', 0x01}, codec.RawExt{Tag: 100, Value: map[string]any{"a": uint64(1)}}},
		// The last value counts, whatever the type of the first.
		"key twice": {[]byte{0xa2, 0x61, 'a', 0x61, 'x', 0x61, 'a', 0x05}, map[string]any{"a": uint64(5)}},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := decodeCborArgument(t, tc.item...)
			require.NoError(t, err)
			require.Equal(t, tc.want, got)
		})
	}
}

// TestCBORMalformed verifies that data that is not well-formed is an error.
func TestCBORMalformed(t *testing.T) {
	for name, item := range map[string][]byte{
		"nothing":                      {},
		"integer cut off":              {0x19, 0x01},
		"reserved length":              {0x1c},
		"integer without length":       {0x1f},
		"tag without length":           {0xdf, 0x01},
		"tag without value":            {0xc6},
		"text cut off":                 {0x62, 'a'},
		"text longer than any message": {0x7b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 'a'},
		"text in parts, other part":    {0x7f, 0x41, 1, 0xff},
		"text in parts, nested":        {0x7f, 0x7f, 0x61, 'a', 0xff, 0xff},
		"text in parts, no end":        {0x7f, 0x61, 'a'},
		"list cut off":                 {0x82, 0x01},
		"list with the largest length": {0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01, 0xff},
		"list with an end":             {0x82, 0x01, 0xff},
		"list ended by a tagged end":   {0x9f, 0xc6, 0xff},
		"end without a start":          {0xff},
		"map cut off":                  {0xa1, 0x61, 'a'},
		"map ended after a key":        {0xbf, 0x61, 'a', 0xff},
		"map with a number as key":     {0xa1, 0x01, 0x61, 'a'},
		"map with null as key":         {0xa1, 0xf6, 0x01},
		"map with a tagged key":        {0xa1, 0xc6, 0x61, 'a', 0x01},
		"map with a list as key":       {0xa1, 0x81, 0x01, 0x01},
		"time as list":                 {0xc0, 0x81, 0x01},
		"time with two tags":           {0xc1, 0xc2, 0x41, 0x01},
		"big integer as text":          {0xc2, 0x61, 'a'},
		"decimal fraction as bytes":    {0xc4, 0x52, 0x01, 0x02},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := decodeCborArgument(t, item...)
			require.Error(t, err)
		})
	}
}
