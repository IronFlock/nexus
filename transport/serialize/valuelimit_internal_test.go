package serialize

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ugorji/go/codec"

	"github.com/ironflock/nexus/v3/wamp"
)

// limitFormat is one wire format with its check.
type limitFormat struct {
	name       string
	serializer interface {
		Serializer
		LimitedDeserializer
	}
	check  func(data []byte, maxValues int) (int, error)
	handle func() codec.Handle
}

var limitFormats = []limitFormat{ //nolint:gochecknoglobals
	{"json", &JSONSerializer{}, checkJSON, func() codec.Handle { return jh }},
	{"msgpack", &MessagePackSerializer{}, checkMsgpack, func() codec.Handle { return mh }},
	{"cbor", &CBORSerializer{}, checkCbor, func() codec.Handle { return ch }},
}

// countValues counts what LimitedDeserializer documents as values.
func countValues(v any) int {
	n := 1
	switch v := v.(type) {
	case []any:
		for _, item := range v {
			n += countValues(item)
		}
	case map[string]any:
		for _, item := range v {
			n += 1 + countValues(item)
		}
	case codec.RawExt:
		if v.Value != nil { // a CBOR tag
			n += countValues(v.Value)
		}
	}
	return n
}

// randomValue returns a value as a client could send it.
func randomValue(rnd *rand.Rand, depth int) any {
	kind := rnd.Intn(10)
	if depth == 0 {
		kind = rnd.Intn(8)
	}
	switch kind {
	case 0:
		return nil
	case 1:
		return rnd.Intn(2) == 0
	case 2:
		return rnd.Int63() >> rnd.Intn(63)
	case 3:
		return -rnd.Int63() >> rnd.Intn(63)
	case 4:
		return rnd.NormFloat64() * 1e10
	case 5, 6:
		return randomString(rnd)
	case 7:
		return []byte(randomString(rnd))
	case 8:
		list := make([]any, rnd.Intn(20))
		for i := range list {
			list[i] = randomValue(rnd, depth-1)
		}
		return list
	}
	m := map[string]any{}
	for range rnd.Intn(20) {
		m[randomString(rnd)] = randomValue(rnd, depth-1)
	}
	return m
}

func randomString(rnd *rand.Rand) string {
	parts := []string{"a", `"`, `\`, `\"`, `\\`, "[", "]", "{", "}", ",", ":", "\n", "\x00", "ü", "\u2028", "😀", "<", "1", "u", " "}
	var b strings.Builder
	n := rnd.Intn(12)
	if rnd.Intn(10) == 0 {
		n = rnd.Intn(400)
	}
	for range n {
		b.WriteString(parts[rnd.Intn(len(parts))])
	}
	return b.String()
}

// The check counts exactly what was sent, in every format, and a limit of that
// number lets the message pass while a smaller one does not.
func TestValueCountExact(t *testing.T) {
	rnd := rand.New(rand.NewSource(1))
	for range 2000 {
		value := []any{36, randomValue(rnd, 4)}
		want := countValues(value)
		encoded := map[string][]byte{}
		for _, f := range limitFormats {
			data, err := f.serializer.SerializeDataItem(value)
			require.NoError(t, err)
			encoded[f.name] = data
		}
		indented, err := json.MarshalIndent(value, "", "\t")
		require.NoError(t, err)
		for _, f := range limitFormats {
			messages := [][]byte{encoded[f.name]}
			if f.name == "json" {
				messages = append(messages, indented)
			}
			for _, data := range messages {
				got, err := f.check(data, 0)
				require.NoError(t, err, "%s %q", f.name, data)
				require.Equal(t, want, got, "%s %q", f.name, data)
				_, err = f.check(data, want)
				require.NoError(t, err)
				_, err = f.check(data, want-1)
				require.ErrorIs(t, err, ErrTooManyValues)
			}
		}
	}
}

// checkAgainstDecoder verifies, for any data, that the check accepts nothing
// that has more values for the decoder than it counted.
func checkAgainstDecoder(t *testing.T, f limitFormat, data []byte) {
	t.Helper()
	n, err := f.check(data, 0)
	var list []any
	var item any
	listErr := codec.NewDecoderBytes(data, f.handle()).Decode(&list)
	itemErr := codec.NewDecoderBytes(data, f.handle()).Decode(&item)
	if err != nil {
		switch f.name {
		case "json":
			// The decoder is not strict. The check may refuse what is no JSON.
			if itemErr == nil {
				require.False(t, json.Valid(data), "%q: %v", data, err)
			}
		case "msgpack":
			require.Error(t, listErr, "%x: %v", data, err)
			require.Error(t, itemErr, "%x: %v", data, err)
		}
		return
	}
	if listErr == nil {
		// Keys and values of a map are the items of the list then.
		require.LessOrEqual(t, countValues(list), n, "%q", data)
	}
	if itemErr == nil {
		require.LessOrEqual(t, countValues(item), n, "%q", data)
	}
	_, err = f.check(data, n)
	require.NoError(t, err)
	if n > 1 {
		_, err = f.check(data, n-1)
		require.ErrorIs(t, err, ErrTooManyValues)
		_, err = f.serializer.DeserializeLimit(data, 1)
		require.Error(t, err)
	}
}

// Messages with bytes changed, removed or repeated.
func TestValueCountMalformed(t *testing.T) {
	rnd := rand.New(rand.NewSource(2))
	for _, f := range limitFormats {
		t.Run(f.name, func(t *testing.T) {
			for range 20000 {
				data, err := f.serializer.SerializeDataItem([]any{36, randomValue(rnd, 2)})
				require.NoError(t, err)
				for range 1 + rnd.Intn(3) {
					i := rnd.Intn(len(data) + 1)
					switch rnd.Intn(3) {
					case 0:
						data = data[:i]
					case 1:
						data = append(data[:i:i], data[min(len(data), i+rnd.Intn(4)):]...)
					case 2:
						if i < len(data) {
							data[i] = byte(rnd.Intn(256))
						}
					}
				}
				checkAgainstDecoder(t, f, data)
			}
		})
	}
}

func fuzzCheck(f *testing.F, format limitFormat, seeds ...string) {
	f.Helper()
	rnd := rand.New(rand.NewSource(3))
	for range 20 {
		data, err := format.serializer.SerializeDataItem([]any{36, randomValue(rnd, 2)})
		require.NoError(f, err)
		f.Add(data)
	}
	for _, s := range seeds {
		f.Add([]byte(s))
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) > 4096 {
			return
		}
		checkAgainstDecoder(t, format, data)
	})
}

func FuzzCheckJSON(f *testing.F) {
	fuzzCheck(f, limitFormats[0],
		`[36, 1, {}, [], ["a", {"b": null, "c": [true, false, -1.5e+7]}]]`,
		"\t[ 1 ,\r\n[ ] , { } ]  trailing", `{"a":1,"a":[1,2]}`, `[1,]`, `[,1]`, `{"a"}`, `{"a":1,}`, `[1 2]`, `[1"a"]`, `{:1}`,
		`[}`, `{]`, `[1}`, `{"a":1]`, `{1:2,true:3,null:4}`, `{[1]:2}`, `["\"","\\",["\\\""]]`, `["\u0022",1]`, `["\u"""",1]`,
		`["\ud83d\ude00",1]`, `["\ud83d",1,2,3,4]`, `["\ud83d\"abcdef",1]`, `["\uD83Dxx`, `["\`, `[tru]`, `[nul`, `[NaN]`, `"a"`, `1`, ``,
		strings.Repeat("[", 1100)+strings.Repeat("]", 1100), strings.Repeat(`{"a":`, 1022)+"1"+strings.Repeat("}", 1022))
}

func FuzzCheckMsgpack(f *testing.F) {
	fuzzCheck(f, limitFormats[1],
		"\x92\x24\x82\xa1a\xc0\xa1b\x90", "\x91\xc1", "\xdc\x00\x02\x01\x02", "\xdd\xff\xff\xff\xff\x01", "\xdf\x80\x00\x00\x00\x01",
		"\x91\xc7\x0c\xff\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00", "\x91\xd6\xff\x00\x00\x00\x01", "\x91\xd4\x05\x01",
		"\x91\xd9\x01a", "\x91\xda\x00\x01a", "\x91\xdb\x00\x00\x00\x01a", "\x91\xc4\x01a", "\x91\xc5\x00\x01a", "\x91\xc6\x00\x00\x00\x01a",
		"\x81\x92\x01\x02\x03", "\x81\xc0\x01", "\x81\x05\x01", "\x9a\xca\x00\x00\x00\x00\xcb\x00\x00\x00\x00\x00\x00\x00\x00",
		strings.Repeat("\x91", 1100)+"\x01", "")
}

func FuzzCheckCbor(f *testing.F) {
	fuzzCheck(f, limitFormats[2],
		"\x82\x18\x24\xa1\x61a\xf6", "\x9f\x01\x9f\xff\xbf\x61a\x01\xff\xff", "\x81\xc1\x18\x3c", "\x81\xd8\x64\xa1\x61a\x01",
		"\x81\x7f\x61a\x60\xff", "\x81\xc2\x42\x01\x00", "\x81\xc4\x82\x01\x02", "\x9b\xff\xff\xff\xff\xff\xff\xff\xff\x01",
		"\x81\xc6\xc6\xf6", "\x81\xff", strings.Repeat("\x81", 1100)+"\x01", "")
}

// The checks do not allocate memory.
func TestValueCountAllocations(t *testing.T) {
	value := []any{36, map[string]any{"a": []any{1, "two", []any{3.0, nil}}, "text": strings.Repeat(`"\`, 100)}}
	for _, f := range limitFormats {
		data, err := f.serializer.SerializeDataItem(value)
		require.NoError(t, err)
		require.Zero(t, testing.AllocsPerRun(100, func() {
			if _, err := f.check(data, 1000); err != nil {
				t.Error(err)
			}
		}), f.name)
	}
}

// callWith returns a CALL with n empty lists as its arguments, and its number
// of values.
func callWith(n int) (*wamp.Call, int) {
	args := make(wamp.List, n)
	for i := range args {
		args[i] = []any{}
	}
	// The message, its type, the request, the options, the procedure and the
	// list of arguments.
	return &wamp.Call{Request: 1, Options: wamp.Dict{}, Procedure: "some.procedure", Arguments: args}, 6 + n
}

func TestDeserializeLimit(t *testing.T) {
	const maxValues = 1000
	for _, f := range limitFormats {
		t.Run(f.name, func(t *testing.T) {
			call, values := callWith(maxValues - 6)
			require.Equal(t, maxValues, values)
			data, err := f.serializer.Serialize(call)
			require.NoError(t, err)
			msg, err := f.serializer.DeserializeLimit(data, maxValues)
			require.NoError(t, err)
			require.Len(t, msg.(*wamp.Call).Arguments, len(call.Arguments))

			call, _ = callWith(maxValues - 5)
			data, err = f.serializer.Serialize(call)
			require.NoError(t, err)
			_, err = f.serializer.DeserializeLimit(data, maxValues)
			require.ErrorIs(t, err, ErrTooManyValues)
			for _, noLimit := range []int{0, -1} {
				_, err = f.serializer.DeserializeLimit(data, noLimit)
				require.NoError(t, err)
			}
			_, err = f.serializer.Deserialize(data)
			require.NoError(t, err)
		})
	}
}

// An array that says it has more values than there are is refused before the
// decoder makes room for them, also in a message with few bytes.
func TestDeserializeLimitMissingValues(t *testing.T) {
	data := bytes.Repeat([]byte{0xdd, 0x00, 0x00, 0xff, 0xff}, 1000)
	allocated := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for range b.N {
			if _, err := (&MessagePackSerializer{}).DeserializeLimit(data, 1<<20); err == nil {
				b.Fatal("no error")
			}
		}
	}).AllocedBytesPerOp()
	require.Less(t, allocated, int64(10000))
}

func benchmarkMessages() map[string]*wamp.Call {
	row := func(i int) any {
		return map[string]any{
			"tsp": "2026-12-29T12:00:00.000Z", "machine": fmt.Sprintf("machine-%d", i), "temperature": 21.5 + float64(i),
			"count": i, "ok": true, "error": nil,
		}
	}
	rows := func(n int) *wamp.Call {
		list := make([]any, n)
		for i := range list {
			list[i] = row(i)
		}
		return &wamp.Call{Request: 1, Options: wamp.Dict{}, Procedure: "some.procedure", Arguments: wamp.List{list}}
	}
	return map[string]*wamp.Call{
		"small":  rows(1),
		"medium": rows(100),
		"large":  rows(20000),
		"text":   {Request: 1, Options: wamp.Dict{}, Procedure: "some.procedure", Arguments: wamp.List{strings.Repeat("0123456789abcdef", 1<<16)}},
	}
}

func BenchmarkDeserializeLimit(b *testing.B) {
	messages := benchmarkMessages()
	for _, f := range limitFormats {
		for _, size := range []string{"small", "medium", "large", "text"} {
			data, err := f.serializer.Serialize(messages[size])
			require.NoError(b, err)
			values, err := f.check(data, 0)
			require.NoError(b, err)
			run := func(name string, op func() error) {
				b.Run(fmt.Sprintf("%s/%s/%s", f.name, size, name), func(b *testing.B) {
					b.SetBytes(int64(len(data)))
					b.ReportAllocs()
					for range b.N {
						if err := op(); err != nil {
							b.Fatal(err)
						}
					}
				})
			}
			run("off", func() error { _, err := f.serializer.Deserialize(data); return err })
			run("on", func() error { _, err := f.serializer.DeserializeLimit(data, values); return err })
			run("check", func() error { _, err := f.check(data, values); return err })
		}
	}
}
