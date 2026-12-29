package serialize

import (
	"encoding/binary"
	"errors"
)

var errMsgpackMalformed = errors.New("msgpack: malformed data")

// checkMsgpack returns the number of values in the first item in data, or
// ErrTooManyValues if it is more than maxValues. It returns an error as well if
// the item is not complete. If maxValues is <= 0 there is no limit.
func checkMsgpack(data []byte, maxValues int) (int, error) {
	values := 0
	// open is the number of values still to come. It is never more than there
	// are bytes left, because each value takes at least one.
	for open := 1; open != 0; {
		if len(data) == 0 {
			return 0, errMsgpackMalformed
		}
		b := data[0]
		data = data[1:]
		values++
		open--

		// The length of what belongs to this value, or the number of values in
		// it. The size of the number that says so, if it is not in b.
		var skip, items, size uint64
		var isArray, isMap bool
		switch {
		case b <= 0x7f || b >= 0xe0: // small integer
			continue
		case b <= 0x8f:
			items, isMap = uint64(b&0x0f), true
		case b <= 0x9f:
			items, isArray = uint64(b&0x0f), true
		case b <= 0xbf: // short string
			skip = uint64(b & 0x1f)
		case b == 0xc0 || b == 0xc2 || b == 0xc3: // nil, false, true
			continue
		case b >= 0xc4 && b <= 0xc6: // bytes
			size = 1 << (b - 0xc4)
		case b >= 0xc7 && b <= 0xc9: // extension, with a byte for its type
			size, skip = 1<<(b-0xc7), 1
		case b == 0xca: // float32
			skip = 4
		case b == 0xcb: // float64
			skip = 8
		case b >= 0xcc && b <= 0xcf: // unsigned integer
			skip = 1 << (b - 0xcc)
		case b >= 0xd0 && b <= 0xd3: // integer
			skip = 1 << (b - 0xd0)
		case b >= 0xd4 && b <= 0xd8: // extension of a fixed length
			skip = 1 + 1<<(b-0xd4)
		case b >= 0xd9 && b <= 0xdb: // string
			size = 1 << (b - 0xd9)
		case b == 0xdc || b == 0xdd:
			size, isArray = 2<<(b-0xdc), true
		case b == 0xde || b == 0xdf:
			size, isMap = 2<<(b-0xde), true
		default: // 0xc1 is not used
			return 0, errMsgpackMalformed
		}

		if size != 0 {
			if size > uint64(len(data)) {
				return 0, errMsgpackMalformed
			}
			var n uint64
			switch size {
			case 1:
				n = uint64(data[0])
			case 2:
				n = uint64(binary.BigEndian.Uint16(data))
			case 4:
				n = uint64(binary.BigEndian.Uint32(data))
			}
			data = data[size:]
			if isArray || isMap {
				items = n
			} else {
				skip += n
			}
		}
		if skip > uint64(len(data)) {
			return 0, errMsgpackMalformed
		}
		data = data[skip:]
		if isMap {
			items *= 2
		}
		if items != 0 {
			if items > uint64(len(data)-min(open, len(data))) {
				return 0, errMsgpackMalformed
			}
			open += int(items) //nolint:gosec // not more than len(data)
		}
		if maxValues > 0 && values+open > maxValues {
			return 0, ErrTooManyValues
		}
	}
	return values, nil
}
