package serialize

import (
	"encoding/binary"
	"errors"
)

const (
	// maxCborTags is the largest number of tags that a value can have. Known
	// uses need two or three.
	maxCborTags = 16
	// maxCborDepth is how deep arrays and maps may be nested. It is the limit
	// of the decoder.
	maxCborDepth = 1024
)

var (
	errCborTags      = errors.New("cbor: too many nested tags")
	errCborDepth     = errors.New("cbor: nested too deep")
	errCborMalformed = errors.New("cbor: malformed data")
)

// CBOR major types and values of the additional information. See RFC 8949,
// section 3.
const (
	cborUint   = 0
	cborNegint = 1
	cborBytes  = 2
	cborText   = 3
	cborArray  = 4
	cborMap    = 5
	cborTag    = 6
	cborSimple = 7

	cborInfoNull       = 22
	cborInfoUndefined  = 23
	cborInfoUint8      = 24 // the argument is in the next byte
	cborInfoUint64     = 27 // the argument is in the next 8 bytes
	cborInfoIndefinite = 31
)

// cborHead is the start of a CBOR item.
type cborHead struct {
	major byte
	info  byte
	// arg is the value of an integer, the length of a string, array or map, or
	// the number of a tag.
	arg uint64
}

// indefinite reports whether the item is a string, array or map without a
// length.
func (h cborHead) indefinite() bool {
	return h.info == cborInfoIndefinite && h.major != cborSimple
}

// isBreak reports whether this is the end of an item without a length.
func (h cborHead) isBreak() bool {
	return h.info == cborInfoIndefinite && h.major == cborSimple
}

// isNull reports whether the item is null or undefined.
func (h cborHead) isNull() bool {
	return h.major == cborSimple && (h.info == cborInfoNull || h.info == cborInfoUndefined)
}

// cborContainer is an array or map whose items are being read.
type cborContainer struct {
	isMap      bool
	indefinite bool
	// items is the number of items still to come, or the number of items read
	// if the length is indefinite. Keys and values of a map count separately,
	// so in both cases the next item of a map is a key if the number is even.
	items uint64
}

// checkCbor checks that the first item in data can be passed to the decoder, and
// returns the number of values in it. It returns an error if a value in it has
// too many tags, if the data is not well-formed, or if there are more than
// maxValues values. If maxValues is <= 0 there is no limit.
//
// The check and the decoder must agree on where each item starts. The decoder
// does not look at the type of a map key, nor at the type of a value whose tag
// it knows, and so an item of another type there is an error as well.
func checkCbor(data []byte, maxValues int) (int, error) {
	var shallow [16]cborContainer // so that most messages need no allocation
	open := shallow[:0]
	var tags int
	var tag uint64 // the last one, if tags is not 0
	var values int

	for {
		head, rest, err := readCborHead(data)
		if err != nil {
			return 0, err
		}
		data = rest
		if !head.isBreak() {
			if values++; maxValues > 0 && values > maxValues {
				return 0, ErrTooManyValues
			}
		}

		if tags != 0 {
			if !validCborTagContent(tag, head) {
				return 0, errCborMalformed
			}
		} else if n := len(open); n != 0 && open[n-1].isMap && open[n-1].items%2 == 0 {
			if head.major != cborBytes && head.major != cborText && !head.isBreak() {
				return 0, errCborMalformed
			}
		}

		switch head.major {
		case cborTag:
			if tags++; tags > maxCborTags {
				return 0, errCborTags
			}
			tag = head.arg
			continue
		case cborBytes, cborText:
			if data, err = skipCborString(head, data); err != nil {
				return 0, err
			}
		case cborArray, cborMap:
			c := cborContainer{isMap: head.major == cborMap, indefinite: head.indefinite(), items: head.arg}
			// Each item takes at least one byte.
			if c.items > uint64(len(data)) {
				return 0, errCborMalformed
			}
			if c.isMap {
				c.items *= 2
			}
			if maxValues > 0 && c.items > uint64(maxValues-values) {
				return 0, ErrTooManyValues
			}
			if c.indefinite || c.items != 0 {
				if len(open) == maxCborDepth {
					return 0, errCborDepth
				}
				open = append(open, c)
				tags = 0
				continue
			}
		case cborSimple:
			if head.isBreak() {
				n := len(open)
				if n == 0 || !open[n-1].indefinite || tags != 0 || open[n-1].isMap && open[n-1].items%2 != 0 {
					return 0, errCborMalformed
				}
				open = open[:n-1]
			}
		}

		// An item is complete. If it was the last one of an array or map, then
		// that is complete too.
		tags = 0
		for {
			n := len(open)
			if n == 0 {
				return values, nil
			}
			c := &open[n-1]
			if c.indefinite {
				c.items++
				break
			}
			if c.items--; c.items != 0 {
				break
			}
			open = open[:n-1]
		}
	}
}

// readCborHead reads the head of the next item and returns the data after it.
func readCborHead(data []byte) (cborHead, []byte, error) {
	if len(data) == 0 {
		return cborHead{}, nil, errCborMalformed
	}
	info := data[0] & 0x1f
	head := cborHead{major: data[0] >> 5, info: info, arg: uint64(info)}
	data = data[1:]

	var size int
	switch {
	case info < cborInfoUint8:
		return head, data, nil
	case info <= cborInfoUint64:
		size = 1 << (info - cborInfoUint8)
	case info == cborInfoIndefinite && head.major >= cborBytes && head.major != cborTag:
		head.arg = 0
		return head, data, nil
	default:
		return cborHead{}, nil, errCborMalformed
	}
	if size > len(data) {
		return cborHead{}, nil, errCborMalformed
	}
	var buf [8]byte
	copy(buf[8-size:], data[:size])
	head.arg = binary.BigEndian.Uint64(buf[:])
	return head, data[size:], nil
}

// skipCborString returns the data after the string that starts with head.
func skipCborString(head cborHead, data []byte) ([]byte, error) {
	if !head.indefinite() {
		if head.arg > uint64(len(data)) {
			return nil, errCborMalformed
		}
		return data[head.arg:], nil
	}
	// The parts of the string are strings of the same type with a length.
	for {
		part, rest, err := readCborHead(data)
		if err != nil {
			return nil, err
		}
		if part.isBreak() {
			return rest, nil
		}
		if part.major != head.major || part.indefinite() || part.arg > uint64(len(rest)) {
			return nil, errCborMalformed
		}
		data = rest[part.arg:]
	}
}

// validCborTagContent reports whether an item of this type may follow a tag.
// Only the tags that the decoder knows require a type.
func validCborTagContent(tag uint64, head cborHead) bool {
	switch tag {
	case 0: // date and time as text
		return head.major == cborText || head.isNull()
	case 1: // date and time as number
		return head.major == cborUint || head.major == cborNegint || head.major == cborSimple
	case 2, 3: // big integer
		return head.major == cborBytes || head.isNull()
	case 4, 5: // decimal fraction, big float
		return head.major == cborArray
	}
	return true
}
