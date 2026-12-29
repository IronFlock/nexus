package serialize

import (
	"bytes"
	"errors"
)

// maxJSONDepth is how deep arrays and maps may be nested. It is the limit of
// the decoder.
const maxJSONDepth = 1024

var (
	errJSONDepth     = errors.New("json: nested too deep")
	errJSONMalformed = errors.New("json: malformed data")
)

// checkJSON returns the number of values in the first item in data, or
// ErrTooManyValues if it is more than maxValues. It returns an error as well if
// the item is not complete or has no JSON structure. If maxValues is <= 0 there
// is no limit.
//
// The check and the decoder must agree on where each value starts. It leaves to
// the decoder what makes no difference to that: what is in a number, and names
// and numbers used as a key.
func checkJSON(data []byte, maxValues int) (int, error) {
	var isMap [maxJSONDepth / 64]uint64 // a bit for each open array or map
	depth, pos, values := 0, 0, 0
	inMap, isKey := false, false

	for {
		// The start of a value.
		pos = skipJSONSpace(data, pos)
		if pos >= len(data) {
			return 0, errJSONMalformed
		}
		if values++; maxValues > 0 && values > maxValues {
			return 0, ErrTooManyValues
		}
		c := data[pos]
		pos++
		switch c {
		case '"':
			if pos = skipJSONString(data, pos); pos < 0 {
				return 0, errJSONMalformed
			}
		case '[', '{':
			if isKey {
				return 0, errJSONMalformed
			}
			if depth++; depth >= maxJSONDepth {
				return 0, errJSONDepth
			}
			inMap = c == '{'
			if inMap {
				isMap[depth/64] |= 1 << (depth % 64)
			} else {
				isMap[depth/64] &^= 1 << (depth % 64)
			}
			pos = skipJSONSpace(data, pos)
			if pos >= len(data) {
				return 0, errJSONMalformed
			}
			if data[pos] != ']' && data[pos] != '}' {
				isKey = inMap
				continue
			}
			// Empty. The end is read below.
		case 't', 'n', 'f':
			name := "rue"
			switch c {
			case 'n':
				name = "ull"
			case 'f':
				name = "alse"
			}
			if !bytes.HasPrefix(data[pos:], []byte(name)) {
				return 0, errJSONMalformed
			}
			pos += len(name)
		default:
			if !isJSONNumberChar(c) {
				return 0, errJSONMalformed
			}
			for pos < len(data) && isJSONNumberChar(data[pos]) {
				pos++
			}
		}

		// What follows a value: another one, or the end of the array or map.
		// That is the end of a value too.
		for more := false; !more; {
			if depth == 0 {
				return values, nil
			}
			pos = skipJSONSpace(data, pos)
			if pos >= len(data) {
				return 0, errJSONMalformed
			}
			c = data[pos]
			pos++
			switch {
			case isKey:
				if c != ':' {
					return 0, errJSONMalformed
				}
				isKey, more = false, true
			case c == ',':
				isKey, more = inMap, true
			case inMap && c == '}' || !inMap && c == ']':
				depth--
				inMap = isMap[depth/64]&(1<<(depth%64)) != 0
			default:
				return 0, errJSONMalformed
			}
		}
	}
}

// skipJSONSpace returns the position of the next byte from pos that is not
// space. Like the decoder, it takes every control character for space.
func skipJSONSpace(data []byte, pos int) int {
	for pos < len(data) && data[pos] <= ' ' {
		pos++
	}
	return pos
}

// isJSONNumberChar reports whether c can be in a number. The decoder reads all
// of them that follow each other as one number.
func isJSONNumberChar(c byte) bool {
	return c >= '0' && c <= '9' || c == '.' || c == '-' || c == '+' || c == 'e' || c == 'E'
}

// skipJSONString returns the position after the end of a string, or -1 if it has
// no end. pos is the position after its start.
func skipJSONString(data []byte, pos int) int {
	// Most strings are short.
	for short := min(len(data), pos+32); pos < short; pos++ {
		if data[pos] == '"' {
			return pos + 1
		}
		if data[pos] == '\\' {
			break
		}
	}
	end := -1 // the next quote from pos
	for {
		if end < pos {
			if pos > len(data) {
				return -1
			}
			if end = bytes.IndexByte(data[pos:], '"'); end < 0 {
				return -1
			}
			end += pos
		}
		esc := bytes.IndexByte(data[pos:end], '\\')
		if esc < 0 {
			return end + 1
		}
		pos += esc + 2
		if pos > len(data) {
			return -1
		}
		if data[pos-1] == 'u' {
			// The decoder takes the next 4 bytes for a code, whatever they are.
			// If it is one half of a pair, it takes 6 more for the other half.
			if len(data)-pos < 4 {
				return -1
			}
			if isJSONSurrogate(data[pos : pos+4]) {
				pos += 6
			}
			pos += 4
		}
	}
}

// isJSONSurrogate reports whether code, the 4 digits of a \u escape, is from
// D800 to DFFF.
func isJSONSurrogate(code []byte) bool {
	if code[0] != 'd' && code[0] != 'D' || code[1] < '8' {
		return false
	}
	for _, c := range code {
		if (c < '0' || c > '9') && (c < 'a' || c > 'f') && (c < 'A' || c > 'F') {
			return false
		}
	}
	return true
}
