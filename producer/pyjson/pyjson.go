// Package pyjson writes JSON byte-for-byte the way Python's
// json.dumps(obj, separators=(",", ":")) does.
//
// The Python producer this service replaced wrote that format, bronze has
// months of it, and the parity tests hold the Go producer to the same
// bytes. encoding/json differs in four ways that matter here:
//
//   - floats: Python spells 180.0 as "180.0" and 1e-05 as "1e-05"; Go
//     writes "180" and "0.00001".
//   - strings: Python escapes every non-ASCII character as \uXXXX
//     (ensure_ascii); Go writes UTF-8 and escapes <, > and & instead.
//   - key order: Python keeps insertion order; Go sorts map keys.
//   - NaN and infinities: Python writes NaN and Infinity; Go refuses.
//
// So objects here are ordered slices, and the scalar spellings are
// Python's.
package pyjson

import (
	"math"
	"strconv"
)

// KV is one member of an Object. An alias of a plain struct rather than a
// named type, so callers can write {"key", value} pairs positionally --
// the field lists in package gtfsrt read like the Python dicts they mirror.
type KV = struct {
	K string
	V any
}

// Object is a JSON object that keeps the order its members were added in.
type Object []KV

// Marshal renders v. Supported: nil, bool, string, the integer types,
// float64, Object, []Object and []any. A float32 must be widened with
// float64() first, exactly as Python widens a protobuf float.
func Marshal(v any) []byte { return Append(nil, v) }

// Append renders v onto b.
func Append(b []byte, v any) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, "null"...)
	case bool:
		if x {
			return append(b, "true"...)
		}
		return append(b, "false"...)
	case string:
		return appendString(b, x)
	case int:
		return strconv.AppendInt(b, int64(x), 10)
	case int32:
		return strconv.AppendInt(b, int64(x), 10)
	case int64:
		return strconv.AppendInt(b, x, 10)
	case uint32:
		return strconv.AppendUint(b, uint64(x), 10)
	case uint64:
		return strconv.AppendUint(b, x, 10)
	case float64:
		return AppendFloat(b, x)
	case Object:
		b = append(b, '{')
		for i, kv := range x {
			if i > 0 {
				b = append(b, ',')
			}
			b = appendString(b, kv.K)
			b = append(b, ':')
			b = Append(b, kv.V)
		}
		return append(b, '}')
	case []Object:
		b = append(b, '[')
		for i, o := range x {
			if i > 0 {
				b = append(b, ',')
			}
			b = Append(b, o)
		}
		return append(b, ']')
	case []any:
		b = append(b, '[')
		for i, e := range x {
			if i > 0 {
				b = append(b, ',')
			}
			b = Append(b, e)
		}
		return append(b, ']')
	}
	panic("pyjson: unsupported type")
}

// AppendFloat writes f as Python's repr(float) does: the shortest digits
// that round-trip, in positional notation when the decimal exponent is in
// [-4, 16) and always with a fractional part, otherwise in exponent
// notation with a sign and at least two exponent digits.
func AppendFloat(b []byte, f float64) []byte {
	switch {
	case math.IsNaN(f):
		return append(b, "NaN"...)
	case math.IsInf(f, 1):
		return append(b, "Infinity"...)
	case math.IsInf(f, -1):
		return append(b, "-Infinity"...)
	case f == 0:
		if math.Signbit(f) {
			return append(b, "-0.0"...)
		}
		return append(b, "0.0"...)
	}

	// strconv gives the shortest round-trip digits; only the layout differs.
	s := strconv.FormatFloat(f, 'e', -1, 64) // e.g. "-4.235123825073242e+01"
	if s[0] == '-' {
		b = append(b, '-')
		s = s[1:]
	}
	mant, exp := s, 0
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' {
			mant = s[:i]
			exp, _ = strconv.Atoi(s[i+1:])
			break
		}
	}
	digits := make([]byte, 0, len(mant))
	for i := 0; i < len(mant); i++ {
		if mant[i] != '.' {
			digits = append(digits, mant[i])
		}
	}

	if exp >= -4 && exp < 16 {
		if exp < 0 {
			b = append(b, '0', '.')
			for i := 0; i < -exp-1; i++ {
				b = append(b, '0')
			}
			return append(b, digits...)
		}
		intLen := exp + 1
		if len(digits) <= intLen {
			b = append(b, digits...)
			for i := len(digits); i < intLen; i++ {
				b = append(b, '0')
			}
			return append(b, '.', '0')
		}
		b = append(b, digits[:intLen]...)
		b = append(b, '.')
		return append(b, digits[intLen:]...)
	}

	b = append(b, digits[0])
	if len(digits) > 1 {
		b = append(b, '.')
		b = append(b, digits[1:]...)
	}
	b = append(b, 'e')
	if exp < 0 {
		b = append(b, '-')
		exp = -exp
	} else {
		b = append(b, '+')
	}
	if exp < 10 {
		b = append(b, '0')
	}
	return strconv.AppendInt(b, int64(exp), 10)
}

const hex = "0123456789abcdef"

// appendString escapes like json.dumps with ensure_ascii=True: printable
// ASCII is literal, the usual short escapes are used, and everything else
// becomes \uXXXX, astral characters as a UTF-16 surrogate pair.
func appendString(b []byte, s string) []byte {
	b = append(b, '"')
	for _, r := range s {
		switch r {
		case '"':
			b = append(b, '\\', '"')
		case '\\':
			b = append(b, '\\', '\\')
		case '\n':
			b = append(b, '\\', 'n')
		case '\r':
			b = append(b, '\\', 'r')
		case '\t':
			b = append(b, '\\', 't')
		case '\b':
			b = append(b, '\\', 'b')
		case '\f':
			b = append(b, '\\', 'f')
		default:
			switch {
			case r >= 0x20 && r <= 0x7e:
				b = append(b, byte(r))
			case r < 0x10000:
				b = appendU(b, r)
			default:
				r -= 0x10000
				b = appendU(b, 0xd800+(r>>10))
				b = appendU(b, 0xdc00+(r&0x3ff))
			}
		}
	}
	return append(b, '"')
}

func appendU(b []byte, r rune) []byte {
	return append(b, '\\', 'u', hex[r>>12&0xf], hex[r>>8&0xf], hex[r>>4&0xf], hex[r&0xf])
}
