package bson

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"strconv"
	"strings"
)

// Lookup decodes only the requested field or decimal array index. Scan to
// the end to validate the payload and match Container's last-key-wins rule.
func Lookup(v Value, key string) any {
	value, _ := LookupField(v, key)
	return value
}

// LookupField also reports whether the field exists, including BSON null.
func LookupField(v Value, key string) (any, bool) {
	if v.Type != 3 && v.Type != 4 {
		return nil, false
	}
	var result any
	found := false
	err := walk([]byte(v.Raw), v.Type == 4, 0, func(name []byte, t byte, p []byte) error {
		if string(name) == key {
			result = cell(t, p)
			found = true
		}
		return nil
	})
	if err != nil {
		return nil, false
	}
	return result, found
}

// Container exposes just one level to SQL JSON path traversal. Embedded
// BSON values remain typed, including when projected by JSON_EXTRACT.
func (v Value) Container() (any, error) {
	if v.Type != 3 && v.Type != 4 {
		return nil, errInvalid
	}
	obj := make(map[string]any)
	arr := make([]any, 0)
	err := walk([]byte(v.Raw), v.Type == 4, 0, func(k []byte, t byte, p []byte) error {
		if v.Type == 4 {
			arr = append(arr, cell(t, p))
		} else {
			obj[string(k)] = cell(t, p)
		}
		return nil
	})
	if v.Type == 4 {
		return arr, err
	}
	return obj, err
}

func (v Value) display() (any, error) {
	if v.Type == 3 || v.Type == 4 {
		return v.Container()
	}
	if err := v.Validate(); err != nil {
		return nil, err
	}
	p := []byte(v.Raw)
	switch v.Type {
	case 5:
		start := 5
		if p[4] == 2 {
			start += 4
		}
		return p[start:], nil
	case 7:
		return hex.EncodeToString(p), nil
	case 19:
		return decimalText(p), nil
	case 13, 14:
		return string(p[4 : len(p)-1]), nil
	case 6, 11, 12, 15, 17, 127, 255:
		return map[string]any{"$bsonType": v.Type, "payload": p}, nil
	default:
		return cell(v.Type, p), nil
	}
}

func (v Value) MarshalJSON() ([]byte, error) {
	x, err := v.display()
	if err != nil {
		return nil, err
	}
	return json.Marshal(x)
}

func (v Value) String() string {
	x, err := v.display()
	if err != nil {
		return "<invalid BSON>"
	}
	if s, ok := x.(string); ok {
		return s
	}
	if b, ok := x.([]byte); ok {
		return fmt.Sprintf("%v", b)
	}
	p, err := json.Marshal(x)
	if err != nil {
		return "<non-JSON BSON>"
	}
	return string(p)
}

// decimalText formats BID decimal128 for display only. The original 128
// bits (including NaN payloads, signed zero and scale) remain in Value.Raw.
func decimalText(p []byte) string {
	high := le.Uint64(p[8:])
	sign := ""
	if high>>63 != 0 {
		sign = "-"
	}
	switch high >> 58 & 31 {
	case 30:
		return sign + "Infinity"
	case 31:
		return "NaN"
	}
	exp := int(high>>49&0x3fff) - 6176
	var coeff big.Int
	if high>>61&3 == 3 {
		exp = int(high>>47&0x3fff) - 6176
	} else {
		coeff.SetUint64(high & ((1 << 49) - 1))
		coeff.Lsh(&coeff, 64)
		coeff.Add(&coeff, new(big.Int).SetUint64(le.Uint64(p)))
	}
	digits := coeff.String()
	if len(digits) > 34 {
		digits = "0"
	}
	point := len(digits) + exp
	if exp > 0 || point <= -6 {
		mantissa := digits[:1]
		if len(digits) > 1 {
			mantissa += "." + digits[1:]
		}
		if point > 0 {
			mantissa += "E+"
		} else {
			mantissa += "E"
		}
		return sign + mantissa + strconv.Itoa(point-1)
	}
	if exp == 0 {
		return sign + digits
	}
	if point <= 0 {
		return sign + "0." + strings.Repeat("0", -point) + digits
	}
	return sign + digits[:point] + "." + digits[point:]
}

// SQLValue supplies the corresponding SQL scalar for comparisons. A direct
// column projection retains the original Value instead.
func (v Value) SQLValue() any {
	if data, _, ok := v.Binary(); ok {
		return data
	}
	return v.String()
}
