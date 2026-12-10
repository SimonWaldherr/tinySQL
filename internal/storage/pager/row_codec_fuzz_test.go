package pager

import "testing"

func FuzzUnmarshalRow(f *testing.F) {
	f.Add(MarshalRow([]any{[]byte{0x1f, 0x8b, 0x08}, "tile", nil}, nil))
	f.Add(marshalRow([]any{int64(-900), []byte("tile")}, nil, true))
	f.Add([]byte{2, 0, tagCompactInt, 0x80})
	f.Add([]byte{0, 0})
	f.Add([]byte{1, 0, tagLongBytes, 0xff, 0xff, 0xff, 0xff})
	f.Fuzz(func(t *testing.T, data []byte) {
		_, _ = UnmarshalRow(data)
		_, _ = UnmarshalRowColumn(data, 0)
		_, _ = unmarshalRowBytesColumn(data, 1, false)
		var integer [1]int64
		_, _ = DecodeIntegerPrefixPayload(data, integer[:], false)
	})
}
