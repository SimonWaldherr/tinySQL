package importer

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
)

func TestRecordPathFirstRowBeforeEnd(t *testing.T) {
	// Reading the second record must not be required to return the first.
	rest := strings.NewReader(strings.Repeat(" ", 65536) + `{"id":2}],"meta":{"a":[1,2]}}`)
	input := io.MultiReader(strings.NewReader(`{"items":[{"id":9007199254740993},`), rest)
	next, err := streamJSONRecords(input, &ImportResult{}, 0, []string{"items"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := next(nil)
	if err != nil || first["id"] != json.Number("9007199254740993") || rest.Len() == 0 {
		t.Fatalf("first %v, unread %d: %v", first, rest.Len(), err)
	}
	second, err := next(first)
	if err != nil || second["id"] != json.Number("2") {
		t.Fatalf("second %v: %v", second, err)
	}
	if _, err := next(second); err != io.EOF {
		t.Fatalf("expected end, got %v", err)
	}
}

func TestRecordPathRejectsInvalidInput(t *testing.T) {
	for _, input := range []string{
		`{"Items":[]}`, `{"items":1}`, `{"items":[null]}`, `{"items":[{}],`,
		`{"items":{"x":`, `{"items":[{}],"items":[]}`, `{"items":[{}],"other":[1,`,
		`{"items":[{}]} {}`, `{"items":[{}],"other":`, `{"items":{"x":true},"a":}`,
	} {
		next, err := streamJSONRecords(strings.NewReader(input), &ImportResult{}, 0, []string{"items"})
		for err == nil {
			_, err = next(nil)
		}
		if err == io.EOF {
			t.Errorf("accepted %q", input)
		}
	}
	if _, err := recordPath("groups..items"); err == nil {
		t.Fatal("accepted empty component")
	}
}

func TestRecordPathSingleMapping(t *testing.T) {
	input := `{"items":{"id":12},"other":false}`
	for _, limit := range []int{len(input), len(input) - 1} {
		src := limitInput(t.Context(), strings.NewReader(input), &ImportOptions{MaxInputBytes: int64(limit)})
		next, err := streamJSONRecords(src, &ImportResult{}, 0, []string{"items"})
		if err != nil {
			t.Fatal(err)
		}
		row, err := next(nil)
		if limit == len(input) {
			if err != nil || row["id"] != json.Number("12") {
				t.Fatalf("got %v, %v", row, err)
			}
		} else if !errors.Is(err, ErrInputTooLarge) {
			t.Fatalf("expected size limit, got %v", err)
		}
	}
}
