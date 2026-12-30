package storage

import (
	"bytes"
	"encoding/gob"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
)

func TestUUIDSnapshotCompatibility(t *testing.T) {
	// Native gob stream containing one interface value of type
	// github.com/google/uuid.UUID, written before the WASM adapter.
	wire, err := hex.DecodeString("2d10001b6769746875622e636f6d2f676f6f676c652f757569642e555549447f060101045555494401ff8000000015ff801200106ba7b8109dad11d180b400c04fd430c8")
	if err != nil {
		t.Fatal(err)
	}
	var value any
	if err := gob.NewDecoder(bytes.NewReader(wire)).Decode(&value); err != nil {
		t.Fatal(err)
	}
	const text = "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
	id, ok := value.(UUID)
	if !ok || id.String() != text {
		t.Fatalf("decoded %T %v", value, value)
	}
	for _, form := range []string{text, "{" + text + "}", "URN:UUID:" + text, strings.ReplaceAll(text, "-", "")} {
		got, err := ParseUUID(form)
		if err != nil || got != id {
			t.Errorf("ParseUUID(%q) = %v, %v", form, got, err)
		}
	}
	var fromJSON UUID
	data, err := json.Marshal(id)
	if err != nil || string(data) != "\""+text+"\"" {
		t.Fatalf("JSON: %s, %v", data, err)
	}
	if err := json.Unmarshal(data, &fromJSON); err != nil || fromJSON != id {
		t.Fatalf("UUID from JSON: %v, %v", fromJSON, err)
	}
	if err := fromJSON.UnmarshalBinary(data); err == nil || fromJSON != id {
		t.Fatal("invalid binary input accepted or changed the value")
	}
	var out bytes.Buffer
	if err := gob.NewEncoder(&out).Encode(&value); err != nil {
		t.Fatal(err)
	}
	// Global gob type IDs depend on test order. Compare the registered name
	// and binary payload rather than the dynamically assigned IDs.
	if !bytes.Contains(out.Bytes(), []byte("github.com/google/uuid.UUID")) || !bytes.HasSuffix(out.Bytes(), id[:]) {
		t.Fatalf("incompatible gob encoding: %x", out.Bytes())
	}
}
