package region

import (
	"testing"
)

func TestS161CheckSlotVerifiesFrozenImageAndDetectsMutation(t *testing.T) {
	dir := t.TempDir()
	layout := Layout{Slots: 2, SlotBytes: 4096}
	mapping, err := Create(dir, 1, layout)
	if err != nil {
		t.Fatal(err)
	}
	defer mapping.Close()
	batch := Batch{Channel: "temperature", Samples: []Sample{{TimeNS: 7, Reading: 1.5, Sensor: 9}}}
	page, err := mapping.Publish(0, 42, 1, 1000, batch)
	if err != nil {
		t.Fatal(err)
	}

	image := mapping.CopyBytes()
	if len(image) != layout.Bytes() {
		t.Fatalf("image bytes=%d want %d", len(image), layout.Bytes())
	}
	slot := image[page.Offset : page.Offset+int64(layout.SlotBytes)]
	check := CheckSlot(slot)
	if check.State != SlotPresent {
		t.Fatalf("healthy frozen slot state=%s error=%q", check.State, check.Error)
	}
	if check.Sequence != 1 || check.Header.Generation != 42 || check.Header.Channel != "temperature" || check.Header.Count != 1 {
		t.Fatalf("metadata wrong: %+v", check.Header)
	}
	if !check.ChecksumOK || check.ChecksumStored != check.ChecksumActual {
		t.Fatalf("checksum mismatch on frozen copy: stored=%d actual=%d", check.ChecksumStored, check.ChecksumActual)
	}

	// The second slot was never published: publication word is zero.
	empty := CheckSlot(image[layout.SlotBytes : 2*layout.SlotBytes])
	if empty.State != SlotEmpty {
		t.Fatalf("untouched slot state=%s want empty", empty.State)
	}

	// Mutating a payload byte in the frozen image must fail the checksum while
	// leaving the parsed metadata available.
	tampered := append([]byte(nil), slot...)
	tampered[HeaderBytes+len("temperature")] ^= 0xFF
	bad := CheckSlot(tampered)
	if bad.State != SlotInvalid || bad.ChecksumOK {
		t.Fatalf("tampered image must be invalid: %+v", bad)
	}
	if bad.Header.Sequence != 1 || bad.ChecksumStored == bad.ChecksumActual {
		t.Fatalf("tamper result should retain metadata and show sum divergence: %+v", bad)
	}

	// A zeroed image is an empty slot, not an error.
	zeroed := make([]byte, layout.SlotBytes)
	if got := CheckSlot(zeroed); got.State != SlotEmpty {
		t.Fatalf("zeroed slot state=%s", got.State)
	}
}
