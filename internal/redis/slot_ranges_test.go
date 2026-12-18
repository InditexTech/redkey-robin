// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import "testing"

func TestParseSlotRanges_ParsesWhitespaceAndCommas(t *testing.T) {
	ranges, err := ParseSlotRanges("0-1,2-3 6")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ranges) != 3 {
		t.Fatalf("expected 3 ranges, got %d", len(ranges))
	}
	if ranges[0] != (SlotRange{Start: 0, End: 1}) {
		t.Fatalf("unexpected first range %#v", ranges[0])
	}
	if ranges[2] != (SlotRange{Start: 6, End: 6}) {
		t.Fatalf("unexpected last range %#v", ranges[2])
	}
	if CountSlots(ranges) != 5 {
		t.Fatalf("expected 5 slots, got %d", CountSlots(ranges))
	}
}

func TestParseSlotRanges_EmptyInput(t *testing.T) {
	ranges, err := ParseSlotRanges("")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(ranges) != 0 {
		t.Fatalf("expected no ranges, got %d", len(ranges))
	}
}

func TestParseSlotRanges_RejectsUnsupportedTokens(t *testing.T) {
	_, err := ParseSlotRanges("[1234->-node]")
	if err == nil {
		t.Fatal("expected parse error for unsupported slot token")
	}
}

// The line of a node that holds an open slot carries its markers; the slots it lists are still its own.
func TestParseOwnedSlotRanges(t *testing.T) {
	cases := []struct {
		name string
		raw  string
		want []SlotRange
	}{
		{"marker only", "[1234->-abc]", []SlotRange{}},
		{"importing marker only", "[100-<-abc]", []SlotRange{}},
		{"stable ranges with a marker", "0-5460 [100->-abc]", []SlotRange{{Start: 0, End: 5460}}},
		{"markers between ranges", "0-10 [5->-a] 20-30 [25-<-b] 40", []SlotRange{{0, 10}, {20, 30}, {40, 40}}},
		{"no markers is ParseSlotRanges", "0-1,2-3 6", []SlotRange{{0, 1}, {2, 3}, {6, 6}}},
		{"empty", "", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ParseOwnedSlotRanges(tc.raw)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if len(got) != len(tc.want) {
				t.Fatalf("got %v, want %v", got, tc.want)
			}
			for i := range got {
				if got[i] != tc.want[i] {
					t.Fatalf("got %v, want %v", got, tc.want)
				}
			}
		})
	}
}

// A marker does not hide what is not a slot.
func TestParseOwnedSlotRanges_StillRejectsMalformedTokens(t *testing.T) {
	for _, raw := range []string{"0-5460 [100->-abc] 20-x", "[100->-abc] 16384", "[1->-a] 10-5", "abc [1->-a]"} {
		if _, err := ParseOwnedSlotRanges(raw); err == nil {
			t.Errorf("ParseOwnedSlotRanges(%q) must fail: a marker does not hide a malformed token", raw)
		}
	}
}

func TestParseSlotRanges_AcceptsSlotBoundaries(t *testing.T) {
	ranges, err := ParseSlotRanges("0 16383 0-16383")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	want := []SlotRange{{Start: 0, End: 0}, {Start: 16383, End: 16383}, {Start: 0, End: 16383}}
	if len(ranges) != len(want) {
		t.Fatalf("expected %d ranges, got %d", len(want), len(ranges))
	}
	for i := range want {
		if ranges[i] != want[i] {
			t.Fatalf("range %d = %#v, want %#v", i, ranges[i], want[i])
		}
	}
}

func TestParseSlotRanges_RejectsInvalidSlots(t *testing.T) {
	for _, raw := range []string{
		"16384",
		"99999",
		"0-16384",
		"16384-16385",
		"0-9223372036854775807",
		"100-5",
		"-1",
		"0-5460 16384",
	} {
		if _, err := ParseSlotRanges(raw); err == nil {
			t.Fatalf("expected parse error for %q", raw)
		}
	}
}

func TestFormatSlotRanges(t *testing.T) {
	ranges := []SlotRange{{0, 99}, {200, 200}, {300, 310}, {400, 400}}
	cases := []struct {
		limit int
		want  string
	}{
		{0, "0-99,200,300-310,400"},
		{4, "0-99,200,300-310,400"},
		{2, "0-99,200 and 2 more"},
	}
	for _, tc := range cases {
		if got := FormatSlotRanges(ranges, tc.limit); got != tc.want {
			t.Fatalf("FormatSlotRanges(limit %d) = %q, want %q", tc.limit, got, tc.want)
		}
	}
	if got := FormatSlotRanges(nil, 5); got != "" {
		t.Fatalf("FormatSlotRanges(nil) = %q, want empty", got)
	}
}
