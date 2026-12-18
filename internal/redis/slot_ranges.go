// SPDX-FileCopyrightText: 2026 INDUSTRIA DE DISEÑO TEXTIL, S.A. (INDITEX, S.A.)
//
// SPDX-License-Identifier: Apache-2.0

package redis

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
)

// SlotRange represents an inclusive Redis slot range.
type SlotRange struct {
	Start int
	End   int
}

// ParseSlotRanges parses a Redis slot specification into structured ranges.
func ParseSlotRanges(raw string) ([]SlotRange, error) {
	return parseSlotRanges(raw, false)
}

// ParseOwnedSlotRanges parses the slot field of a CLUSTER NODES entry, which Redis appends the importing
// and migrating markers ("[slot->-id]", "[slot-<-id]") to on the line of the node that holds an open slot.
// A slot that is open still belongs to the node that owns it until it is handed over, so the markers are
// skipped and the ranges that are listed are its ownership; anything else that does not parse is still an
// error, a marker does not hide it.
func ParseOwnedSlotRanges(raw string) ([]SlotRange, error) {
	return parseSlotRanges(raw, true)
}

func parseSlotRanges(raw string, skipMarkers bool) ([]SlotRange, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}

	tokens := strings.FieldsFunc(raw, func(r rune) bool {
		return unicode.IsSpace(r) || r == ','
	})
	ranges := make([]SlotRange, 0, len(tokens))
	for _, token := range tokens {
		if skipMarkers && strings.HasPrefix(token, "[") {
			continue
		}
		rng, err := parseSlotToken(token)
		if err != nil {
			return nil, err
		}
		ranges = append(ranges, rng)
	}

	return ranges, nil
}

func parseSlotToken(token string) (SlotRange, error) {
	const maxSlot = TotalClusterSlots - 1
	if token == "" {
		return SlotRange{}, fmt.Errorf("empty slot token")
	}
	if strings.Contains(token, "[") || strings.Contains(token, "]") {
		return SlotRange{}, fmt.Errorf("unsupported slot token %q", token)
	}

	if strings.Contains(token, "-") {
		parts := strings.Split(token, "-")
		if len(parts) != 2 {
			return SlotRange{}, fmt.Errorf("invalid slot range %q", token)
		}
		start, err := strconv.Atoi(parts[0])
		if err != nil {
			return SlotRange{}, fmt.Errorf("invalid slot range %q: %w", token, err)
		}
		end, err := strconv.Atoi(parts[1])
		if err != nil {
			return SlotRange{}, fmt.Errorf("invalid slot range %q: %w", token, err)
		}
		if start < 0 || end < start || end > maxSlot {
			return SlotRange{}, fmt.Errorf("invalid slot range %q", token)
		}
		return SlotRange{Start: start, End: end}, nil
	}

	slot, err := strconv.Atoi(token)
	if err != nil {
		return SlotRange{}, fmt.Errorf("invalid slot token %q: %w", token, err)
	}
	if slot < 0 || slot > maxSlot {
		return SlotRange{}, fmt.Errorf("invalid slot token %q", token)
	}
	return SlotRange{Start: slot, End: slot}, nil
}

// OwnedSlotRanges returns the ranges a CLUSTER NODES slot field lists as owned: the importing and
// migrating markers ("[slot->-id]", "[slot-<-id]") and anything that is not a slot are skipped.
func OwnedSlotRanges(raw string) []SlotRange {
	var ranges []SlotRange
	for _, token := range strings.Fields(raw) {
		if strings.HasPrefix(token, "[") {
			continue
		}
		if rng, err := parseSlotToken(token); err == nil {
			ranges = append(ranges, rng)
		}
	}
	return ranges
}

// CountSlots returns the total number of slots represented by the ranges.
func CountSlots(ranges []SlotRange) int {
	total := 0
	for _, rng := range ranges {
		total += rng.End - rng.Start + 1
	}
	return total
}

// FormatSlotRanges writes the ranges as CLUSTER NODES does, separated by commas ("0-99,200"). When there are more than
// limit ranges it writes the first limit and "and N more"; a limit of 0 or less writes them all.
func FormatSlotRanges(ranges []SlotRange, limit int) string {
	shown := ranges
	if limit > 0 && len(ranges) > limit {
		shown = ranges[:limit]
	}
	parts := make([]string, 0, len(shown))
	for _, rng := range shown {
		if rng.Start == rng.End {
			parts = append(parts, strconv.Itoa(rng.Start))
		} else {
			parts = append(parts, fmt.Sprintf("%d-%d", rng.Start, rng.End))
		}
	}
	out := strings.Join(parts, ",")
	if len(shown) < len(ranges) {
		out += fmt.Sprintf(" and %d more", len(ranges)-len(shown))
	}
	return out
}
