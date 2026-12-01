package provider

import (
	"reflect"
	"testing"
)

func TestNormalizeAvailabilityGroups(t *testing.T) {
	groups := [][]string{
		{"srv-c", "srv-a"},
		{"srv-b"},
		{"srv-a", "srv-0"},
	}
	normalizeAvailabilityGroups(groups)

	want := [][]string{
		{"srv-0", "srv-a"},
		{"srv-a", "srv-c"},
		{"srv-b"},
	}
	if !reflect.DeepEqual(groups, want) {
		t.Fatalf("normalizeAvailabilityGroups() = %v, want %v", groups, want)
	}
}
