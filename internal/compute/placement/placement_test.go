package placement

import (
	"slices"
	"testing"
)

func TestDistinctHostPlacementAndFragmentation(t *testing.T) {
	for _, tc := range []struct {
		bins   []int64
		groups []Group
		want   []int64
		ok     bool
	}{
		{[]int64{4}, []Group{{4, 2, 1}}, nil, false},
		{[]int64{2, 2}, []Group{{4, 2, 1}}, []int64{0, 0}, true},
		{[]int64{2, 2}, []Group{{4, 1, 1}}, nil, false},
		{[]int64{4, 4, 4}, []Group{{4, 2, 1}, {3, 1, 1}}, []int64{1, 2, 2}, true},
		{[]int64{4, 2, 2}, []Group{{3, 2, 1}}, nil, false},
		{[]int64{4, 2, 2}, []Group{{2, 1, 2}}, []int64{0, 0, 4}, true},
	} {
		got, ok := Pack(tc.bins, tc.groups)
		if ok != tc.ok || !slices.Equal(got, tc.want) {
			t.Fatal(tc, got, ok)
		}
	}
}
