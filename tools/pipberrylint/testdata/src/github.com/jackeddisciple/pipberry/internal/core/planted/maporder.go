package planted

import (
	"maps"
	"slices"
	"sort"
)

type table map[string]int

func mapOrder(m map[string]int, t table) []string {
	var out []string
	for k := range m { // want `map order changes from run to run`
		out = append(out, k)
	}
	for k, v := range t { // want `map order changes from run to run`
		if v > 0 {
			out = append(out, k)
		}
	}
	var keys []string
	for k := range m { // want `map order changes from run to run`
		keys = append(keys, k)
	}
	slices.Sort(out)
	//pipberry:orderless
	for range m { // want `//pipberry:orderless needs a reason after it`
	}
	for k := range maps.Keys(m) { // want `maps.Keys yields in map order`
		out = append(out, k)
	}
	_ = slices.Collect(maps.Values(m)) // want `maps.Values yields in map order`
	for k, v := range maps.All(m) {    // want `maps.All yields in map order`
		_, _ = k, v
	}
	return append(out, keys...)
}

func orderFree(m map[string]int) ([]string, []int, int) {
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	var vals []int
	for _, v := range m {
		vals = append(vals, v)
	}
	sort.Ints(vals)
	total := 0
	//pipberry:orderless sums counts
	for _, v := range m {
		total += v
	}
	for k := range m { //pipberry:orderless clears the map
		m[k] = 0
	}
	for k := range m {
		delete(m, k)
	}
	sorted := slices.Sorted(maps.Keys(m))
	return append(sorted, keys...), vals, total
}
