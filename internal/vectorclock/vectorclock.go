package vectorclock

import (
	"encoding/json"
	"sort"
)

type Clock map[string]uint64

type Relation int

const (
	Equal Relation = iota
	Before
	After
	Concurrent
)

func New() Clock {
	return Clock{}
}

func (c Clock) Clone() Clock {
	out := make(Clock, len(c))
	for k, v := range c {
		out[k] = v
	}
	return out
}

func (c Clock) Increment(nodeID string) Clock {
	out := c.Clone()
	out[nodeID]++
	return out
}

func Merge(clocks ...Clock) Clock {
	out := Clock{}
	for _, c := range clocks {
		for node, counter := range c {
			if counter > out[node] {
				out[node] = counter
			}
		}
	}
	return out
}

func Compare(a, b Clock) Relation {
	aGreater := false
	bGreater := false
	keys := map[string]struct{}{}
	for k := range a {
		keys[k] = struct{}{}
	}
	for k := range b {
		keys[k] = struct{}{}
	}
	for k := range keys {
		av := a[k]
		bv := b[k]
		if av > bv {
			aGreater = true
		}
		if bv > av {
			bGreater = true
		}
	}
	switch {
	case !aGreater && !bGreater:
		return Equal
	case aGreater && !bGreater:
		return After
	case !aGreater && bGreater:
		return Before
	default:
		return Concurrent
	}
}

func Canonical(c Clock) string {
	keys := make([]string, 0, len(c))
	for k := range c {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	ordered := make([]struct {
		Node  string `json:"node"`
		Count uint64 `json:"count"`
	}, 0, len(keys))
	for _, k := range keys {
		ordered = append(ordered, struct {
			Node  string `json:"node"`
			Count uint64 `json:"count"`
		}{Node: k, Count: c[k]})
	}
	b, _ := json.Marshal(ordered)
	return string(b)
}
