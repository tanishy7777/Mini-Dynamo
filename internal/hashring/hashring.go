package hashring

import (
	"crypto/sha1"
	"encoding/binary"
	"sort"

	"minidynamo/internal/cluster"
)

type Ring struct {
	vnodes []virtualNode
	nodes  map[string]cluster.Node
}

type virtualNode struct {
	hash uint64
	node cluster.Node
}

func New(nodes []cluster.Node, vnodesPerNode int) Ring {
	r := Ring{nodes: map[string]cluster.Node{}}
	for _, n := range nodes {
		r.nodes[n.ID] = n
		for i := 0; i < vnodesPerNode; i++ {
			r.vnodes = append(r.vnodes, virtualNode{hash: hashKey(n.ID + "#" + string(rune(i))), node: n})
		}
	}
	sort.Slice(r.vnodes, func(i, j int) bool { return r.vnodes[i].hash < r.vnodes[j].hash })
	return r
}

func (r Ring) PreferenceList(key string, n int) []cluster.Node {
	if len(r.vnodes) == 0 || n <= 0 {
		return nil
	}
	if n > len(r.nodes) {
		n = len(r.nodes)
	}
	startHash := hashKey(key)
	idx := sort.Search(len(r.vnodes), func(i int) bool { return r.vnodes[i].hash >= startHash })
	out := make([]cluster.Node, 0, n)
	seen := map[string]bool{}
	for i := 0; len(out) < n && i < len(r.vnodes)*2; i++ {
		vn := r.vnodes[(idx+i)%len(r.vnodes)]
		if seen[vn.node.ID] {
			continue
		}
		seen[vn.node.ID] = true
		out = append(out, vn.node)
	}
	return out
}

func hashKey(s string) uint64 {
	sum := sha1.Sum([]byte(s))
	return binary.BigEndian.Uint64(sum[:8])
}
