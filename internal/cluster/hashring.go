package cluster

import (
	"fmt"
	"hash/crc32"
	"sort"
)

type ringNode struct {
	hash    uint32
	shardID int
}

type HashRing struct {
	shardCount int
	vnodes     int
	ring       []ringNode
}

func NewHashRing(shardCount, vnodesPerShard int) *HashRing {
	if shardCount <= 0 {
		shardCount = 1
	}
	if vnodesPerShard <= 0 {
		vnodesPerShard = 128
	}

	r := &HashRing{
		shardCount: shardCount,
		vnodes:     vnodesPerShard,
		ring:       make([]ringNode, 0, shardCount*vnodesPerShard),
	}

	for s := 0; s < shardCount; s++ {
		for v := 0; v < vnodesPerShard; v++ {
			key := fmt.Sprintf("shard-%d-vnode-%d", s, v)
			h := crc32.ChecksumIEEE([]byte(key))
			r.ring = append(r.ring, ringNode{hash: h, shardID: s})
		}
	}

	sort.Slice(r.ring, func(i, j int) bool {
		return r.ring[i].hash < r.ring[j].hash
	})

	return r
}

// GetShard 返回给定 key（通常是 topic 名或 subscription 名）所属的 shard ID。
func (r *HashRing) GetShard(key string) int {
	if len(r.ring) == 0 {
		return 0
	}
	h := crc32.ChecksumIEEE([]byte(key))
	idx := sort.Search(len(r.ring), func(i int) bool {
		return r.ring[i].hash >= h
	})
	if idx == len(r.ring) {
		idx = 0
	}
	return r.ring[idx].shardID
}

func (r *HashRing) ShardCount() int {
	return r.shardCount
}
