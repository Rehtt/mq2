package cluster

import (
	"fmt"
	"math"
	"testing"
)

func TestHashRingBasic(t *testing.T) {
	ring := NewHashRing(4, 128)

	if ring.ShardCount() != 4 {
		t.Fatalf("expected 4 shards, got %d", ring.ShardCount())
	}

	shard := ring.GetShard("orders")
	if shard < 0 || shard >= 4 {
		t.Fatalf("shard %d out of range", shard)
	}

	// 同一个 key 每次映射到同一个 shard
	for i := 0; i < 100; i++ {
		if ring.GetShard("orders") != shard {
			t.Fatal("inconsistent mapping")
		}
	}
}

func TestHashRingDistribution(t *testing.T) {
	shardCount := 8
	ring := NewHashRing(shardCount, 256)

	counts := make(map[int]int)
	n := 10000
	for i := 0; i < n; i++ {
		key := fmt.Sprintf("topic-%d", i)
		counts[ring.GetShard(key)]++
	}

	if len(counts) != shardCount {
		t.Fatalf("expected all %d shards used, got %d", shardCount, len(counts))
	}

	expected := float64(n) / float64(shardCount)
	for s, c := range counts {
		ratio := float64(c) / expected
		if math.Abs(ratio-1.0) > 0.50 {
			t.Errorf("shard %d: count=%d, expected ~%.0f, ratio=%.2f", s, c, expected, ratio)
		}
	}
}

func TestHashRingDifferentTopics(t *testing.T) {
	ring := NewHashRing(16, 128)

	seen := make(map[int]bool)
	for i := 0; i < 200; i++ {
		seen[ring.GetShard(fmt.Sprintf("topic-%d", i))] = true
	}

	if len(seen) < 10 {
		t.Errorf("200 topics should spread across many shards, only got %d", len(seen))
	}
}

func TestHashRingSingleShard(t *testing.T) {
	ring := NewHashRing(1, 64)
	for i := 0; i < 100; i++ {
		if ring.GetShard(fmt.Sprintf("key-%d", i)) != 0 {
			t.Fatal("single shard should always return 0")
		}
	}
}
