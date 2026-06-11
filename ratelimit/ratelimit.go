package ratelimit

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"
)

type shard struct {
	mu   sync.RWMutex
	data map[string]time.Time
}

type DedupCache struct {
	shards    []*shard
	shardMask uint32
	window    time.Duration
}

func NewDedupCache(shardCount int, window time.Duration) *DedupCache {
	if shardCount <= 0 {
		shardCount = 32
	}
	shards := make([]*shard, shardCount)
	for i := 0; i < shardCount; i++ {
		shards[i] = &shard{data: make(map[string]time.Time)}
	}
	return &DedupCache{
		shards:    shards,
		shardMask: uint32(shardCount - 1),
		window:    window,
	}
}

func (c *DedupCache) getShard(key string) *shard {
	h := fnv32(key)
	return c.shards[h&c.shardMask]
}

func fnv32(key string) uint32 {
	hash := uint32(2166136261)
	for i := 0; i < len(key); i++ {
		hash *= uint32(16777619)
		hash ^= uint32(key[i])
	}
	return hash
}

func (c *DedupCache) CheckAndSet(userId, templateId, content string) (bool, error) {
	contentHash := sha256Hash(content)
	key := fmt.Sprintf("%s:%s:%s", userId, templateId, contentHash)
	shard := c.getShard(key)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	if expireAt, ok := shard.data[key]; ok && time.Now().Before(expireAt) {
		return false, nil
	}

	shard.data[key] = time.Now().Add(c.window)
	return true, nil
}

func (c *DedupCache) IsDuplicate(userId, templateId, content string) bool {
	contentHash := sha256Hash(content)
	key := fmt.Sprintf("%s:%s:%s", userId, templateId, contentHash)
	shard := c.getShard(key)

	shard.mu.RLock()
	defer shard.mu.RUnlock()

	if expireAt, ok := shard.data[key]; ok && time.Now().Before(expireAt) {
		return true
	}
	return false
}

func (c *DedupCache) Cleanup() int {
	now := time.Now()
	total := 0
	for _, s := range c.shards {
		s.mu.Lock()
		for k, v := range s.data {
			if now.After(v) {
				delete(s.data, k)
				total++
			}
		}
		s.mu.Unlock()
	}
	return total
}

func sha256Hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

type HourlyCounter struct {
	shards     []*hourlyShard
	shardMask  uint32
	limit      int
}

type hourlyShard struct {
	mu       sync.RWMutex
	counters map[string]*ringBuffer
}

type ringBuffer struct {
	slots    [60]int
	curMin   int
	lastTime time.Time
}

func NewHourlyCounter(shardCount int, limit int) *HourlyCounter {
	if shardCount <= 0 {
		shardCount = 32
	}
	shards := make([]*hourlyShard, shardCount)
	for i := 0; i < shardCount; i++ {
		shards[i] = &hourlyShard{counters: make(map[string]*ringBuffer)}
	}
	return &HourlyCounter{
		shards:    shards,
		shardMask: uint32(shardCount - 1),
		limit:     limit,
	}
}

func (h *HourlyCounter) getShard(key string) *hourlyShard {
	hash := fnv32(key)
	return h.shards[hash&h.shardMask]
}

func (h *HourlyCounter) CheckAndIncrement(userId string) bool {
	shard := h.getShard(userId)

	shard.mu.Lock()
	defer shard.mu.Unlock()

	rb, ok := shard.counters[userId]
	if !ok {
		rb = &ringBuffer{lastTime: time.Now()}
		shard.counters[userId] = rb
	}

	now := time.Now()
	h.advanceBuffer(rb, now)

	total := h.sumSlots(rb)
	if total >= h.limit {
		return false
	}

	rb.slots[rb.curMin]++
	return true
}

func (h *HourlyCounter) GetCount(userId string) int {
	shard := h.getShard(userId)

	shard.mu.RLock()
	defer shard.mu.RUnlock()

	rb, ok := shard.counters[userId]
	if !ok {
		return 0
	}

	now := time.Now()
	h.advanceBufferNoLock(rb, now)
	return h.sumSlots(rb)
}

func (h *HourlyCounter) advanceBuffer(rb *ringBuffer, now time.Time) {
	elapsed := int(now.Sub(rb.lastTime).Minutes())
	if elapsed <= 0 {
		return
	}

	if elapsed >= 60 {
		for i := 0; i < 60; i++ {
			rb.slots[i] = 0
		}
		rb.curMin = now.Minute()
		rb.lastTime = now
		return
	}

	for i := 1; i <= elapsed; i++ {
		idx := (rb.curMin + i) % 60
		rb.slots[idx] = 0
	}
	rb.curMin = (rb.curMin + elapsed) % 60
	rb.lastTime = now
}

func (h *HourlyCounter) advanceBufferNoLock(rb *ringBuffer, now time.Time) {
	elapsed := int(now.Sub(rb.lastTime).Minutes())
	if elapsed <= 0 {
		return
	}
	if elapsed >= 60 {
		for i := 0; i < 60; i++ {
			rb.slots[i] = 0
		}
		rb.curMin = now.Minute()
		rb.lastTime = now
		return
	}
}

func (h *HourlyCounter) sumSlots(rb *ringBuffer) int {
	total := 0
	for i := 0; i < 60; i++ {
		total += rb.slots[i]
	}
	return total
}

func (h *HourlyCounter) Cleanup() int {
	total := 0
	for _, s := range h.shards {
		s.mu.Lock()
		now := time.Now()
		for k, rb := range s.counters {
			h.advanceBufferNoLock(rb, now)
			if h.sumSlots(rb) == 0 && now.Sub(rb.lastTime) > time.Hour {
				delete(s.counters, k)
				total++
			}
		}
		s.mu.Unlock()
	}
	return total
}
