package ratelimit

import (
	"testing"
	"time"
)

func TestDedupCache_CheckAndSet(t *testing.T) {
	cache := NewDedupCache(32, 1*time.Second)

	allowed, err := cache.CheckAndSet("user1", "tpl1", "content")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !allowed {
		t.Fatal("expected first request to be allowed")
	}

	allowed, err = cache.CheckAndSet("user1", "tpl1", "content")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if allowed {
		t.Fatal("expected duplicate request to be denied")
	}

	allowed, err = cache.CheckAndSet("user1", "tpl1", "different content")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !allowed {
		t.Fatal("expected different content to be allowed")
	}

	allowed, err = cache.CheckAndSet("user2", "tpl1", "content")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if !allowed {
		t.Fatal("expected different user to be allowed")
	}
}

func TestDedupCache_IsDuplicate(t *testing.T) {
	cache := NewDedupCache(32, 1*time.Second)

	if cache.IsDuplicate("user1", "tpl1", "content") {
		t.Fatal("expected first check to not be duplicate")
	}

	cache.CheckAndSet("user1", "tpl1", "content")

	if !cache.IsDuplicate("user1", "tpl1", "content") {
		t.Fatal("expected second check to be duplicate")
	}
}

func TestDedupCache_Cleanup(t *testing.T) {
	cache := NewDedupCache(32, 100*time.Millisecond)

	for i := 0; i < 10; i++ {
		cache.CheckAndSet("user", "tpl", string(rune('0'+i)))
	}

	time.Sleep(200 * time.Millisecond)

	cleaned := cache.Cleanup()
	if cleaned < 10 {
		t.Fatalf("expected at least 10 cleaned entries, got %d", cleaned)
	}
}

func TestHourlyCounter_CheckAndIncrement(t *testing.T) {
	counter := NewHourlyCounter(32, 5)

	for i := 0; i < 5; i++ {
		if !counter.CheckAndIncrement("user1") {
			t.Fatalf("expected request %d to be allowed", i+1)
		}
	}

	if counter.CheckAndIncrement("user1") {
		t.Fatal("expected 6th request to be denied")
	}

	if !counter.CheckAndIncrement("user2") {
		t.Fatal("expected different user to be allowed")
	}
}

func TestHourlyCounter_GetCount(t *testing.T) {
	counter := NewHourlyCounter(32, 10)

	for i := 0; i < 3; i++ {
		counter.CheckAndIncrement("user1")
	}

	count := counter.GetCount("user1")
	if count != 3 {
		t.Fatalf("expected count 3, got %d", count)
	}

	if counter.GetCount("user2") != 0 {
		t.Fatal("expected count 0 for non-existent user")
	}
}
